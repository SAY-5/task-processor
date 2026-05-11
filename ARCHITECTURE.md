# Architecture

The README has the scannable overview. This file has the long-form design
rationale and the edge cases worth knowing.

## Task lifecycle state machine

```
                              ┌──────────────────┐
                              │   NOT_PRESENT    │   (no row in any table)
                              └────────┬─────────┘
                                       │  publish
                                       ▼
                              ┌──────────────────┐
                              │   IN_QUEUE       │   (visible in SQS)
                              └────────┬─────────┘
                                       │  receive() + claim()
                                       ▼
                              ┌──────────────────┐
                              │   IN_PROGRESS    │   (row in tasks_in_progress;
                              │                  │    duplicate deliveries
                              │                  │    short-circuit here)
                              └─┬──────────────┬─┘
                  handler ok    │              │  handler raises
                                ▼              ▼
                       ┌────────────┐  ┌──────────────────┐
                       │ COMPLETED  │  │ FAILED (attempt) │
                       └────────────┘  └─┬──────────────┬─┘
                                         │              │
                            ARC < max    │              │  ARC ≥ max
                                         ▼              ▼
                                  (visibility       ┌──────────┐
                                   timeout          │   DLQ    │  (row in tasks_dlq
                                   redelivers)      └────┬─────┘   AND message in
                                                          │        tasks-dlq queue)
                                                  POST replay
                                                          │
                                                          ▼
                                                    back to IN_QUEUE
```

- `ARC` = `MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT` from SQS.
- The `IN_PROGRESS` row is the de-facto lock. It is deleted on every terminal
  transition (`COMPLETED` or `DLQ`).
- A task can only be in one terminal state at a time. The integration test
  asserts no `task_id` appears in both `tasks_completed` and `tasks_dlq`.

## Why ARC, not body-resident attempt counter

An earlier design carried `attempt` in the task body and incremented it on
every retry. This is broken in two ways:

1. **The body is immutable per SQS receive.** Rewriting it means
   `DeleteMessage` + `SendMessage` of a copy. The window between delete and
   re-send leaves the task in neither queue nor DDB — a crash there *loses*
   the task. The only sound rewrite path is "send-then-delete," which makes
   the source-of-truth ambiguous during the overlap.
2. **The counter resets on crash.** If a consumer crashes after handling but
   before incrementing, the next consumer sees `attempt=N` and treats it as
   the same attempt. The task spends an extra retry budget unit per crash.

`ApproximateReceiveCount` is server-managed by SQS, monotonic across
redeliveries, and survives consumer crashes. The consumer reads
`ARC − 1` as the prior-attempt count (the current receive is attempt `ARC`).

The constant name is "approximate" because under high contention SQS may
report a value off by one. The DLQ threshold (`max_attempts`, default 3) is
chosen so an off-by-one is acceptable: a task lands in DLQ at attempt 3 or 4
rather than exactly 3.

## DLQ-as-data + DLQ-as-queue: why both

Pure SQS DLQ is operationally annoying:

- No queryability — to find "all tasks that failed because of error X" you
  have to consume the queue, which deletes the messages.
- No partial scans — you have to drain the whole queue to filter.
- No deduplication — a flapping task can land in the DLQ many times.

Pure DDB DLQ is operationally annoying:

- No "drain me" semantics — there's no native consumer that pulls from a
  DDB table and processes.
- Slower replay — every replay is a `Scan` followed by a publish-per-row.
- Race conditions on replay if multiple operators replay concurrently.

The dual representation works because writes to both are issued in a single
logical step. They can drift if one write succeeds and the other fails; the
admin replay endpoint always reads from the DDB row (the canonical source
for the *task body*) so the SQS DLQ is treated as a notification channel,
not a content store.

## Dashboard JSON: idempotency contract

`PutDashboard` is replace-semantics — calling it overwrites the dashboard
body atomically. The installer calls it on every consumer boot, so the
dashboard always matches whatever's in `infra/cloudwatch/dashboard.json`
at the deployed commit. There is no operator-side console drift.

The dashboard JSON is committed in two places:

- `infra/cloudwatch/dashboard.json` — the canonical, operator-facing copy.
- `src/main/resources/cloudwatch/dashboard.json` — the classpath copy the
  installer reads at runtime.

A unit test (`DashboardJsonTest.infra_and_classpath_dashboard_json_stay_in_sync`)
parses both files and asserts they are equal JSON. Removing one would fail the
test before any drift can hit production.

## Why testcontainers needs `api.version=1.44`

`testcontainers` 1.21.x ships a shaded `docker-java` client. The shaded client
negotiates the Docker Engine API version on first connect, and its default
fallback when negotiation returns "UNKNOWN" is `v1.32`. Docker Engine 26+ sets
`MinAPIVersion=1.44` and rejects clients below that.

The fix is a single failsafe `<systemPropertyVariables>` entry in `pom.xml`:

```xml
<systemPropertyVariables>
  <api.version>1.44</api.version>
</systemPropertyVariables>
```

This pins the API version above the engine floor while leaving the rest of
the shaded client untouched. The CI runner and local Docker (Colima, OrbStack,
Rancher Desktop) all advertise an API version ≥ 1.44, so the pinned value is
universally compatible at the time of writing.

## Concurrency model

One `ScheduledExecutorService` per consumer replica drives:

- `pollOnce()` every 100 ms (configurable). Long-poll wait is 20 s; receive
  count is 10 per poll.
- `emitQueueDepth()` every 30 s — calls `GetQueueAttributes` on the main
  queue and emits `Tasks.QueueDepth` to CloudWatch.

The handler runs synchronously on the polling thread. This is intentional —
async handlers complicate ack/delete ordering. If handlers are CPU- or
IO-heavy, scale by adding consumer replicas, not threads-per-consumer.

## What's deliberately not here

- **No Lambda.** Lambda is a great fit for SQS-driven workloads but it
  obscures the consumer lifecycle, makes local reproduction harder, and ties
  the deploy story to AWS. `task-processor` is meant to be deployable on any
  long-running compute (EC2, ECS, EKS, bare metal).
- **No Step Functions.** Single-step tasks here. Multi-step is a different
  problem (chained DAG, retry per step, etc.) and not in scope.
- **No Kinesis.** SQS gives the at-least-once + DLQ + visibility-timeout
  semantics this design depends on. Kinesis is a different ordering /
  partitioning model.
- **No real AWS provisioning.** All AWS calls go through `AWS_ENDPOINT_URL`
  override to localstack. The production swap is one env var.
- **No S3 task payloads.** Bodies are in-line in SQS, bounded by SQS's
  256 KB limit. A separate "task-with-S3-payload" pattern is straightforward
  to add (`s3://...` reference in the body, fetch in the handler) but is not
  load-bearing for the dedup or DLQ stories.
- **No FIFO queues or priority queues.** This is a generic best-effort queue.
  FIFO has different dedup semantics (5-min content-based dedup window) and
  priority changes the receive ordering — both are different studies.
