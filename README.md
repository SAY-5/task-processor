# task-processor

Distributed task processing service on AWS — Java consumer that pulls tasks from SQS, persists per-task state to DynamoDB, routes failed tasks to a DLQ after exhausted retries, processes idempotently via dedup keys, and exports per-consumer throughput, error, latency, and queue-depth metrics to CloudWatch with a committed dashboard JSON.

## What this studies

Three things, deliberately:

1. **At-least-once SQS + dedup-via-DDB-conditional-put = effective exactly-once semantics.**
   SQS guarantees at-least-once delivery; the same message can arrive twice (visibility-timeout race, network glitch, redrive). The consumer's first action on every message is a `PutItem` against `tasks_in_progress` with `ConditionExpression: attribute_not_exists(task_id)`. The conditional check is the critical section — only one consumer wins the put for a given task_id, every other delivery short-circuits to ack-and-skip. No locks, no leases, no Redis. Retries are driven by SQS's `ApproximateReceiveCount` system attribute (not the message body), so the count survives consumer crashes and is monotonic across redelivery.

2. **DLQ-as-data + DLQ-as-queue dual representation.** A failed task lands in two places:
   - `tasks_dlq` DDB table — the *queryable* representation. Operators run scans, filter by `last_error`, sort by `last_attempt_at`, and decide what to do.
   - `tasks-dlq` SQS queue — the *replayable* representation. A consumer (or a separate reprocessor) can drain it.
   The admin replay endpoint reads from the DDB row (which carries the original task_body) and republishes to the main SQS queue, then deletes the DDB DLQ row. SQS-only DLQs are operationally annoying (you can't filter or query them); DDB-only DLQs are operationally annoying (you can't drain them). Both, kept consistent, gives you the best of each.

3. **CloudWatch dashboards as code.** `infra/cloudwatch/dashboard.json` is a real, AWS-parseable dashboard body — you can `aws cloudwatch put-dashboard --dashboard-name TaskProcessor --dashboard-body file://infra/cloudwatch/dashboard.json`. The service installs it idempotently on every boot via `PutDashboard`. No console clicking.

## Architecture

```
                        ┌──────────────────────┐
producer ──── PutMessage ───▶│   SQS: tasks      │
                        └──────────────────────┘
                                  │
                  long-poll (3 consumer replicas)
                                  ▼
            ┌──────────────────────────────────────┐
            │          TaskConsumer.pollOnce       │
            │                                       │
            │  1. parse JSON                        │
            │  2. claim() → DDB conditional put on  │
            │     tasks_in_progress                  │
            │     conflict ⇒ duplicate ⇒ ack & skip │
            │  3. dispatch by task_type              │
            │     ┌──────────┐  ┌──────────┐        │
            │     │  echo    │  │  sleep   │  ...   │
            │     └──────────┘  └──────────┘        │
            │  4. on success → tasks_completed      │
            │  5. on failure → DlqRouter             │
            └──────────────────────────────────────┘
                  │                │                │
       success    │     retry      │      DLQ       │
                  ▼                ▼                ▼
        ┌──────────────┐  (no-ack;        ┌────────────────┐
        │ tasks_       │   SQS visibility │ tasks_dlq DDB  │
        │ completed    │   timeout will   │ + tasks-dlq    │
        │ DDB          │   redeliver)     │ SQS queue      │
        └──────────────┘                  └────────────────┘
                                                  │
                                       POST /v1/admin/dlq/{id}/replay
                                                  ▼
                                          back to SQS: tasks
```

Per-consumer CloudWatch metrics emitted with dimensions `(consumer_id, task_type)`:
- `Tasks.Processed` (count, success path)
- `Tasks.Failed` (count, every failure run, regardless of DLQ vs retry)
- `Tasks.LatencyMs` (per-handler-run, ms)
- `Tasks.QueueDepth` (gauge, dimensioned `(consumer_id, queue_name)`, emitted on a 30 s schedule from `GetQueueAttributes`)

## Differentiation from existing repos

This repo is intentionally a **generic distributed task processor**, distinct from:

- [`SAY-5/inventory-tracker`](https://github.com/SAY-5/inventory-tracker) — DDB + SQS + CloudWatch wired around domain-specific inventory state. Single problem domain.
- [`SAY-5/event-enricher`](https://github.com/SAY-5/event-enricher) — Kafka exactly-once with Postgres lookup-join enrichment. Streaming, not work-distribution.
- [`SAY-5/job-controller`](https://github.com/SAY-5/job-controller) — Go + C++ Docker container job lifecycle. Local execution, not distributed queueing.

`task-processor` is the *primitive*: a queue with idempotent at-least-once consumers, retry+DLQ, and observability. Any of the above could in principle be built on top of it.

## Real numbers — 1000-task integration test

The load-bearing IT in `src/test/java/com/say5/taskproc/integration/LoadIT.java`:

- publishes 1000 tasks to a localstack SQS queue (`SendMessageBatch`, ×10 per request, 100 requests)
- exactly 50 of them are flagged `shouldFail: true` (deterministic seed `42L`)
- runs 3 in-process `TaskConsumer` replicas against the same queue
- asserts 950 land in `tasks_completed`, 50 land in `tasks_dlq`, and **no task_id appears in both tables**

Measured on GitHub Actions `ubuntu-latest` (Docker daemon + localstack 3.8.1) in [run 25641566349](https://github.com/SAY-5/task-processor/actions/runs/25641566349):

| metric                     | value                       |
| -------------------------- | --------------------------- |
| total published            | 1000                        |
| completed                  | 950                         |
| dlq                        | 50                          |
| duplicates (both tables)   | 0                           |
| consumer replicas          | 3                           |
| max attempts before DLQ    | 3                           |
| publish wall               | 751 ms (`SendMessageBatch`) |
| processing wall            | 45.9 s                      |
| DlqReplayIT wall           | 42.4 s (one task, 3 attempts) |
| total CI wall              | 2m 56s                      |

These numbers are reproducible from the failsafe stdout — search for `[LoadIT] published` and `[LoadIT] FINAL` in the build log. CI runs the same test on every push.

## Dashboard JSON design

`infra/cloudwatch/dashboard.json` ships 5 widgets:

1. **Tasks Processed per consumer** — `SEARCH` expression over `(consumer_id, task_type)` dimensions, sum.
2. **Tasks Failed per consumer** — same shape, different metric.
3. **Latency p50/p95/p99 (ms)** — three series on one widget.
4. **Main queue depth** — gauge from the `QueueDepth` metric.
5. **Error rate** — math expression `failed / (processed + failed)` aggregated fleet-wide.

The dashboard is installed at startup by `DashboardInstaller.install()` via `PutDashboard`. `PutDashboard` is replace-semantics, so booting any pod re-syncs the dashboard to whatever's committed.

You can apply it directly without running the service:

```
aws cloudwatch put-dashboard \
  --dashboard-name TaskProcessor \
  --dashboard-body file://infra/cloudwatch/dashboard.json
```

The unit test `DashboardJsonTest` parses the file and asserts widget shape, so it cannot drift undetected.

## Running

### Tests

Unit tests only (no Docker):

```
mvn -B -ntp test
```

Full IT (requires Docker for testcontainers/localstack):

```
mvn -B -ntp verify
```

### Locally with docker-compose

```
docker compose up --build
```

Brings up `localstack` plus two consumer replicas (`consumer1` on `:8081`, `consumer2` on `:8082`).

Publish a task with the AWS CLI pointed at localstack:

```
aws --endpoint-url=http://localhost:4566 sqs send-message \
  --queue-url http://localhost:4566/000000000000/tasks \
  --message-body '{"task_id":"t-1","task_type":"echo","payload":{"hi":"world"}}'
```

Check status:

```
curl http://localhost:8081/v1/tasks/t-1
```

### Admin endpoints

| method | path                              | purpose                                  |
| ------ | --------------------------------- | ---------------------------------------- |
| GET    | `/healthz`                        | liveness + handler count                 |
| GET    | `/v1/tasks/{id}`                  | state: `in_progress` / `completed` / `dlq` |
| POST   | `/v1/admin/dlq/{id}/replay`       | re-publish DLQ task to main queue, delete DDB DLQ row |

## Configuration

All settings are environment-variable driven (see `application.yml`). Highlights:

| env var                     | default              | meaning                                  |
| --------------------------- | -------------------- | ---------------------------------------- |
| `AWS_ENDPOINT`              | (none — real AWS)    | set to `http://localstack:4566` for dev  |
| `AWS_REGION`                | `us-east-1`          |                                          |
| `TP_MAIN_QUEUE`             | `tasks`              |                                          |
| `TP_DLQ_QUEUE`              | `tasks-dlq`          |                                          |
| `TP_MAX_ATTEMPTS`           | `3`                  | DLQ threshold                            |
| `TP_BATCH_SIZE`             | `10`                 | SQS receive batch (max 10)               |
| `TP_VISIBILITY_SECONDS`     | `30`                 | message visibility while in flight       |
| `TP_CONSUMER_ID`            | `consumer-local`     | CloudWatch dimension                     |
| `TP_DASHBOARD_ENABLED`      | `true`               | install dashboard at boot                |

## What this is *not*

- **Not Lambda.** Long-running consumer pods. Lambda wouldn't do meaningfully better at this load profile, and we want the long-poll connection plus a stable per-instance `consumer_id` dimension.
- **Not Step Functions.** Tasks here are single-step. Multi-step orchestration is out of scope; the obvious composition is "tasks with a step number" but it's deliberately not implemented.
- **Not Kinesis.** SQS chosen for at-least-once + DLQ + visibility-timeout retry semantics, which line up with the work-distribution model. Kinesis is for ordered-stream semantics, which we don't need.
- **Not real AWS in tests.** Localstack only, via testcontainers. Deliberate hermeticity — the test suite is deterministic and offline.
- **No S3 task payloads.** Bodies are inline in DDB. The swap path is documented (replace `task_body` write with an `S3.PutObject` + S3 URI in the DDB row) but is intentionally not built — DDB's 400 KB item limit is plenty for the workloads this is meant for.
- **No FIFO / no priority queues.** Standard SQS only. FIFO + dedup-id-based dedup is a future variant; priority queues are punted.

## Project layout

```
.
├── pom.xml
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── infra/cloudwatch/dashboard.json
├── src/main/java/com/say5/taskproc/
│   ├── App.java
│   ├── api/                 — Spring REST controllers
│   ├── cloudwatch/          — MetricsPublisher, DashboardInstaller
│   ├── config/              — properties + AWS client wiring
│   ├── consumer/            — TaskConsumer (the SQS poll loop)
│   ├── ddb/                 — TableBootstrap + InProgress/Completed/Dlq repos
│   ├── dlq/                 — DlqRouter
│   ├── handler/             — Handler protocol + sample handlers + registry
│   └── model/               — Task record
└── src/test/java/com/say5/taskproc/
    ├── unit/                — registry, DLQ-routing decision, dashboard JSON shape
    └── integration/         — LoadIT (1000 tasks), DlqReplayIT
```

## License

MIT — see [LICENSE](LICENSE).
