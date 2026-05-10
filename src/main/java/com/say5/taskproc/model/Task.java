package com.say5.taskproc.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * A task on the wire.
 *
 * <p>{@code task_id} is the durable identity (UUID, set by producer). {@code dedup_key}, when
 * present, is used by the consumer to short-circuit duplicates before the conditional DDB write —
 * task_id is the canonical dedup field, dedup_key is for higher-level idempotency (e.g. "this
 * order_id already produced a task").
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Task(
    @JsonProperty("task_id") String taskId,
    @JsonProperty("task_type") String taskType,
    @JsonProperty("dedup_key") String dedupKey,
    @JsonProperty("payload") Object payload,
    @JsonProperty("attempt") Integer attempt) {

  public Task withAttempt(int attempt) {
    return new Task(taskId, taskType, dedupKey, payload, attempt);
  }

  public int safeAttempt() {
    return attempt == null ? 0 : attempt;
  }
}
