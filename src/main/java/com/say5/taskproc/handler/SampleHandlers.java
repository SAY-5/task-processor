package com.say5.taskproc.handler;

import jakarta.annotation.PostConstruct;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Three handlers that exercise the core paths:
 *
 * <ul>
 *   <li>{@code echo} — returns the input payload (success path).
 *   <li>{@code sleep} — sleeps for {@code payload.ms} milliseconds (latency-metric path).
 *   <li>{@code fail-on-trigger} — fails when {@code payload.shouldFail == true} (DLQ path,
 *       deterministic for the IT load test).
 * </ul>
 */
@Component
public class SampleHandlers {

  private final HandlerRegistry registry;

  public SampleHandlers(HandlerRegistry registry) {
    this.registry = registry;
  }

  @PostConstruct
  public void register() {
    registry.register("echo", task -> HandlerResult.success(task.payload()));

    registry.register(
        "sleep",
        task -> {
          long ms = 0;
          if (task.payload() instanceof Map<?, ?> map && map.get("ms") instanceof Number n) {
            ms = n.longValue();
          }
          try {
            Thread.sleep(ms);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return HandlerResult.failure("interrupted");
          }
          return HandlerResult.success(Map.of("slept_ms", ms));
        });

    registry.register(
        "fail-on-trigger",
        task -> {
          if (task.payload() instanceof Map<?, ?> map
              && Boolean.TRUE.equals(map.get("shouldFail"))) {
            return HandlerResult.failure("triggered");
          }
          return HandlerResult.success(task.payload());
        });
  }
}
