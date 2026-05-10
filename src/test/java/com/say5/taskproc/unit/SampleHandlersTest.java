package com.say5.taskproc.unit;

import static org.assertj.core.api.Assertions.assertThat;

import com.say5.taskproc.handler.HandlerRegistry;
import com.say5.taskproc.handler.HandlerResult;
import com.say5.taskproc.handler.SampleHandlers;
import com.say5.taskproc.model.Task;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SampleHandlersTest {

  HandlerRegistry registry;

  @BeforeEach
  void setUp() {
    registry = new HandlerRegistry();
    new SampleHandlers(registry).register();
  }

  @Test
  void echo_returns_payload() {
    HandlerResult r =
        registry.get("echo").orElseThrow().handle(new Task("a", "echo", null, "x", 0));
    assertThat(r).isInstanceOf(HandlerResult.Success.class);
  }

  @Test
  void fail_on_trigger_fails_when_payload_says_so() {
    HandlerResult r =
        registry
            .get("fail-on-trigger")
            .orElseThrow()
            .handle(new Task("a", "fail-on-trigger", null, Map.of("shouldFail", true), 0));
    assertThat(r).isInstanceOf(HandlerResult.Failure.class);
    assertThat(((HandlerResult.Failure) r).reason()).isEqualTo("triggered");
  }

  @Test
  void fail_on_trigger_succeeds_otherwise() {
    HandlerResult r =
        registry
            .get("fail-on-trigger")
            .orElseThrow()
            .handle(new Task("a", "fail-on-trigger", null, Map.of("shouldFail", false), 0));
    assertThat(r).isInstanceOf(HandlerResult.Success.class);
  }

  @Test
  void sleep_handler_sleeps_and_returns_duration() {
    HandlerResult r =
        registry.get("sleep").orElseThrow().handle(new Task("a", "sleep", null, Map.of("ms", 5), 0));
    assertThat(r).isInstanceOf(HandlerResult.Success.class);
  }
}
