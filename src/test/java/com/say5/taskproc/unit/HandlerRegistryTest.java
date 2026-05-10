package com.say5.taskproc.unit;

import static org.assertj.core.api.Assertions.assertThat;

import com.say5.taskproc.handler.Handler;
import com.say5.taskproc.handler.HandlerRegistry;
import com.say5.taskproc.handler.HandlerResult;
import com.say5.taskproc.model.Task;
import org.junit.jupiter.api.Test;

class HandlerRegistryTest {

  @Test
  void registers_and_retrieves_handler() {
    HandlerRegistry r = new HandlerRegistry();
    Handler h = task -> HandlerResult.success("ok");
    r.register("echo", h);

    assertThat(r.size()).isEqualTo(1);
    assertThat(r.get("echo")).isPresent();
    assertThat(r.get("missing")).isEmpty();
  }

  @Test
  void echo_handler_returns_payload() {
    HandlerRegistry r = new HandlerRegistry();
    r.register("echo", task -> HandlerResult.success(task.payload()));
    HandlerResult res = r.get("echo").orElseThrow().handle(new Task("t1", "echo", null, "hi", 0));
    assertThat(res).isInstanceOf(HandlerResult.Success.class);
    assertThat(((HandlerResult.Success) res).payload()).isEqualTo("hi");
  }
}
