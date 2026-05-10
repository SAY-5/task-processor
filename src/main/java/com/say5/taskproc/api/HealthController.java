package com.say5.taskproc.api;

import com.say5.taskproc.handler.HandlerRegistry;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HealthController {

  private final HandlerRegistry handlers;

  public HealthController(HandlerRegistry handlers) {
    this.handlers = handlers;
  }

  @GetMapping("/healthz")
  public Map<String, Object> healthz() {
    return Map.of("status", "ok", "handlers", handlers.size());
  }
}
