package com.say5.taskproc.handler;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

@Component
public class HandlerRegistry {

  private final Map<String, Handler> handlers = new ConcurrentHashMap<>();

  public HandlerRegistry register(String taskType, Handler handler) {
    handlers.put(taskType, handler);
    return this;
  }

  public Optional<Handler> get(String taskType) {
    return Optional.ofNullable(handlers.get(taskType));
  }

  public int size() {
    return handlers.size();
  }
}
