package com.say5.taskproc.handler;

import com.say5.taskproc.model.Task;

@FunctionalInterface
public interface Handler {
  HandlerResult handle(Task task);
}
