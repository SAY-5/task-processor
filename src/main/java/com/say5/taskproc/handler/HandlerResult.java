package com.say5.taskproc.handler;

public sealed interface HandlerResult permits HandlerResult.Success, HandlerResult.Failure {

  static Success success(Object payload) {
    return new Success(payload);
  }

  static Failure failure(String reason) {
    return new Failure(reason);
  }

  record Success(Object payload) implements HandlerResult {}

  record Failure(String reason) implements HandlerResult {}
}
