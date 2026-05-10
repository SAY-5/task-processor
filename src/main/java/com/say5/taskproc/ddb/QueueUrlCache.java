package com.say5.taskproc.ddb;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;

/** Caches SQS queue URLs by name. GetQueueUrl is idempotent but a network call; cache it. */
@Component
public class QueueUrlCache {

  private final SqsClient sqs;
  private final ConcurrentMap<String, String> cache = new ConcurrentHashMap<>();

  public QueueUrlCache(SqsClient sqs) {
    this.sqs = sqs;
  }

  public String urlOf(String queueName) {
    return cache.computeIfAbsent(
        queueName,
        n -> sqs.getQueueUrl(GetQueueUrlRequest.builder().queueName(n).build()).queueUrl());
  }
}
