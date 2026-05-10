package com.say5.taskproc.dlq;

import com.say5.taskproc.config.TaskProcessorProperties;
import com.say5.taskproc.ddb.DlqRepo;
import com.say5.taskproc.ddb.QueueUrlCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

/**
 * Decides whether a failed task should be retried (re-thrown so SQS visibility timeout requeues
 * it) or routed to the DLQ.
 *
 * <p>Routing rule: {@code attempt + 1 >= max_attempts} → DLQ. We use {@code attempt + 1} because
 * {@code attempt} is the count of <em>completed</em> attempts; the current run is the next one.
 */
@Component
public class DlqRouter {

  private static final Logger log = LoggerFactory.getLogger(DlqRouter.class);

  private final TaskProcessorProperties props;
  private final DlqRepo dlqRepo;
  private final SqsClient sqs;
  private final QueueUrlCache urls;

  public DlqRouter(
      TaskProcessorProperties props, DlqRepo dlqRepo, SqsClient sqs, QueueUrlCache urls) {
    this.props = props;
    this.dlqRepo = dlqRepo;
    this.sqs = sqs;
    this.urls = urls;
  }

  /**
   * @return {@code true} if the task should be DLQ'd; {@code false} if it should be retried.
   */
  public boolean shouldDlq(int currentAttempt) {
    return currentAttempt + 1 >= props.getMaxAttempts();
  }

  public void route(String taskId, String taskBody, String reason, int attemptCount) {
    log.info("Routing task {} to DLQ after {} attempts: {}", taskId, attemptCount, reason);
    dlqRepo.record(taskId, taskBody, reason, attemptCount);
    sqs.sendMessage(
        SendMessageRequest.builder()
            .queueUrl(urls.urlOf(props.getDlqQueueName()))
            .messageBody(taskBody)
            .build());
  }
}
