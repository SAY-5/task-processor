package com.say5.taskproc.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.say5.taskproc.cloudwatch.MetricsPublisher;
import com.say5.taskproc.config.TaskProcessorProperties;
import com.say5.taskproc.ddb.CompletedRepo;
import com.say5.taskproc.ddb.InProgressRepo;
import com.say5.taskproc.ddb.QueueUrlCache;
import com.say5.taskproc.dlq.DlqRouter;
import com.say5.taskproc.handler.Handler;
import com.say5.taskproc.handler.HandlerRegistry;
import com.say5.taskproc.handler.HandlerResult;
import com.say5.taskproc.model.Task;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

/**
 * SQS consumer.
 *
 * <p>Per-message flow:
 *
 * <ol>
 *   <li>Parse JSON → {@link Task}.
 *   <li>Conditional-PUT to {@code tasks_in_progress} ({@code attribute_not_exists(task_id)}). On
 *       conflict, the task is already being processed (or was) — ack and skip.
 *   <li>Look up {@link Handler} by {@code task_type}. Missing handler → DLQ immediately (poison).
 *   <li>Run handler. On success → write {@code tasks_completed}, release in-progress row, ack.
 *   <li>On failure: if {@link DlqRouter#shouldDlq} → DLQ + ack; else release in-progress row and
 *       <em>do not ack</em> — SQS visibility timeout will requeue.
 * </ol>
 */
@Component
public class TaskConsumer {

  private static final Logger log = LoggerFactory.getLogger(TaskConsumer.class);

  private final SqsClient sqs;
  private final QueueUrlCache urls;
  private final HandlerRegistry handlers;
  private final InProgressRepo inProgress;
  private final CompletedRepo completed;
  private final DlqRouter dlqRouter;
  private final MetricsPublisher metrics;
  private final TaskProcessorProperties props;
  private final ObjectMapper mapper = new ObjectMapper();
  private final AtomicBoolean running = new AtomicBoolean(false);
  private Thread loopThread;

  public TaskConsumer(
      SqsClient sqs,
      QueueUrlCache urls,
      HandlerRegistry handlers,
      InProgressRepo inProgress,
      CompletedRepo completed,
      DlqRouter dlqRouter,
      MetricsPublisher metrics,
      TaskProcessorProperties props) {
    this.sqs = sqs;
    this.urls = urls;
    this.handlers = handlers;
    this.inProgress = inProgress;
    this.completed = completed;
    this.dlqRouter = dlqRouter;
    this.metrics = metrics;
    this.props = props;
  }

  @PostConstruct
  public void start() {
    if (!props.isConsumerEnabled()) {
      log.info("Consumer disabled by config");
      return;
    }
    running.set(true);
    loopThread =
        new Thread(
            () -> {
              while (running.get()) {
                try {
                  pollOnce();
                } catch (InterruptedException ie) {
                  Thread.currentThread().interrupt();
                  return;
                } catch (RuntimeException e) {
                  log.warn("poll loop error: {}", e.toString());
                  try {
                    Thread.sleep(500);
                  } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                  }
                }
              }
            },
            "task-consumer-" + props.getConsumerId());
    loopThread.setDaemon(true);
    loopThread.start();
    log.info("Consumer started: {}", props.getConsumerId());
  }

  @PreDestroy
  public void stop() {
    running.set(false);
    if (loopThread != null) loopThread.interrupt();
  }

  /**
   * One receive-and-dispatch cycle. Package-private so tests can drive a controlled run without
   * the background thread.
   */
  public void pollOnce() throws InterruptedException {
    String queueUrl = urls.urlOf(props.getMainQueueName());
    var resp =
        sqs.receiveMessage(
            ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(props.getBatchSize())
                .waitTimeSeconds(props.getWaitTimeSeconds())
                .visibilityTimeout(props.getVisibilityTimeoutSeconds())
                .messageSystemAttributeNames(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
                .build());
    for (Message m : resp.messages()) {
      processMessage(queueUrl, m);
    }
  }

  void processMessage(String queueUrl, Message m) {
    Task task;
    try {
      task = mapper.readValue(m.body(), Task.class);
    } catch (Exception e) {
      // Unparseable poison — DLQ it directly and ack.
      log.warn("Unparseable message {}: {}", m.messageId(), e.toString());
      dlqRouter.route(
          "unparseable-" + m.messageId(), m.body(), "json-parse: " + e.getMessage(), 0);
      ack(queueUrl, m);
      return;
    }
    if (task.taskId() == null || task.taskId().isBlank()) {
      log.warn("Message {} has no task_id; DLQ", m.messageId());
      dlqRouter.route("missing-id-" + m.messageId(), m.body(), "missing task_id", 0);
      ack(queueUrl, m);
      return;
    }

    // Source of truth for retry count is the SQS-managed ApproximateReceiveCount: it increments on
    // every redelivery and survives consumer crashes. The task body's "attempt" field is treated as
    // informational only. ARC is 1 on first delivery, so the count of *completed* attempts is
    // (ARC - 1).
    int receiveCount = readApproximateReceiveCount(m);
    int attempt = Math.max(0, receiveCount - 1);

    if (!inProgress.claim(task.taskId(), props.getConsumerId(), attempt)) {
      log.debug("Duplicate task {} (already in-progress); ack and skip", task.taskId());
      ack(queueUrl, m);
      return;
    }

    Optional<Handler> handler = handlers.get(task.taskType());
    if (handler.isEmpty()) {
      log.warn("No handler for task_type={}; DLQ task {}", task.taskType(), task.taskId());
      dlqRouter.route(task.taskId(), m.body(), "no-handler:" + task.taskType(), attempt);
      inProgress.release(task.taskId());
      ack(queueUrl, m);
      metrics.recordFailed(task.taskType());
      return;
    }

    long t0 = System.currentTimeMillis();
    HandlerResult result;
    try {
      result = handler.get().handle(task);
    } catch (RuntimeException ex) {
      result = HandlerResult.failure("exception:" + ex.getClass().getSimpleName() + ":" + ex.getMessage());
    }
    long latency = System.currentTimeMillis() - t0;

    if (result instanceof HandlerResult.Success s) {
      completed.record(task.taskId(), s.payload(), latency);
      inProgress.release(task.taskId());
      ack(queueUrl, m);
      metrics.recordProcessed(task.taskType(), latency);
      return;
    }

    HandlerResult.Failure f = (HandlerResult.Failure) result;
    metrics.recordFailed(task.taskType());

    if (dlqRouter.shouldDlq(attempt)) {
      dlqRouter.route(task.taskId(), m.body(), f.reason(), attempt + 1);
      inProgress.release(task.taskId());
      ack(queueUrl, m);
      return;
    }

    // Retry path: increment attempt, release in-progress so the next consumer can claim it,
    // and DO NOT ack — SQS visibility timeout will redrive the message.
    inProgress.release(task.taskId());
    log.info(
        "Task {} failed (attempt {}, reason={}); leaving for SQS retry",
        task.taskId(),
        attempt + 1,
        f.reason());
  }

  private void ack(String queueUrl, Message m) {
    sqs.deleteMessage(
        DeleteMessageRequest.builder().queueUrl(queueUrl).receiptHandle(m.receiptHandle()).build());
  }

  private static int readApproximateReceiveCount(Message m) {
    var attrs = m.attributes();
    if (attrs == null) return 1;
    String v = attrs.get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT);
    if (v == null || v.isBlank()) return 1;
    try {
      return Integer.parseInt(v);
    } catch (NumberFormatException e) {
      return 1;
    }
  }

  /** Periodic queue-depth gauge for the main queue. */
  @Scheduled(fixedDelayString = "${task-processor.queue-depth-interval-ms:30000}")
  public void publishQueueDepth() {
    if (!props.isConsumerEnabled()) return;
    try {
      String queueUrl = urls.urlOf(props.getMainQueueName());
      var attrs =
          sqs.getQueueAttributes(
              GetQueueAttributesRequest.builder()
                  .queueUrl(queueUrl)
                  .attributeNames(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES)
                  .build());
      String v = attrs.attributes().get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES);
      if (v != null) {
        metrics.recordQueueDepth(props.getMainQueueName(), Double.parseDouble(v));
      }
    } catch (RuntimeException e) {
      log.debug("queue-depth publish failed: {}", e.toString());
    }
  }
}
