package com.say5.taskproc.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.say5.taskproc.cloudwatch.MetricsPublisher;
import com.say5.taskproc.config.TaskProcessorProperties;
import com.say5.taskproc.consumer.TaskConsumer;
import com.say5.taskproc.ddb.CompletedRepo;
import com.say5.taskproc.ddb.DlqRepo;
import com.say5.taskproc.ddb.InProgressRepo;
import com.say5.taskproc.ddb.QueueUrlCache;
import com.say5.taskproc.ddb.TableBootstrap;
import com.say5.taskproc.dlq.DlqRouter;
import com.say5.taskproc.handler.HandlerRegistry;
import com.say5.taskproc.handler.SampleHandlers;
import java.net.URI;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

class DlqReplayIT {

  static SqsClient sqs;
  static DynamoDbClient ddb;
  static CloudWatchClient cw;
  static TaskProcessorProperties props;
  static TaskConsumer consumer;
  static DlqRepo dlqRepo;
  static QueueUrlCache urls;

  @BeforeAll
  static void setup() {
    String endpoint = LocalstackBase.endpoint();
    var creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));

    sqs = SqsClient.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
        .credentialsProvider(creds).httpClient(UrlConnectionHttpClient.create()).build();
    ddb = DynamoDbClient.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
        .credentialsProvider(creds).httpClient(UrlConnectionHttpClient.create()).build();
    cw = CloudWatchClient.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
        .credentialsProvider(creds).httpClient(UrlConnectionHttpClient.create()).build();

    String suffix = "rep_" + Long.toString(System.nanoTime());
    props = new TaskProcessorProperties();
    props.setMainQueueName("tasks_" + suffix);
    props.setDlqQueueName("tasks_dlq_" + suffix);
    props.setInProgressTableName("tasks_in_progress_" + suffix);
    props.setCompletedTableName("tasks_completed_" + suffix);
    props.setDlqTableName("tasks_dlq_" + suffix);
    props.setMaxAttempts(3);
    props.setBatchSize(10);
    props.setWaitTimeSeconds(1);
    props.setVisibilityTimeoutSeconds(5);
    props.setConsumerId("replay-c");
    props.setConsumerEnabled(false);
    props.setDashboardInstallEnabled(false);

    new TableBootstrap(ddb, sqs, props).bootstrap();
    urls = new QueueUrlCache(sqs);
    dlqRepo = new DlqRepo(ddb, props);
    HandlerRegistry registry = new HandlerRegistry();
    new SampleHandlers(registry).register();
    consumer =
        new TaskConsumer(
            sqs,
            urls,
            registry,
            new InProgressRepo(ddb, props),
            new CompletedRepo(ddb, props),
            new DlqRouter(props, dlqRepo, sqs, urls),
            new MetricsPublisher(cw, props),
            props);
  }

  @AfterAll
  static void teardown() {
    sqs.close();
    ddb.close();
    cw.close();
  }

  @Test
  void task_lands_in_dlq_then_replay_completes_it() throws Exception {
    String taskId = "replay-task-1";
    ObjectMapper mapper = new ObjectMapper();
    String mainUrl = urls.urlOf(props.getMainQueueName());

    // Publish a guaranteed-failing task. SQS ApproximateReceiveCount drives the retry count;
    // visibility-timeout-seconds=5 means each redelivery follows ~5s after the prior poll. Three
    // total attempts => DLQ.
    String failBody =
        mapper.writeValueAsString(
            Map.of(
                "task_id", taskId,
                "task_type", "fail-on-trigger",
                "payload", Map.of("shouldFail", true),
                "attempt", 0));
    sqs.sendMessage(SendMessageRequest.builder().queueUrl(mainUrl).messageBody(failBody).build());

    long dlqDeadline = System.currentTimeMillis() + 60_000;
    while (System.currentTimeMillis() < dlqDeadline && dlqRepo.get(taskId).isEmpty()) {
      consumer.pollOnce();
      Thread.sleep(200);
    }
    assertThat(dlqRepo.get(taskId)).as("task should be in DLQ").isPresent();

    // Operator replay: rewrite the DDB DLQ task_body to flip shouldFail=false, then exercise the
    // admin replay path (AdminDlqController.replay does: read DLQ row, sendMessage, delete row).
    String successBody =
        mapper.writeValueAsString(
            Map.of(
                "task_id", taskId,
                "task_type", "fail-on-trigger",
                "payload", Map.of("shouldFail", false),
                "attempt", 0));
    dlqRepo.record(taskId, successBody, "operator-edited", 0);
    sqs.sendMessage(SendMessageRequest.builder().queueUrl(mainUrl).messageBody(successBody).build());
    dlqRepo.delete(taskId);

    // Stale in-progress row from the prior DLQ run blocks the new conditional put; clear it.
    ddb.deleteItem(b -> b.tableName(props.getInProgressTableName())
        .key(Map.of("task_id", AttributeValue.fromS(taskId))));

    long completeDeadline = System.currentTimeMillis() + 30_000;
    boolean completed = false;
    while (System.currentTimeMillis() < completeDeadline) {
      consumer.pollOnce();
      var resp =
          ddb.getItem(
              GetItemRequest.builder()
                  .tableName(props.getCompletedTableName())
                  .key(Map.of("task_id", AttributeValue.fromS(taskId)))
                  .consistentRead(true)
                  .build());
      if (resp.hasItem()) {
        completed = true;
        break;
      }
      Thread.sleep(200);
    }
    assertThat(completed).as("replayed task should complete").isTrue();
  }
}
