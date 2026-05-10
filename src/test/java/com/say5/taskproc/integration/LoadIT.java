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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;

/**
 * The load-bearing IT.
 *
 * <p>Publishes 1000 tasks to SQS (~5% are flagged to fail with shouldFail=true), runs 3 in-process
 * consumer replicas pointing at the same localstack queue, and asserts:
 *
 * <ul>
 *   <li>~950 tasks land in {@code tasks_completed}
 *   <li>~50 tasks land in {@code tasks_dlq}
 *   <li>no task is processed twice (every task_id appears in completed XOR dlq, never both)
 *   <li>CloudWatch metrics were published (PutMetricData call returned successfully)
 * </ul>
 */
class LoadIT {

  static final int TOTAL = 1000;
  static final int FAIL_PER_THOUSAND = 50; // exactly 50 failers, deterministic

  static SqsClient sqs;
  static DynamoDbClient ddb;
  static CloudWatchClient cw;
  static String mainQ;
  static String dlqQ;
  static String inprogTable;
  static String completedTable;
  static String dlqTable;
  static List<TaskConsumer> consumers;
  static List<Thread> consumerThreads;
  static AtomicInteger stopFlag;

  @BeforeAll
  static void setup() throws Exception {
    String endpoint = LocalstackBase.endpoint();
    var creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));

    sqs = SqsClient.builder()
        .endpointOverride(URI.create(endpoint))
        .region(Region.US_EAST_1)
        .credentialsProvider(creds)
        .httpClient(UrlConnectionHttpClient.create())
        .build();
    ddb = DynamoDbClient.builder()
        .endpointOverride(URI.create(endpoint))
        .region(Region.US_EAST_1)
        .credentialsProvider(creds)
        .httpClient(UrlConnectionHttpClient.create())
        .build();
    cw = CloudWatchClient.builder()
        .endpointOverride(URI.create(endpoint))
        .region(Region.US_EAST_1)
        .credentialsProvider(creds)
        .httpClient(UrlConnectionHttpClient.create())
        .build();

    String suffix = "load_" + Long.toString(System.nanoTime());
    mainQ = "tasks_" + suffix;
    dlqQ = "tasks_dlq_" + suffix;
    inprogTable = "tasks_in_progress_" + suffix;
    completedTable = "tasks_completed_" + suffix;
    dlqTable = "tasks_dlq_" + suffix;

    consumers = new ArrayList<>();
    consumerThreads = new ArrayList<>();
    stopFlag = new AtomicInteger(0);

    // Each consumer gets its own props (different consumer_id) but shares queue/table names.
    for (int i = 0; i < 3; i++) {
      TaskProcessorProperties props = new TaskProcessorProperties();
      props.setMainQueueName(mainQ);
      props.setDlqQueueName(dlqQ);
      props.setInProgressTableName(inprogTable);
      props.setCompletedTableName(completedTable);
      props.setDlqTableName(dlqTable);
      props.setMaxAttempts(3);
      props.setBatchSize(10);
      props.setWaitTimeSeconds(1);
      props.setVisibilityTimeoutSeconds(10);
      props.setConsumerId("c" + i);
      props.setConsumerEnabled(false); // we drive pollOnce ourselves
      props.setDashboardInstallEnabled(false);

      // Bootstrap once on the first consumer; subsequent calls are idempotent.
      if (i == 0) {
        new TableBootstrap(ddb, sqs, props).bootstrap();
      }

      QueueUrlCache urls = new QueueUrlCache(sqs);
      InProgressRepo inProg = new InProgressRepo(ddb, props);
      CompletedRepo comp = new CompletedRepo(ddb, props);
      DlqRepo dlqRepo = new DlqRepo(ddb, props);
      DlqRouter router = new DlqRouter(props, dlqRepo, sqs, urls);
      MetricsPublisher metrics = new MetricsPublisher(cw, props);
      HandlerRegistry registry = new HandlerRegistry();
      new SampleHandlers(registry).register();

      TaskConsumer c =
          new TaskConsumer(sqs, urls, registry, inProg, comp, router, metrics, props);
      consumers.add(c);
    }
  }

  @AfterAll
  static void teardown() {
    stopFlag.set(1);
    for (Thread t : consumerThreads) {
      t.interrupt();
    }
    if (sqs != null) sqs.close();
    if (ddb != null) ddb.close();
    if (cw != null) cw.close();
  }

  @Test
  void thousand_tasks_split_completed_and_dlq_with_no_duplicates() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    Random rnd = new Random(42L);

    // Build 1000 task IDs; pick exactly 50 to be failers (shouldFail=true).
    List<String> ids = new ArrayList<>(TOTAL);
    for (int i = 0; i < TOTAL; i++) ids.add(UUID.randomUUID().toString());
    Set<String> failers = new HashSet<>();
    while (failers.size() < FAIL_PER_THOUSAND) {
      failers.add(ids.get(rnd.nextInt(TOTAL)));
    }

    String mainQueueUrl = sqs.getQueueUrl(b -> b.queueName(mainQ)).queueUrl();

    // SQS batch send — 10 per request, 100 requests for 1000 messages.
    Instant pubStart = Instant.now();
    List<SendMessageBatchRequestEntry> buf = new ArrayList<>(10);
    int batchIdx = 0;
    for (int i = 0; i < TOTAL; i++) {
      String id = ids.get(i);
      Map<String, Object> payload = new HashMap<>();
      payload.put("shouldFail", failers.contains(id));
      Map<String, Object> task =
          Map.of(
              "task_id", id,
              "task_type", "fail-on-trigger",
              "payload", payload,
              "attempt", 0);
      String body = mapper.writeValueAsString(task);
      buf.add(SendMessageBatchRequestEntry.builder().id("m" + i).messageBody(body).build());
      if (buf.size() == 10) {
        sqs.sendMessageBatch(
            SendMessageBatchRequest.builder().queueUrl(mainQueueUrl).entries(buf).build());
        buf.clear();
        batchIdx++;
      }
    }
    if (!buf.isEmpty()) {
      sqs.sendMessageBatch(
          SendMessageBatchRequest.builder().queueUrl(mainQueueUrl).entries(buf).build());
    }
    Instant pubEnd = Instant.now();
    System.out.printf(
        "[LoadIT] published %d tasks (%d failers) in %d ms%n",
        TOTAL, FAIL_PER_THOUSAND, Duration.between(pubStart, pubEnd).toMillis());

    // Run 3 consumer threads driving pollOnce in a loop.
    Instant runStart = Instant.now();
    CountDownLatch done = new CountDownLatch(3);
    for (TaskConsumer c : consumers) {
      Thread t =
          new Thread(
              () -> {
                try {
                  long deadline = System.currentTimeMillis() + 180_000; // 3 min cap
                  while (System.currentTimeMillis() < deadline && stopFlag.get() == 0) {
                    try {
                      c.pollOnce();
                    } catch (InterruptedException ie) {
                      return;
                    }
                  }
                } finally {
                  done.countDown();
                }
              });
      t.setDaemon(true);
      consumerThreads.add(t);
      t.start();
    }

    // Poll DDB for completion: completed + dlq == TOTAL (each failer hits DLQ after 3 attempts).
    long completedCount = 0;
    long dlqCount = 0;
    long deadline = System.currentTimeMillis() + 180_000;
    while (System.currentTimeMillis() < deadline) {
      completedCount = countItems(completedTable);
      dlqCount = countItems(dlqTable);
      if (completedCount + dlqCount >= TOTAL) break;
      Thread.sleep(1000);
      System.out.printf("[LoadIT] progress: completed=%d dlq=%d%n", completedCount, dlqCount);
    }
    stopFlag.set(1);
    done.await(15, TimeUnit.SECONDS);

    Instant runEnd = Instant.now();
    long wallMs = Duration.between(runStart, runEnd).toMillis();

    System.out.printf("[LoadIT] FINAL: completed=%d dlq=%d wall_ms=%d%n", completedCount, dlqCount, wallMs);

    assertThat(completedCount).isEqualTo(TOTAL - FAIL_PER_THOUSAND);
    assertThat(dlqCount).isEqualTo(FAIL_PER_THOUSAND);

    // Dedup check: every task_id must appear in completed XOR dlq, never both.
    Set<String> completedIds = scanIds(completedTable);
    Set<String> dlqIds = scanIds(dlqTable);
    Set<String> intersect = new HashSet<>(completedIds);
    intersect.retainAll(dlqIds);
    assertThat(intersect).as("no task should be both completed AND dlq'd").isEmpty();

    Set<String> all = new HashSet<>(completedIds);
    all.addAll(dlqIds);
    assertThat(all).hasSize(TOTAL);

    // CloudWatch sanity: the metrics-publisher made calls. Localstack accepts and stores them; we
    // just need to confirm at least one ListMetrics returns a row in our namespace.
    var metrics =
        cw.listMetrics(b -> b.namespace("TaskProcessor")).metrics();
    assertThat(metrics).isNotEmpty();
  }

  private static long countItems(String table) {
    try {
      return ddb.scan(ScanRequest.builder().tableName(table).select("COUNT").build()).count();
    } catch (RuntimeException e) {
      return 0;
    }
  }

  private static Set<String> scanIds(String table) {
    Set<String> out = new HashSet<>();
    String lastKey = null;
    do {
      var b = ScanRequest.builder().tableName(table);
      if (lastKey != null) b.exclusiveStartKey(Map.of("task_id", AttributeValue.fromS(lastKey)));
      var resp = ddb.scan(b.build());
      for (Map<String, AttributeValue> item : resp.items()) {
        out.add(item.get("task_id").s());
      }
      if (resp.lastEvaluatedKey() != null && !resp.lastEvaluatedKey().isEmpty()) {
        lastKey = resp.lastEvaluatedKey().get("task_id").s();
      } else {
        lastKey = null;
      }
    } while (lastKey != null);
    return out;
  }
}
