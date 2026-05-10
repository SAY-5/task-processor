package com.say5.taskproc.ddb;

import com.say5.taskproc.config.TaskProcessorProperties;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;

@Repository
public class DlqRepo {

  private final DynamoDbClient ddb;
  private final TaskProcessorProperties props;

  public DlqRepo(DynamoDbClient ddb, TaskProcessorProperties props) {
    this.ddb = ddb;
    this.props = props;
  }

  public void record(String taskId, String taskBody, String lastError, int attemptCount) {
    ddb.putItem(
        PutItemRequest.builder()
            .tableName(props.getDlqTableName())
            .item(
                Map.of(
                    "task_id", AttributeValue.fromS(taskId),
                    "task_body", AttributeValue.fromS(taskBody),
                    "last_error", AttributeValue.fromS(lastError == null ? "" : lastError),
                    "last_attempt_at", AttributeValue.fromS(Instant.now().toString()),
                    "attempt_count", AttributeValue.fromN(Integer.toString(attemptCount))))
            .build());
  }

  public Optional<Map<String, AttributeValue>> get(String taskId) {
    var resp =
        ddb.getItem(
            GetItemRequest.builder()
                .tableName(props.getDlqTableName())
                .key(Map.of("task_id", AttributeValue.fromS(taskId)))
                .consistentRead(true)
                .build());
    return resp.hasItem() ? Optional.of(resp.item()) : Optional.empty();
  }

  public void delete(String taskId) {
    ddb.deleteItem(
        DeleteItemRequest.builder()
            .tableName(props.getDlqTableName())
            .key(Map.of("task_id", AttributeValue.fromS(taskId)))
            .build());
  }

  public long count() {
    return ddb.scan(ScanRequest.builder().tableName(props.getDlqTableName()).select("COUNT").build())
        .count();
  }
}
