package com.say5.taskproc.ddb;

import com.say5.taskproc.config.TaskProcessorProperties;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;

/**
 * The dedup table.
 *
 * <p>{@link #claim} performs a DDB conditional put with {@code attribute_not_exists(task_id)}; if
 * the put succeeds, this consumer owns the task. If the conditional check fails, the task is
 * already claimed by some consumer (this round or a previous in-flight one).
 */
@Repository
public class InProgressRepo {

  private final DynamoDbClient ddb;
  private final TaskProcessorProperties props;

  public InProgressRepo(DynamoDbClient ddb, TaskProcessorProperties props) {
    this.ddb = ddb;
    this.props = props;
  }

  public boolean claim(String taskId, String consumerId, int attempt) {
    try {
      ddb.putItem(
          PutItemRequest.builder()
              .tableName(props.getInProgressTableName())
              .item(
                  Map.of(
                      "task_id", AttributeValue.fromS(taskId),
                      "consumer_id", AttributeValue.fromS(consumerId),
                      "started_at", AttributeValue.fromS(Instant.now().toString()),
                      "attempt_count", AttributeValue.fromN(Integer.toString(attempt))))
              .conditionExpression("attribute_not_exists(task_id)")
              .build());
      return true;
    } catch (ConditionalCheckFailedException e) {
      return false;
    }
  }

  public void release(String taskId) {
    ddb.deleteItem(
        DeleteItemRequest.builder()
            .tableName(props.getInProgressTableName())
            .key(Map.of("task_id", AttributeValue.fromS(taskId)))
            .build());
  }

  public void incrementAttempt(String taskId) {
    ddb.updateItem(
        UpdateItemRequest.builder()
            .tableName(props.getInProgressTableName())
            .key(Map.of("task_id", AttributeValue.fromS(taskId)))
            .updateExpression("ADD attempt_count :one")
            .expressionAttributeValues(Map.of(":one", AttributeValue.fromN("1")))
            .build());
  }

  public Optional<Map<String, AttributeValue>> get(String taskId) {
    var resp =
        ddb.getItem(
            GetItemRequest.builder()
                .tableName(props.getInProgressTableName())
                .key(Map.of("task_id", AttributeValue.fromS(taskId)))
                .consistentRead(true)
                .build());
    return resp.hasItem() ? Optional.of(resp.item()) : Optional.empty();
  }
}
