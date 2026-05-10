package com.say5.taskproc.ddb;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.say5.taskproc.config.TaskProcessorProperties;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;

@Repository
public class CompletedRepo {

  private final DynamoDbClient ddb;
  private final TaskProcessorProperties props;
  private final ObjectMapper mapper = new ObjectMapper();

  public CompletedRepo(DynamoDbClient ddb, TaskProcessorProperties props) {
    this.ddb = ddb;
    this.props = props;
  }

  public void record(String taskId, Object resultPayload, long latencyMs) {
    Map<String, AttributeValue> item = new HashMap<>();
    item.put("task_id", AttributeValue.fromS(taskId));
    item.put("completed_at", AttributeValue.fromS(Instant.now().toString()));
    item.put("latency_ms", AttributeValue.fromN(Long.toString(latencyMs)));
    try {
      item.put("result", AttributeValue.fromS(mapper.writeValueAsString(resultPayload)));
    } catch (Exception e) {
      item.put("result", AttributeValue.fromS(String.valueOf(resultPayload)));
    }
    ddb.putItem(
        PutItemRequest.builder().tableName(props.getCompletedTableName()).item(item).build());
  }

  public boolean exists(String taskId) {
    var resp =
        ddb.getItem(
            GetItemRequest.builder()
                .tableName(props.getCompletedTableName())
                .key(Map.of("task_id", AttributeValue.fromS(taskId)))
                .consistentRead(true)
                .build());
    return resp.hasItem();
  }

  public long count() {
    return ddb.scan(ScanRequest.builder().tableName(props.getCompletedTableName()).select("COUNT").build())
        .count();
  }
}
