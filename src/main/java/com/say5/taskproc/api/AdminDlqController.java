package com.say5.taskproc.api;

import com.say5.taskproc.config.TaskProcessorProperties;
import com.say5.taskproc.ddb.DlqRepo;
import com.say5.taskproc.ddb.QueueUrlCache;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

@RestController
@RequestMapping("/v1/admin/dlq")
public class AdminDlqController {

  private final DlqRepo dlqRepo;
  private final SqsClient sqs;
  private final QueueUrlCache urls;
  private final TaskProcessorProperties props;

  public AdminDlqController(
      DlqRepo dlqRepo, SqsClient sqs, QueueUrlCache urls, TaskProcessorProperties props) {
    this.dlqRepo = dlqRepo;
    this.sqs = sqs;
    this.urls = urls;
    this.props = props;
  }

  @PostMapping("/{id}/replay")
  public ResponseEntity<Map<String, Object>> replay(@PathVariable("id") String id) {
    var item = dlqRepo.get(id);
    if (item.isEmpty()) {
      return ResponseEntity.status(404).body(Map.of("task_id", id, "error", "not in DLQ"));
    }
    Map<String, AttributeValue> row = item.get();
    AttributeValue body = row.get("task_body");
    if (body == null) {
      return ResponseEntity.status(500).body(Map.of("task_id", id, "error", "missing task_body"));
    }
    sqs.sendMessage(
        SendMessageRequest.builder()
            .queueUrl(urls.urlOf(props.getMainQueueName()))
            .messageBody(body.s())
            .build());
    dlqRepo.delete(id);
    return ResponseEntity.ok(Map.of("task_id", id, "replayed", true));
  }
}
