package com.say5.taskproc.api;

import com.say5.taskproc.ddb.CompletedRepo;
import com.say5.taskproc.ddb.DlqRepo;
import com.say5.taskproc.ddb.InProgressRepo;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/tasks")
public class TaskController {

  private final InProgressRepo inProgress;
  private final CompletedRepo completed;
  private final DlqRepo dlq;

  public TaskController(InProgressRepo inProgress, CompletedRepo completed, DlqRepo dlq) {
    this.inProgress = inProgress;
    this.completed = completed;
    this.dlq = dlq;
  }

  @GetMapping("/{id}")
  public ResponseEntity<Map<String, Object>> status(@PathVariable("id") String id) {
    var inp = inProgress.get(id);
    if (inp.isPresent()) {
      return ResponseEntity.ok(Map.of("task_id", id, "state", "in_progress"));
    }
    if (completed.exists(id)) {
      return ResponseEntity.ok(Map.of("task_id", id, "state", "completed"));
    }
    var dq = dlq.get(id);
    if (dq.isPresent()) {
      return ResponseEntity.ok(Map.of("task_id", id, "state", "dlq"));
    }
    return ResponseEntity.status(404).body(Map.of("task_id", id, "state", "unknown"));
  }
}
