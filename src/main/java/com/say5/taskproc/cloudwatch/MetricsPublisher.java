package com.say5.taskproc.cloudwatch;

import com.say5.taskproc.config.TaskProcessorProperties;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.Dimension;
import software.amazon.awssdk.services.cloudwatch.model.MetricDatum;
import software.amazon.awssdk.services.cloudwatch.model.PutMetricDataRequest;
import software.amazon.awssdk.services.cloudwatch.model.StandardUnit;

/**
 * Per-consumer CloudWatch metrics with {@code (consumer_id, task_type)} dimensions.
 *
 * <p>Emits four series:
 *
 * <ul>
 *   <li>{@code Tasks.Processed} — successful completions (count)
 *   <li>{@code Tasks.Failed} — failed runs (count, distinct from DLQ events)
 *   <li>{@code Tasks.LatencyMs} — processing latency (milliseconds)
 *   <li>{@code Tasks.QueueDepth} — visible message count, dimensioned by queue name
 * </ul>
 */
@Component
public class MetricsPublisher {

  private static final Logger log = LoggerFactory.getLogger(MetricsPublisher.class);

  private final CloudWatchClient cw;
  private final TaskProcessorProperties props;

  public MetricsPublisher(CloudWatchClient cw, TaskProcessorProperties props) {
    this.cw = cw;
    this.props = props;
  }

  public void recordProcessed(String taskType, long latencyMs) {
    putBatch(
        List.of(
            datum("Tasks.Processed", 1.0, StandardUnit.COUNT, taskTypeDims(taskType)),
            datum("Tasks.LatencyMs", latencyMs, StandardUnit.MILLISECONDS, taskTypeDims(taskType))));
  }

  public void recordFailed(String taskType) {
    putBatch(List.of(datum("Tasks.Failed", 1.0, StandardUnit.COUNT, taskTypeDims(taskType))));
  }

  public void recordQueueDepth(String queueName, double depth) {
    putBatch(
        List.of(
            datum(
                "Tasks.QueueDepth",
                depth,
                StandardUnit.COUNT,
                List.of(
                    Dimension.builder().name("consumer_id").value(props.getConsumerId()).build(),
                    Dimension.builder().name("queue_name").value(queueName).build()))));
  }

  private List<Dimension> taskTypeDims(String taskType) {
    return List.of(
        Dimension.builder().name("consumer_id").value(props.getConsumerId()).build(),
        Dimension.builder().name("task_type").value(taskType == null ? "unknown" : taskType).build());
  }

  private MetricDatum datum(String name, double value, StandardUnit unit, List<Dimension> dims) {
    return MetricDatum.builder()
        .metricName(name)
        .value(value)
        .unit(unit)
        .timestamp(Instant.now())
        .dimensions(dims)
        .build();
  }

  private void putBatch(List<MetricDatum> data) {
    try {
      cw.putMetricData(
          PutMetricDataRequest.builder()
              .namespace(props.getMetricsNamespace())
              .metricData(data)
              .build());
    } catch (RuntimeException e) {
      // Metrics are best-effort. Don't fail the message handler if CW is hiccuping.
      log.warn("PutMetricData failed: {}", e.toString());
    }
  }
}
