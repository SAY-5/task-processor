package com.say5.taskproc.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "task-processor")
public class TaskProcessorProperties {

  /** Main SQS queue name for incoming tasks. */
  private String mainQueueName = "tasks";

  /** SQS queue name for tasks that exhausted retries. */
  private String dlqQueueName = "tasks-dlq";

  /** DDB table for in-progress (started, not yet completed) tasks. Used as the dedup table. */
  private String inProgressTableName = "tasks_in_progress";

  /** DDB table for successfully completed tasks. */
  private String completedTableName = "tasks_completed";

  /** DDB table for tasks that exhausted retries. */
  private String dlqTableName = "tasks_dlq";

  /** Maximum number of attempts before a task is routed to the DLQ. */
  private int maxAttempts = 3;

  /** SQS receive batch size (max 10). */
  private int batchSize = 10;

  /** SQS long-poll wait seconds (0-20). */
  private int waitTimeSeconds = 5;

  /** SQS message visibility timeout, seconds. */
  private int visibilityTimeoutSeconds = 30;

  /** Stable identifier for this consumer instance (CloudWatch dimension). */
  private String consumerId = "consumer-local";

  /** Whether the consumer poll loop should run. Disabled in some test contexts. */
  private boolean consumerEnabled = true;

  /** Whether the CloudWatch dashboard installer should run at startup. */
  private boolean dashboardInstallEnabled = true;

  /** Path inside the JAR (or filesystem) of the dashboard JSON template. */
  private String dashboardJsonPath = "classpath:cloudwatch/dashboard.json";

  /** CloudWatch namespace. */
  private String metricsNamespace = "TaskProcessor";

  public String getMainQueueName() {
    return mainQueueName;
  }

  public void setMainQueueName(String v) {
    this.mainQueueName = v;
  }

  public String getDlqQueueName() {
    return dlqQueueName;
  }

  public void setDlqQueueName(String v) {
    this.dlqQueueName = v;
  }

  public String getInProgressTableName() {
    return inProgressTableName;
  }

  public void setInProgressTableName(String v) {
    this.inProgressTableName = v;
  }

  public String getCompletedTableName() {
    return completedTableName;
  }

  public void setCompletedTableName(String v) {
    this.completedTableName = v;
  }

  public String getDlqTableName() {
    return dlqTableName;
  }

  public void setDlqTableName(String v) {
    this.dlqTableName = v;
  }

  public int getMaxAttempts() {
    return maxAttempts;
  }

  public void setMaxAttempts(int v) {
    this.maxAttempts = v;
  }

  public int getBatchSize() {
    return batchSize;
  }

  public void setBatchSize(int v) {
    this.batchSize = v;
  }

  public int getWaitTimeSeconds() {
    return waitTimeSeconds;
  }

  public void setWaitTimeSeconds(int v) {
    this.waitTimeSeconds = v;
  }

  public int getVisibilityTimeoutSeconds() {
    return visibilityTimeoutSeconds;
  }

  public void setVisibilityTimeoutSeconds(int v) {
    this.visibilityTimeoutSeconds = v;
  }

  public String getConsumerId() {
    return consumerId;
  }

  public void setConsumerId(String v) {
    this.consumerId = v;
  }

  public boolean isConsumerEnabled() {
    return consumerEnabled;
  }

  public void setConsumerEnabled(boolean v) {
    this.consumerEnabled = v;
  }

  public boolean isDashboardInstallEnabled() {
    return dashboardInstallEnabled;
  }

  public void setDashboardInstallEnabled(boolean v) {
    this.dashboardInstallEnabled = v;
  }

  public String getDashboardJsonPath() {
    return dashboardJsonPath;
  }

  public void setDashboardJsonPath(String v) {
    this.dashboardJsonPath = v;
  }

  public String getMetricsNamespace() {
    return metricsNamespace;
  }

  public void setMetricsNamespace(String v) {
    this.metricsNamespace = v;
  }
}
