package com.say5.taskproc.ddb;

import com.say5.taskproc.config.TaskProcessorProperties;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ResourceInUseException;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;

@Component
public class TableBootstrap {

  private static final Logger log = LoggerFactory.getLogger(TableBootstrap.class);

  private final DynamoDbClient ddb;
  private final SqsClient sqs;
  private final TaskProcessorProperties props;

  public TableBootstrap(DynamoDbClient ddb, SqsClient sqs, TaskProcessorProperties props) {
    this.ddb = ddb;
    this.sqs = sqs;
    this.props = props;
  }

  @PostConstruct
  public void bootstrap() {
    createTableIfMissing(props.getInProgressTableName());
    createTableIfMissing(props.getCompletedTableName());
    createTableIfMissing(props.getDlqTableName());
    createQueueIfMissing(props.getMainQueueName());
    createQueueIfMissing(props.getDlqQueueName());
  }

  private void createTableIfMissing(String name) {
    try {
      ddb.createTable(
          CreateTableRequest.builder()
              .tableName(name)
              .keySchema(KeySchemaElement.builder().attributeName("task_id").keyType(KeyType.HASH).build())
              .attributeDefinitions(
                  AttributeDefinition.builder()
                      .attributeName("task_id")
                      .attributeType(ScalarAttributeType.S)
                      .build())
              .billingMode(BillingMode.PAY_PER_REQUEST)
              .build());
      log.info("Created DDB table {}", name);
    } catch (ResourceInUseException e) {
      log.debug("DDB table {} already exists", name);
    }
  }

  private void createQueueIfMissing(String name) {
    try {
      sqs.createQueue(CreateQueueRequest.builder().queueName(name).build());
      log.info("Created SQS queue {}", name);
    } catch (RuntimeException e) {
      // CreateQueue is idempotent in SQS (returns existing URL if attrs match), so this is mostly
      // for unrecoverable wiring issues. Log and proceed; the consumer's GetQueueUrl will surface
      // any real problem.
      log.debug("SQS createQueue {} returned: {}", name, e.toString());
    }
  }
}
