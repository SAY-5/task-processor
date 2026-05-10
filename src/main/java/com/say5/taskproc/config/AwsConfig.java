package com.say5.taskproc.config;

import java.net.URI;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sqs.SqsClient;

/**
 * AWS client wiring. Endpoint, region, and credentials are read from {@code aws.*} properties so
 * the same beans serve localstack (test/dev) and real AWS without code changes.
 */
@Configuration
@EnableConfigurationProperties(TaskProcessorProperties.class)
public class AwsConfig {

  @Value("${aws.region:us-east-1}")
  private String region;

  @Value("${aws.endpoint:}")
  private String endpoint;

  @Value("${aws.access-key-id:test}")
  private String accessKeyId;

  @Value("${aws.secret-access-key:test}")
  private String secretAccessKey;

  private StaticCredentialsProvider credentials() {
    return StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKeyId, secretAccessKey));
  }

  private boolean hasEndpoint() {
    return endpoint != null && !endpoint.isBlank();
  }

  @Bean
  SqsClient sqsClient() {
    var b =
        SqsClient.builder()
            .region(Region.of(region))
            .credentialsProvider(credentials())
            .httpClient(UrlConnectionHttpClient.create());
    if (hasEndpoint()) {
      b.endpointOverride(URI.create(endpoint));
    }
    return b.build();
  }

  @Bean
  DynamoDbClient dynamoDbClient() {
    var b =
        DynamoDbClient.builder()
            .region(Region.of(region))
            .credentialsProvider(credentials())
            .httpClient(UrlConnectionHttpClient.create());
    if (hasEndpoint()) {
      b.endpointOverride(URI.create(endpoint));
    }
    return b.build();
  }

  @Bean
  CloudWatchClient cloudWatchClient() {
    var b =
        CloudWatchClient.builder()
            .region(Region.of(region))
            .credentialsProvider(credentials())
            .httpClient(UrlConnectionHttpClient.create());
    if (hasEndpoint()) {
      b.endpointOverride(URI.create(endpoint));
    }
    return b.build();
  }
}
