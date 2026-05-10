package com.say5.taskproc.integration;

import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.containers.localstack.LocalStackContainer.Service;
import org.testcontainers.utility.DockerImageName;

/**
 * One shared localstack container per JVM. Tests share the container and clean their own
 * resources (queues, tables) via unique names per test class.
 */
final class LocalstackBase {

  static final LocalStackContainer LOCALSTACK =
      new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8.1"))
          .withServices(Service.SQS, Service.DYNAMODB, Service.CLOUDWATCH);

  private LocalstackBase() {}

  static {
    LOCALSTACK.start();
    Runtime.getRuntime().addShutdownHook(new Thread(LOCALSTACK::stop));
  }

  static String endpoint() {
    return LOCALSTACK.getEndpoint().toString();
  }
}
