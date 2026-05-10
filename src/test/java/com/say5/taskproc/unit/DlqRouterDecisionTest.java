package com.say5.taskproc.unit;

import static org.assertj.core.api.Assertions.assertThat;

import com.say5.taskproc.config.TaskProcessorProperties;
import com.say5.taskproc.ddb.DlqRepo;
import com.say5.taskproc.ddb.QueueUrlCache;
import com.say5.taskproc.dlq.DlqRouter;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.services.sqs.SqsClient;

class DlqRouterDecisionTest {

  @Test
  void routes_when_attempt_plus_one_meets_max() {
    TaskProcessorProperties props = new TaskProcessorProperties();
    props.setMaxAttempts(3);

    DlqRouter router =
        new DlqRouter(
            props,
            Mockito.mock(DlqRepo.class),
            Mockito.mock(SqsClient.class),
            Mockito.mock(QueueUrlCache.class));

    // attempt is the count of *completed* attempts. Current run is attempt+1.
    assertThat(router.shouldDlq(0)).isFalse(); // run 1 -> retry
    assertThat(router.shouldDlq(1)).isFalse(); // run 2 -> retry
    assertThat(router.shouldDlq(2)).isTrue(); // run 3 hits max -> DLQ
    assertThat(router.shouldDlq(5)).isTrue();
  }
}
