package com.say5.taskproc.unit;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * The committed dashboard JSON is the contract surface for ops. If this parses and contains the
 * expected widgets, {@code aws cloudwatch put-dashboard --dashboard-body $(cat ...)} will work.
 */
class DashboardJsonTest {

  @Test
  void dashboard_json_parses_and_has_expected_widgets() throws Exception {
    Path p = Path.of("infra/cloudwatch/dashboard.json");
    assertThat(Files.exists(p)).as("dashboard.json must exist on disk").isTrue();

    ObjectMapper m = new ObjectMapper();
    JsonNode root = m.readTree(Files.readString(p));

    JsonNode widgets = root.get("widgets");
    assertThat(widgets).isNotNull();
    assertThat(widgets.isArray()).isTrue();
    assertThat(widgets.size()).isGreaterThanOrEqualTo(4);

    // Each widget needs the AWS-required shape: type, x, y, width, height, properties.
    for (JsonNode w : widgets) {
      assertThat(w.get("type").asText()).isEqualTo("metric");
      assertThat(w.has("x")).isTrue();
      assertThat(w.has("y")).isTrue();
      assertThat(w.has("width")).isTrue();
      assertThat(w.has("height")).isTrue();
      assertThat(w.has("properties")).isTrue();
      assertThat(w.get("properties").get("metrics")).isNotNull();
    }

    // Expect at least one widget per: processed, failed, latency, queue depth.
    String dump = root.toString();
    assertThat(dump).contains("Tasks.Processed");
    assertThat(dump).contains("Tasks.Failed");
    assertThat(dump).contains("Tasks.LatencyMs");
    assertThat(dump).contains("Tasks.QueueDepth");
  }

  @Test
  void infra_and_classpath_dashboard_json_stay_in_sync() throws Exception {
    Path infra = Path.of("infra/cloudwatch/dashboard.json");
    Path resource = Path.of("src/main/resources/cloudwatch/dashboard.json");

    // Compare as parsed JSON, not bytes, so whitespace-only diffs don't flag.
    ObjectMapper m = new ObjectMapper();
    JsonNode a = m.readTree(Files.readString(infra));
    JsonNode b = m.readTree(Files.readString(resource));
    assertThat(a)
        .as("infra/cloudwatch/dashboard.json and src/main/resources/cloudwatch/dashboard.json must be identical -- the latter is the runtime classpath copy the service installs at boot; the former is the operator-facing one for `aws cloudwatch put-dashboard`")
        .isEqualTo(b);
  }
}
