package com.say5.taskproc.cloudwatch;

import com.say5.taskproc.config.TaskProcessorProperties;
import jakarta.annotation.PostConstruct;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.PutDashboardRequest;

/**
 * Installs the committed dashboard JSON via {@code PutDashboard} at startup. {@code PutDashboard}
 * is idempotent — it replaces the dashboard body each call — so this is safe to run on every boot.
 */
@Component
public class DashboardInstaller {

  private static final Logger log = LoggerFactory.getLogger(DashboardInstaller.class);
  static final String DASHBOARD_NAME = "TaskProcessor";

  private final CloudWatchClient cw;
  private final TaskProcessorProperties props;
  private final ResourceLoader loader;

  public DashboardInstaller(
      CloudWatchClient cw, TaskProcessorProperties props, ResourceLoader loader) {
    this.cw = cw;
    this.props = props;
    this.loader = loader;
  }

  @PostConstruct
  public void install() {
    if (!props.isDashboardInstallEnabled()) {
      log.info("Dashboard install disabled");
      return;
    }
    try {
      String body = readDashboardBody();
      cw.putDashboard(
          PutDashboardRequest.builder()
              .dashboardName(DASHBOARD_NAME)
              .dashboardBody(body)
              .build());
      log.info("Installed CloudWatch dashboard {}", DASHBOARD_NAME);
    } catch (Exception e) {
      log.warn("Dashboard install failed (non-fatal): {}", e.toString());
    }
  }

  String readDashboardBody() throws Exception {
    Resource r = loader.getResource(props.getDashboardJsonPath());
    try (InputStream in = r.getInputStream()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
