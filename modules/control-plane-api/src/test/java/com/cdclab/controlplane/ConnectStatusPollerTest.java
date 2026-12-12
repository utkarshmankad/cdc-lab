package com.cdclab.controlplane;

import static com.cdclab.controlplane.ConnectStatusPoller.DOWN;
import static com.cdclab.controlplane.ConnectStatusPoller.PAUSED;
import static com.cdclab.controlplane.ConnectStatusPoller.RUNNING;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ConnectStatusPollerTest {
  private static int health(String connector, String... tasks) {
    var list = new ArrayList<ConnectClient.Task>();
    for (String state : tasks) {
      list.add(new ConnectClient.Task(list.size(), state, "connect-1:8083", null));
    }
    return ConnectStatusPoller.health(new ConnectClient.Status(connector, "connect-1:8083", list));
  }

  @ParameterizedTest
  @CsvSource({
    "RUNNING, RUNNING, 1",
    "RUNNING, PAUSED, 0",
    "RUNNING, FAILED, -1",
    "RUNNING, UNASSIGNED, -1",
    "PAUSED, PAUSED, 0",
    "PAUSED, RUNNING, 0",
    "FAILED, RUNNING, -1",
    "UNASSIGNED, UNASSIGNED, -1"
  })
  void connectorIsOnlyAsHealthyAsItsTask(String connector, String task, int expected) {
    assertThat(health(connector, task)).isEqualTo(expected);
  }

  @Test
  void theWorstTaskDecidesAndARunningConnectorNeedsOne() {
    assertThat(health("RUNNING", "RUNNING", "RUNNING")).isEqualTo(RUNNING);
    assertThat(health("RUNNING", "RUNNING", "FAILED", "PAUSED")).isEqualTo(DOWN);
    assertThat(health("RUNNING")).isEqualTo(DOWN);
    assertThat(health("PAUSED")).isEqualTo(PAUSED);
  }

  @Test
  void workerHostsKeepTheFailoverOrder() {
    assertThat(
            new ConnectClient("http://connect-2:8083,http://connect-1:8083,http://connect-2:8083")
                .workerHosts())
        .containsExactly("connect-2", "connect-1");
  }
}
