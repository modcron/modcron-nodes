// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ConnectionNeed;
import com.modcron.node.ServiceView;
import org.junit.jupiter.api.Test;

/**
 * The standard nodes that keep a connection declare it in {@code
 * connections(config)}, so the deploy counts it; MQTT opens exactly those needs (the NodeHarness
 * refuses any other, so the MQTT node tests check that too).
 */
class ConnectionNeedsDeclaredTest {

  @Test
  void webSocketInDeclaresItsOutboundConnectionInConnectModeOnly() {
    var connect =
        new WebSocketIn.Config(
            "connect", null, "wss://feed.example.com/x", null, null, null, null, null, null, null);
    assertThat(new WebSocketIn().connections(connect, ServiceView.NONE))
        .containsExactly(ConnectionNeed.outboundWebSocket(true));
    var plain =
        new WebSocketIn.Config(
            "connect", null, "ws://feed.example.com/x", null, null, null, null, null, null, null);
    assertThat(new WebSocketIn().connections(plain, ServiceView.NONE).get(0).bytes())
        .isEqualTo(ConnectionNeed.OUTBOUND_WEBSOCKET_BYTES);
    var listen =
        new WebSocketIn.Config("listen", "/chat", null, null, null, null, null, null, null, null);
    assertThat(new WebSocketIn().connections(listen, ServiceView.NONE)).isEmpty();
  }

  /** Services by name, as the engine's view would give them. */
  static ServiceView services(java.util.Map<String, MqttBroker> brokers) {
    return new ServiceView() {
      @Override
      @SuppressWarnings("unchecked")
      public <S extends Record> S service(String name, Class<S> type) {
        MqttBroker b = brokers.get(name);
        return b != null && type == MqttBroker.class ? (S) b : null;
      }
    };
  }

  static MqttBroker broker(String url, String clientId, String password) {
    return new MqttBroker(url, clientId, "user", password, false, false);
  }

  @Test
  void mqttDeclaresItsBrokersClientByTheBrokersSettingsSoTwoServicesOfOneBrokerDeclareOne()
      throws Exception {
    // keyed by what MqttShared shares a client by
    var view =
        services(
            java.util.Map.of(
                "b1", broker("tcp://broker:1883", "id-1", "secret"),
                "b2", broker("tcp://broker:1883", "id-1", "secret"),
                "other", broker("tcp://broker:1883", "id-2", "secret")));
    var in1 = new MqttIn.Config("b1", "sensors/#", 0, null, null);
    var in2 = new MqttIn.Config("b2", "sensors/#", 0, null, null);
    var settings = broker("tcp://broker:1883", "id-1", "secret").settings();
    assertThat(new MqttIn().connections(in1, view))
        .containsExactly(
            MqttShared.clientNeed(settings), MqttShared.filterNeed(settings, "sensors/#"));
    assertThat(new MqttIn().connections(in2, view))
        .as("the same broker under another name: the same needs")
        .isEqualTo(new MqttIn().connections(in1, view));
    var out = new MqttOut.Config("b2", "x", 0, false, null, null, null);
    assertThat(new MqttOut().connections(out, view))
        .containsExactly(MqttShared.clientNeed(settings));
    assertThat(
            new MqttOut()
                .connections(new MqttOut.Config("other", "x", 0, false, null, null, null), view))
        .as("another client id: another client")
        .doesNotContain(MqttShared.clientNeed(settings));
    // the key is a hash: no name, no password
    var key = MqttShared.clientNeed(settings).key();
    assertThat(key).hasSize(64).doesNotContain("secret").doesNotContain("b1");
    // a service the config names that does not exist: no need, no exception
    assertThat(new MqttIn().connections(new MqttIn.Config("none", "x", 0, null, null), view))
        .isEmpty();
  }
}
