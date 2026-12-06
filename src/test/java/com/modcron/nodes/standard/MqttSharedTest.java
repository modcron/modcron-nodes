// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class MqttSharedTest {

  @Test
  void topicFiltersMatchLikeMqtt() {
    assertThat(MqttShared.matches("a/b", "a/b")).isTrue();
    assertThat(MqttShared.matches("a/b", "a/c")).isFalse();
    assertThat(MqttShared.matches("a/+/c", "a/b/c")).isTrue();
    assertThat(MqttShared.matches("a/+/c", "a/b/d")).isFalse();
    assertThat(MqttShared.matches("a/+", "a/b/c")).isFalse();
    assertThat(MqttShared.matches("a/#", "a/b/c")).isTrue();
    assertThat(MqttShared.matches("a/#", "a")).isTrue();
    assertThat(MqttShared.matches("#", "x/y")).isTrue();
    assertThat(MqttShared.matches("+/b", "/b")).isTrue();
    assertThat(MqttShared.matches("a/b/c", "a/b")).isFalse();
    assertThat(MqttShared.matches("#", "$SYS/uptime")).isFalse();
    assertThat(MqttShared.matches("+/uptime", "$SYS/uptime")).isFalse();
    assertThat(MqttShared.matches("$SYS/#", "$SYS/uptime")).isTrue();
  }

  @Test
  void brokerAddressesBecomeClientUris() {
    assertThat(MqttShared.serverUri("broker.example.com", false))
        .isEqualTo("tcp://broker.example.com");
    assertThat(MqttShared.serverUri("broker:1883", false)).isEqualTo("tcp://broker:1883");
    assertThat(MqttShared.serverUri("mqtt://broker:1883/", false)).isEqualTo("tcp://broker:1883");
    assertThat(MqttShared.serverUri("tcp://broker:1883", true)).isEqualTo("ssl://broker:1883");
    assertThat(MqttShared.serverUri("mqtts://broker:8883", false)).isEqualTo("ssl://broker:8883");
    assertThat(MqttShared.serverUri("ws://broker:80/mqtt", false)).isEqualTo("ws://broker:80/mqtt");
    assertThat(MqttShared.serverUri("ws://broker:80/mqtt", true)).isEqualTo("wss://broker:80/mqtt");
    assertThat(MqttShared.serverUri("[::1]:1883", false)).isEqualTo("tcp://[::1]:1883");
    assertThatThrownBy(() -> MqttShared.serverUri("", false)).hasMessageContaining("required");
    assertThatThrownBy(() -> MqttShared.serverUri("http://x", false))
        .hasMessageContaining("Unknown scheme");
    assertThatThrownBy(() -> MqttShared.serverUri("tcp://", false))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> MqttShared.serverUri("tcp://host/path", false))
        .hasMessageContaining("path");
  }

  @Test
  void aBrokerAddressWithUserInfoIsRefusedWithoutRepeatingIt() {
    for (String address :
        new String[] {
          "tcp://user:hunter2@broker:1883",
          "user:hunter2@broker:1883",
          "mqtts://user@broker",
          "ws://u:hunter2@broker:80/mqtt",
          "tcp://:hunter2@broker"
        }) {
      assertThatThrownBy(() -> MqttShared.serverUri(address, false))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("User name")
          .hasMessageContaining("Password")
          .message()
          .doesNotContain("hunter2");
    }
    // An @ after the host is not user info.
    assertThat(MqttShared.serverUri("ws://broker:80/mqtt@x", false))
        .isEqualTo("ws://broker:80/mqtt@x");
  }

  @Test
  void theAddressForLogsNeverHasUserInfo() {
    assertThat(MqttShared.withoutUserInfo("tcp://user:hunter2@broker:1883"))
        .isEqualTo("tcp://broker:1883");
    assertThat(MqttShared.withoutUserInfo("ws://u:p@broker/mqtt@x"))
        .isEqualTo("ws://broker/mqtt@x");
    assertThat(MqttShared.withoutUserInfo("tcp://broker:1883")).isEqualTo("tcp://broker:1883");
    var s = new MqttShared.Settings("tcp://user:hunter2@broker:1883", "c", "u", "p");
    assertThat(s.address()).isEqualTo("tcp://broker:1883").doesNotContain("hunter2");
  }

  @Test
  void backOffDoublesUpToAMinuteTwentyPercentEarlierOrLater() {
    for (int attempt = 0; attempt < 12; attempt++) {
      long base = Math.min(60, 1L << attempt) * 1000;
      long v = MqttShared.backoffMillis(attempt);
      assertThat(v).isBetween(Math.round(base * 0.8), Math.round(base * 1.2));
    }
    assertThat(MqttShared.backoffMillis(1000)).isLessThanOrEqualTo(72_000);
  }

  @Test
  void settingsWithTheSameValuesShareAKeyAndThePasswordIsNotInIt() {
    var a = new MqttShared.Settings("tcp://h:1", "c", "u", "secret-password");
    var b = new MqttShared.Settings("tcp://h:1", "c", "u", "secret-password");
    var c = new MqttShared.Settings("tcp://h:1", "c", "u", "other");
    assertThat(a.key()).isEqualTo(b.key());
    assertThat(a.key()).isNotEqualTo(c.key());
    assertThat(a.key().toString()).doesNotContain("secret-password");
  }
}
