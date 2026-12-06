// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * The MQTT broker service's Client id is not copied when a service is duplicated: two connections
 * with one client id push each other off the broker.
 */
class MqttBrokerDuplicateTest {

  @Test
  void theCatalogueShowsOnlyTheClientIdAsNotCopiedOnDuplicate() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(MqttBroker.class).build();
    engine.start();
    try {
      var broker =
          engine.monitor().serviceTypes().stream()
              .filter(t -> t.id().equals("mqtt-broker"))
              .findFirst()
              .orElseThrow();
      assertThat(broker.fields().stream().filter(f -> f.notCopiedOnDuplicate()).map(f -> f.name()))
          .containsExactly("clientId");
      var clientId =
          broker.fields().stream().filter(f -> f.name().equals("clientId")).findFirst().get();
      assertThat(clientId.help()).contains("A duplicate of this service leaves it empty");
    } finally {
      engine.shutdown(Duration.ZERO);
    }
  }

  @Test
  void aDuplicateLeavesTheClientIdEmptyAndSaysSo() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(MqttBroker.class).build();
    engine.start();
    try {
      engine
          .configure()
          .putService(
              "server",
              "plant",
              "mqtt-broker",
              new JsonMapper()
                  .readTree("{\"url\":\"broker.example:1883\",\"clientId\":\"modcron-plant\"}"));
      var copy = engine.configure().duplicateService("server", "plant", "server", "plant-2", null);
      assertThat(copy.service().settings().has("clientId")).isFalse();
      assertThat(copy.service().settings().get("url").asString()).isEqualTo("broker.example:1883");
      assertThat(copy.cleared()).containsExactly("clientId");
    } finally {
      engine.shutdown(Duration.ZERO);
    }
  }
}
