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

  /**
   * A service with 'Keep messages while away' on is duplicated all the
   * same; the copy, its client id cleared, shows the draft problem saying why it needs one.
   */
  @Test
  void aDuplicateOfAServiceThatKeepsMessagesIsMadeAndTheDraftSaysItNeedsAClientId() {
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
                  .readTree(
                      "{\"url\":\"broker.example:1883\",\"clientId\":\"modcron-plant\","
                          + "\"keepWhileAway\":true}"));
      assertThat(engine.configure().check().problems()).isEmpty();
      var copy = engine.configure().duplicateService("server", "plant", "server", "plant-2", null);
      assertThat(copy.cleared()).containsExactly("clientId");
      assertThat(copy.service().settings().get("keepWhileAway").asBoolean()).isTrue();
      var problems = engine.configure().check().problems();
      assertThat(problems)
          .singleElement()
          .satisfies(
              p -> {
                assertThat(p.message()).contains("plant-2").contains("needs a fixed Client id");
              });
    } finally {
      engine.shutdown(Duration.ZERO);
    }
  }
}
