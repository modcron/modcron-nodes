// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTypeInfo;
import java.util.List;
import org.junit.jupiter.api.Test;

/** What the configuration window and bots see of every node type of this plugin. */
class CatalogueTest {
  @Test
  void everyNodeTypeIsDescribedAndEveryFieldHasHelp() {
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                HttpIn.class,
                Schedule.class,
                HttpRequestNode.class,
                HttpResponse.class,
                Change.class,
                Router.class,
                JsFunction.class,
                Transform.class,
                Hash.class,
                Filter.class,
                Split.class,
                Dns.class,
                Ping.class,
                MqttIn.class,
                MqttOut.class,
                Llm.class,
                Delay.class,
                Batch.class,
                Join.class,
                FileRead.class,
                FileWrite.class,
                FileWatch.class,
                Csv.class,
                Xml.class,
                Yaml.class,
                WebSocketIn.class,
                WebSocketOut.class,
                MqttBroker.class,
                TcpOut.class,
                TcpRequest.class,
                UdpOut.class,
                DateTime.class,
                Zip.class,
                LlmEndpoint.class,
                SecretKey.class)
            .build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      var services = engine.monitor().serviceTypes();
      assertThat(services.stream().map(t -> t.id()).toList())
          .containsExactlyInAnyOrder("mqtt-broker", "llm-endpoint", "secret-key");
      for (var st : services) {
        assertThat(st.fields())
            .as(st.id())
            .isNotEmpty()
            .allSatisfy(f -> assertThat(f.help()).isNotBlank());
      }
      types = engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    assertThat(types).hasSize(32);
    for (NodeTypeInfo t : types) {
      assertThat(t.description()).as(t.id()).isNotBlank();
      assertThat(t.icon()).as(t.id()).isNotBlank();
      for (var f : t.fields()) {
        assertThat(f.help()).as(t.id() + "." + f.name()).isNotBlank();
        assertThat(f.label()).as(t.id() + "." + f.name()).isNotBlank();
        if (f.showWhen() != null && !f.showWhen().isEmpty()) {
          assertThat(f.showWhen()).as(t.id() + "." + f.name()).matches("[A-Za-z]+!?=[^=!]+");
          String other = f.showWhen().split("!?=")[0];
          assertThat(t.fields()).as(t.id() + "." + f.name()).anyMatch(x -> x.name().equals(other));
        }
      }
    }
    // A message in the handler at a reset leaves by the error output.
    for (String id : List.of("join", "delay", "batch")) {
      assertThat(
              types.stream().filter(t -> t.id().equals(id)).findFirst().orElseThrow().description())
          .as(id)
          .contains("at the moment of a reset")
          .contains("the node was reset while handling this message");
    }
    assertThat(
            types.stream()
                .filter(t -> t.id().equals("js-function"))
                .findFirst()
                .orElseThrow()
                .shortName())
        .isEqualTo("JS f()");
  }

  private static com.modcron.engine.FieldInfo field(
      List<NodeTypeInfo> types, String type, String name) {
    return types.stream()
        .filter(t -> t.id().equals(type))
        .findFirst()
        .orElseThrow()
        .fields()
        .stream()
        .filter(f -> f.name().equals(name))
        .findFirst()
        .orElseThrow();
  }

  @Test
  void theListenerFieldsNameTheirPathAndMethodForTheDraftCheck() {
    var http = listenerField(HttpIn.Config.class);
    assertThat(http.pathField()).isEqualTo("path");
    assertThat(http.methodField()).isEqualTo("method");
    var ws = listenerField(WebSocketIn.Config.class);
    assertThat(ws.pathField()).isEqualTo("path");
    assertThat(ws.webSocket()).isTrue();
  }

  private static com.modcron.node.Field listenerField(Class<? extends Record> config) {
    return java.util.Arrays.stream(config.getRecordComponents())
        .filter(c -> c.getName().equals("listener"))
        .findFirst()
        .orElseThrow()
        .getAnnotation(com.modcron.node.Field.class);
  }
}
