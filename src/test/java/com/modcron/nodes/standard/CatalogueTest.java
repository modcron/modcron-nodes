// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTypeInfo;
import java.util.List;
import org.junit.jupiter.api.Test;

/** What the configuration window and bots see of every node type of this plugin. */
class CatalogueTest {
  /** Every node type and service type of this plugin. */
  static final Class<?>[] TYPES = {
      HttpIn.class,
      Schedule.class,
      HttpRequestNode.class,
      Change.class,
      Template.class,
      ListNode.class,
      CompareLists.class,
      CombineLists.class,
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
      Delay.class,
      Watchdog.class,
      Batch.class,
      Join.class,
      FileRead.class,
      FileWrite.class,
      StreamBuffer.class,
      StreamNodeType.class,
      FileWatch.class,
      Csv.class,
      Xml.class,
      Yaml.class,
      WebSocketIn.class,
      WebSocketOut.class,
      MqttBroker.class,
      TcpOut.class,
      TcpRequest.class,
      TcpResponse.class,
      UdpOut.class,
      TcpIn.class,
      UdpIn.class,
      DateTime.class,
      Zip.class,
      Compress.class,
      Encrypt.class,
      AgeKeyPair.class,
      Sign.class,
      SigningKey.class,
      ExecuteScript.class,
      Regex.class,
      SecretKey.class,
      ScriptSecret.class
  };

  @Test
  void everyNodeTypeIsDescribedAndEveryFieldHasHelp() {
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(TYPES)
            .build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      var services = engine.monitor().serviceTypes();
      assertThat(services.stream().map(t -> t.id()).toList())
          .containsExactlyInAnyOrder("mqtt-broker", "secret-key", "script-secret", "age-key-pair", "signing-key");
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
    assertThat(types).hasSize(45);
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
        .isEqualTo("JS Function");
  }

  @Test
  void aNodesTimeLimitLabelNamesWhatItBounds() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(TYPES).build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      types = engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    // node id, field key, the label (the unit stays in it)
    String[][] expected = {
      {"js-function", "timeoutMillis", "Script time limit (milliseconds)"},
      {"execute-script", "timeLimit", "Script time limit (seconds)"},
      {"regex", "timeLimitMillis", "Match time limit (milliseconds)"},
      {"http-request", "timeoutSeconds", "Answer time limit (seconds)"},
      {"dns", "timeoutSeconds", "Lookup time limit (seconds)"},
      {"ping", "timeoutSeconds", "Ping time limit (seconds)"},
      {"mqtt-out", "timeoutSeconds", "Publish time limit (seconds)"},
      {"join", "timeoutSeconds", "Group wait time limit (seconds)"}
    };
    for (String[] e : expected) {
      var node = types.stream().filter(t -> t.id().equals(e[0])).findFirst().orElseThrow();
      var field = node.fields().stream().filter(f -> f.name().equals(e[1])).findFirst().orElseThrow();
      assertThat(field.label()).as(e[0] + "." + e[1]).contains(e[2]);
    }
    // never a bare "Time limit": the engine's own time limit per message is another thing
    for (NodeTypeInfo t : types) {
      for (var f : t.fields()) {
        assertThat(f.label()).as(t.id() + "." + f.name()).doesNotStartWith("Time limit");
      }
    }
  }

  @Test
  void templatesTextGetsThePathPickerOfOtherTemplateFields() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(TYPES).build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      types = engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    NodeTypeInfo template = types.stream().filter(t -> t.id().equals("template")).findFirst().orElseThrow();
    NodeTypeInfo http = types.stream().filter(t -> t.id().equals("http-request")).findFirst().orElseThrow();
    var text = template.fields().stream().filter(f -> f.name().equals("text")).findFirst().orElseThrow();
    var body = http.fields().stream().filter(f -> f.name().equals("body")).findFirst().orElseThrow();
    assertThat(text.kind()).isEqualTo(body.kind());
    assertThat(text.templates()).isTrue().isEqualTo(body.templates());
    var writeTo = template.fields().stream().filter(f -> f.name().equals("writeTo")).findFirst().orElseThrow();
    assertThat(writeTo.kind()).isEqualTo("path");
    assertThat(writeTo.defaultValue().asString()).isEqualTo("payload");
    var result = template.fields().stream().filter(f -> f.name().equals("result")).findFirst().orElseThrow();
    assertThat(result.options()).containsExactly("Text", "JSON");
    assertThat(result.defaultValue().asString()).isEqualTo("Text");
    assertThat(template.category()).isEqualTo("logic");
    assertThat(template.simulateSafe()).isTrue();
  }

  @Test
  void jsFunctionIsTheOnlyNodeInTheCodeSectionAndTheOthersKeepTheirs() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(TYPES).build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      types = engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    var js = types.stream().filter(t -> t.id().equals("js-function")).findFirst().orElseThrow();
    assertThat(js.category()).isEqualTo("code");
    assertThat(types.stream().filter(t -> "code".equals(t.category())).map(t -> t.id()).toList())
        .containsExactly("js-function");
    for (String id : List.of("template", "change", "router", "transform", "filter", "regex", "hash")) {
      var node = types.stream().filter(t -> t.id().equals(id)).findFirst().orElseThrow();
      assertThat(node.category()).as(id).isEqualTo("logic");
    }
  }

  @Test
  void theStreamConnectorsAreThoseOfFileReadFileWriteStreamBufferStreamAndHttpRequest() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(TYPES).build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      types = engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    NodeTypeInfo read = types.stream().filter(t -> t.id().equals("file-read")).findFirst().orElseThrow();
    NodeTypeInfo write = types.stream().filter(t -> t.id().equals("file-write")).findFirst().orElseThrow();
    NodeTypeInfo buffer = types.stream().filter(t -> t.id().equals("stream-buffer")).findFirst().orElseThrow();
    assertThat(read.streamOutputs()).containsExactly("stream");
    assertThat(read.streamInputs()).isEmpty();
    assertThat(write.streamInputs()).containsExactly("stream");
    assertThat(buffer.streamInputs()).containsExactly("in");
    assertThat(buffer.streamOutputs()).isEmpty();
    assertThat(buffer.name()).isEqualTo("Stream Buffer");
    NodeTypeInfo stream = types.stream().filter(t -> t.id().equals("stream")).findFirst().orElseThrow();
    assertThat(stream.streamOutputs()).containsExactly("stream");
    assertThat(stream.streamInputs()).isEmpty();
    NodeTypeInfo http = types.stream().filter(t -> t.id().equals("http-request")).findFirst().orElseThrow();
    assertThat(http.streamOutputs()).containsExactly("stream");
    // the engine adds 'ended' to every type with streams
    for (NodeTypeInfo t : List.of(read, write, buffer, stream))
      assertThat(t.outputs()).as(t.id()).contains("ended");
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
