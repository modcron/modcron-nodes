// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Fact;
import com.modcron.node.Facts;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerNode;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** What each node type says about a node of a given config (the draft check's hints use it). */
class FactsTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** The facts a node type declares for a config written as JSON. */
  @SuppressWarnings({"unchecked", "rawtypes"})
  static Facts facts(Class<?> type, String config) throws Exception {
    Class<?> cfg = null;
    for (Class<?> c : type.getDeclaredClasses()) if (c.getSimpleName().equals("Config")) cfg = c;
    Record rec = (Record) JSON.readValue(config, cfg);
    Object node = type.getDeclaredConstructor().newInstance();
    if (node instanceof ProcessNode p) return p.facts(rec);
    return ((TriggerNode) node).facts(rec);
  }

  static List<Class<?>> nodeTypes() throws Exception {
    List<Class<?>> out = new ArrayList<>();
    var urls = FactsTest.class.getClassLoader().getResources("META-INF/modcron/node-types");
    while (urls.hasMoreElements()) {
      try (var in = urls.nextElement().openStream();
          var r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
        for (String line; (line = r.readLine()) != null; ) {
          if (line.isBlank()) continue;
          Class<?> c = Class.forName(line.strip());
          // the plugin's own types, not the test classes' stand-ins
          if (c.getProtectionDomain().getCodeSource().getLocation().getPath().endsWith("/target/classes/")
              && c.getName().startsWith("com.modcron.nodes.standard.")
              && (ProcessNode.class.isAssignableFrom(c) || TriggerNode.class.isAssignableFrom(c))
              && !out.contains(c)) out.add(c);
        }
      }
    }
    return out;
  }

  @Test
  void everyNodeTypeDeclaresFacts() throws Exception {
    List<Class<?>> types = nodeTypes();
    assertThat(types).as("the node types of the plugin").hasSizeGreaterThan(40);
    assertThat(types).contains(Delay.class, FileOps.class, HttpStreamIn.class, HtmlExtract.class);
    List<String> silent = new ArrayList<>();
    for (Class<?> t : types) {
      Facts f = facts(t, "{}");
      if (f == null) silent.add(t.getSimpleName());
    }
    assertThat(silent).as("node types that declare no facts (they would count as scripts)").isEmpty();
  }

  @Test
  void streamCollectNeedsOrderAndItsEndTagWhenThatIsTheOnlyWayItCloses() throws Exception {
    Facts f = facts(StreamNodeType.class, "{\"streams\": \"collect\"}");
    assertThat(f.list()).containsExactlyInAnyOrder(Fact.needsTag("end-of-stream"), Fact.needsOrder());
    f = facts(StreamNodeType.class, "{\"streams\": \"collect\", \"endTag\": \"done\"}");
    assertThat(f.list()).containsExactlyInAnyOrder(Fact.needsTag("done"), Fact.needsOrder());
  }

  @Test
  void aBlankEndTagMeansTheDefaultOneAsItDoesWhenTheNodeRuns() throws Exception {
    Facts f = facts(StreamNodeType.class, "{\"streams\": \"collect\", \"endTag\": \" \"}");
    assertThat(f.list()).containsExactlyInAnyOrder(Fact.needsTag("end-of-stream"), Fact.needsOrder());
  }

  @Test
  void streamCollectThatCanCloseOtherwiseDoesNotNeedTheTag() throws Exception {
    for (String other :
        List.of(
            "\"closeOnTag\": false",
            "\"closeOnIdle\": true",
            "\"closeOnCount\": true")) {
      Facts f = facts(StreamNodeType.class, "{\"streams\": \"collect\", " + other + "}");
      assertThat(f.list()).as(other).containsExactly(Fact.needsOrder());
    }
  }

  @Test
  void streamOnePerMessageMakesAStreamPerMessage() throws Exception {
    assertThat(facts(StreamNodeType.class, "{}").list()).containsExactly(Fact.streamPerMessage());
    assertThat(facts(StreamNodeType.class, "{\"streams\": \"one-per-message\"}").list())
        .containsExactly(Fact.streamPerMessage());
  }

  @Test
  void streamBufferAddsTheEndTagUnlessMarkEndIsNo() throws Exception {
    assertThat(facts(StreamBuffer.class, "{}").list()).containsExactly(Fact.addsTag("end-of-stream"));
    for (String m : List.of("last-piece", "empty-message"))
      assertThat(facts(StreamBuffer.class, "{\"markEnd\": \"" + m + "\"}").list())
          .containsExactly(Fact.addsTag("end-of-stream"));
    assertThat(facts(StreamBuffer.class, "{\"markEnd\": \"no\"}")).isEqualTo(Facts.none());
  }

  @Test
  void fileWriteKeepsOnlyTheLastStreamForOneFixedFileInReplaceMode() throws Exception {
    assertThat(facts(FileWrite.class, "{\"file\": \"files:out/a.csv\"}").list())
        .containsExactly(Fact.keepsLastStreamOnly());
    assertThat(facts(FileWrite.class, "{\"file\": \"files:out/a.csv\", \"write\": \"replace\"}").list())
        .containsExactly(Fact.keepsLastStreamOnly());
    // a path from the message may be a file of its own each time: nothing is said
    assertThat(facts(FileWrite.class, "{\"file\": \"files:out/{{payload.name}}.csv\"}"))
        .isEqualTo(Facts.none());
    assertThat(facts(FileWrite.class, "{\"file\": \"files:out/a.csv\", \"write\": \"create-new\"}"))
        .isEqualTo(Facts.none());
  }

  @Test
  void fileWriteAppendNeedsOrderWhateverThePath() throws Exception {
    for (String path : List.of("files:log.txt", "files:{{payload.day}}.log"))
      assertThat(facts(FileWrite.class, "{\"write\": \"append\", \"file\": \"" + path + "\"}").list())
          .containsExactly(Fact.needsOrder());
  }

  @Test
  void batchJoinAndDelayHoldMessagesBackAndFilterMayDrop() throws Exception {
    assertThat(facts(Batch.class, "{}").list())
        .containsExactlyInAnyOrder(Fact.needsOrder(), Fact.holdsBack());
    assertThat(facts(Join.class, "{}").list()).containsExactly(Fact.holdsBack());
    assertThat(facts(Delay.class, "{}").list()).containsExactly(Fact.holdsBack());
    assertThat(facts(Filter.class, "{}").list()).containsExactly(Fact.mayDrop());
  }

  @Test
  void watchdogAddsItsTagWhateverItsSettings() throws Exception {
    for (String config : List.of("{}", "{\"repeat\": true, \"start\": \"after-first-message\"}"))
      assertThat(facts(Watchdog.class, config).list()).as(config).containsExactly(Fact.addsTag("watchdog"));
  }

  @Test
  void codeNodesAreScripts() throws Exception {
    assertThat(facts(JsFunction.class, "{}")).isEqualTo(Facts.script());
    assertThat(facts(ExecuteScript.class, "{}")).isEqualTo(Facts.script());
  }

  @Test
  void nodesThatCallOutSaySo() throws Exception {
    for (Class<?> t :
        List.of(
            HttpRequestNode.class, MqttOut.class, MqttIn.class, TcpOut.class, TcpRequest.class,
            UdpOut.class, WebSocketOut.class, Dns.class, Ping.class))
      assertThat(facts(t, "{}").list()).as(t.getSimpleName()).containsExactly(Fact.callsOut());
    assertThat(facts(WebSocketIn.class, "{\"mode\": \"connect\"}").list())
        .containsExactly(Fact.callsOut());
    assertThat(facts(WebSocketIn.class, "{\"mode\": \"listen\"}")).isEqualTo(Facts.none());
    assertThat(facts(WebSocketIn.class, "{}")).isEqualTo(Facts.none());
  }

  @Test
  void plainNodesSayNone() throws Exception {
    for (Class<?> t :
        List.of(
            Transform.class, Hash.class, Split.class, Csv.class,
            Xml.class, Yaml.class, FileRead.class, FileOps.class, Zip.class,
            Compress.class, Encrypt.class, Sign.class, HttpIn.class, HttpResponse.class,
            HttpStreamIn.class, TcpResponse.class,
            HtmlExtract.class, DateTime.class, Regex.class, Template.class))
      assertThat(facts(t, "{}")).as(t.getSimpleName()).isEqualTo(Facts.none());
  }

  @Test
  void changeAddsTheTagsItIsSetToAdd() throws Exception {
    assertThat(facts(Change.class, "{}")).isEqualTo(Facts.none());
    assertThat(facts(Change.class, "{\"addTags\": [\"end-of-stream\", \" \", \"a\"]}").list())
        .containsExactlyInAnyOrder(Fact.addsTag("end-of-stream"), Fact.addsTag("a"));
    // a tag made from the message may differ each time: nothing is said of it
    assertThat(facts(Change.class, "{\"addTags\": [\"{{payload.kind}}\"]}")).isEqualTo(Facts.none());
  }

  @Test
  void routerMayDropOnlyWithOtherwiseOutputOff() throws Exception {
    assertThat(facts(Router.class, "{}")).isEqualTo(Facts.none());
    assertThat(facts(Router.class, "{\"otherwise\": true}")).isEqualTo(Facts.none());
    assertThat(facts(Router.class, "{\"otherwise\": false}").list()).containsExactly(Fact.mayDrop());
  }

  @Test
  void socketAndFileAndSunTriggersAddTheTagsTheyAlwaysCarry() throws Exception {
    assertThat(facts(TcpIn.class, "{}").list()).containsExactly(Fact.addsTag("tcp-in"));
    assertThat(facts(UdpIn.class, "{}").list()).containsExactly(Fact.addsTag("udp-in"));
    assertThat(facts(FileWatch.class, "{}").list())
        .containsExactlyInAnyOrder(Fact.addsTag("new"), Fact.addsTag("changed"));
    assertThat(facts(FileWatch.class, "{\"reportChanged\": false, \"reportDeleted\": true}").list())
        .containsExactlyInAnyOrder(Fact.addsTag("new"), Fact.addsTag("deleted"));
    assertThat(facts(Schedule.class, "{}")).isEqualTo(Facts.none());
    assertThat(facts(Schedule.class, "{\"mode\": \"cron\"}")).isEqualTo(Facts.none());
    assertThat(facts(Schedule.class, "{\"mode\": \"sun\"}").list())
        .containsExactlyInAnyOrder(Fact.addsTag("sunrise"), Fact.addsTag("sunset"));
    assertThat(facts(Schedule.class, "{\"mode\": \"sun\", \"events\": [\" Civil-Dawn \", \"nonsense\"]}").list())
        .hasSize(1);
  }
}
