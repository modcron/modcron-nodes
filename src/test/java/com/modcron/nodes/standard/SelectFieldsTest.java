// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.Engine;
import com.modcron.engine.FieldInfo;
import com.modcron.engine.NodeTester;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Configs;
import com.modcron.node.Problem;
import java.nio.charset.Charset;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A choice field is either a closed list (a SELECT: the draft check says when a value is none of
 * the options) or a field whose options are suggestions (TEXT with options: any other value the
 * node can use is fine).
 */
class SelectFieldsTest {
  /** Every field of every node and service type, groups and rows included, with where it is. */
  private record Located(String where, FieldInfo field) {}

  private static List<Located> allFields() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(CatalogueTest.TYPES).build();
    try {
      engine.start();
      List<Located> all = new ArrayList<>();
      engine.monitor().nodeTypes().forEach(t -> collect(t.id(), t.fields(), all));
      engine.monitor().serviceTypes().forEach(t -> collect(t.id(), t.fields(), all));
      return all;
    } finally {
      engine.shutdown(Duration.ZERO);
    }
  }

  private static void collect(String where, List<FieldInfo> fields, List<Located> into) {
    for (FieldInfo f : fields) {
      into.add(new Located(where + "." + f.name(), f));
      if (f.fields() != null) collect(where + "." + f.name(), f.fields(), into);
    }
  }

  @Test
  void everySelectDefaultIsOneOfItsOptions() {
    List<Located> selects =
        allFields().stream()
            .filter(l -> l.field().kind().equals("select") && !l.field().options().isEmpty())
            .toList();
    assertThat(selects).hasSizeGreaterThan(50);
    for (Located l : selects) {
      var d = l.field().defaultValue();
      if (d == null || d.isNull() || (d.isString() && d.asString().isEmpty())) continue;
      assertThat(l.field().options()).as(l.where() + " default").contains(d.asString());
    }
  }

  @Test
  void aFieldWhoseOptionsAreSuggestionsIsTextAndAClosedListIsASelect() {
    var all = allFields();
    for (String suggested : List.of("hash.encoding", "dns.type", "dns.protocol", "http-in.method")) {
      var f = all.stream().filter(l -> l.where().equals(suggested)).findFirst().orElseThrow().field();
      assertThat(f.kind()).as(suggested).isEqualTo("text");
      assertThat(f.options()).as(suggested).isNotEmpty();
    }
    for (String closed :
        List.of(
            "csv.encoding", "file-read.encoding", "file-write.encoding", "tcp-out.encoding",
            "tcp-request.encoding", "udp-out.encoding", "hash.hashAlgorithm",
            "hash.jwtAlgorithm", "http-request.method", "split.mode")) {
      var f = all.stream().filter(l -> l.where().equals(closed)).findFirst().orElseThrow().field();
      assertThat(f.kind()).as(closed).isEqualTo("select");
    }
  }

  @Test
  void aSavedEncodingThatIsNotOfferedStillHashesAsBefore() throws Exception {
    var r = NodeTester.run(Hash.class, "{\"encoding\":\"UTF-32\"}", "\"abc\"");
    assertThat(r.error()).isNull();
    byte[] expected =
        MessageDigest.getInstance("SHA-256").digest("abc".getBytes(Charset.forName("UTF-32")));
    assertThat(r.outputs().getFirst().message().payload().asString())
        .isEqualTo(HexFormat.of().formatHex(expected));
    assertThat(
            new Hash()
                .validate(Configs.build(Hash.Config.class, Map.of("operation", "hash", "encoding", "UTF-32")), null))
        .noneMatch(p -> "encoding".equals(p.field()));
  }

  @Test
  void aSavedMethodInOtherCaseIsNotAProblem() throws Exception {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(HttpIn.class).build();
    try {
      engine.start();
      engine
          .configure()
          .putFlow(
              new Flow(
                  "f",
                  "default",
                  "f",
                  "",
                  List.of(FilePagesFlowTest.node("h", "http-in", Map.of("path", "/x", "method", "post"))),
                  List.of(),
                  List.of()));
      assertThat(engine.configure().check().problems()).noneMatch(p -> "method".equals(p.field()));
    } finally {
      engine.close();
    }
  }

  @Test
  void aRecordTypeOrProtocolInOtherCaseStillPassesTheNodesOwnCheck() {
    List<Problem> ok =
        new Dns()
            .validate(
                Configs.build(
                    Dns.Config.class, Map.of("name", "example.com", "type", "mx", "protocol", "TCP")),
                null);
    assertThat(ok).noneMatch(p -> "type".equals(p.field()) || "protocol".equals(p.field()));
    List<Problem> bad =
        new Dns()
            .validate(
                Configs.build(Dns.Config.class, Map.of("name", "example.com", "type", "MXX")), null);
    assertThat(bad).filteredOn(p -> "type".equals(p.field())).hasSize(1);
  }

  @Test
  void aTypoInAClosedListGetsTheDraftChecksWarningNamingTheOption() throws Exception {
    Engine engine =
        Engine.builder().classPathNodeTypes(false).nodeTypes(Split.class, Csv.class).build();
    try {
      engine.start();
      engine
          .configure()
          .putFlow(
              new Flow(
                  "f",
                  "default",
                  "f",
                  "",
                  List.of(
                      FilePagesFlowTest.node("s", "split", Map.of("mode", "sttring")),
                      FilePagesFlowTest.node("c", "csv", Map.of("encoding", "UTF8"))),
                  List.of(),
                  List.of()));
      var problems = engine.configure().check().problems();
      assertThat(problems)
          .filteredOn(p -> "mode".equals(p.field()))
          .anySatisfy(
              p -> {
                assertThat(p.severity().toString()).isEqualTo("WARNING");
                assertThat(p.message()).contains("array, string, object").contains("Did you mean");
              });
      assertThat(problems)
          .filteredOn(p -> "encoding".equals(p.field()))
          .anySatisfy(p -> assertThat(p.message()).contains("Did you mean 'UTF-8'"));
    } finally {
      engine.close();
    }
  }

  @Test
  void anEncodingNoneOfTheClosedListNodesCanUseIsRefusedInWords() {
    assertThatThrownBy(() -> TextDecoding.charset("latin1"))
        .hasMessageContaining("Unknown encoding 'latin1'")
        .hasMessageContaining("UTF-8, Windows-1252, ISO-8859-1, UTF-16");
    assertThatThrownBy(() -> NetworkNodes.charset("latin1"))
        .hasMessageContaining("Unknown encoding 'latin1'")
        .hasMessageContaining("US-ASCII");
  }
}
