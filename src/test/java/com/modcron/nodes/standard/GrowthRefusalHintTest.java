// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/**
 * A node whose working memory cannot grow says so in the engine's words, then says what asks for
 * less. Each of the five nodes that grow a reservation as they build is run in the harness with
 * the server's refusal switched on once a lease holds more than a byte: the first reservation is
 * made, the first growth is refused.
 */
class GrowthRefusalHintTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** What the engine says of a growth no heap could give. */
  static final String ENGINE = "more than this server can ever give one node";

  @TempDir Path area;

  /** The error a node ends with when its working memory cannot grow past its first reservation. */
  static String refused(Class<?> node, Map<String, Object> config, Object payload) {
    return refused(node, config, payload, null);
  }

  static String refused(Class<?> node, Map<String, Object> config, Object payload, Path files) {
    var b = NodeHarness.of(node);
    if (files != null) b = b.fileArea("files", files);
    try (NodeHarness h = b.config(config).start()) {
      h.refuseGrowthAfter(1);
      if (payload instanceof Message m) h.send(m);
      else h.send(JSON.valueToTree(payload), Set.of(), null);
      return h.nextError().error().what();
    }
  }

  @Test
  void xmlSaysWhatAsksForLess() {
    assertThat(refused(Xml.class, FileReadTest.config("direction", "parse"), ReservationGrowsTest.distinctNames()))
        .contains(ENGINE)
        .endsWith("A smaller document, or one of fewer and larger elements, asks for less.");
  }

  @Test
  void yamlSaysWhatAsksForLess() {
    assertThat(refused(Yaml.class, FileReadTest.config("direction", "parse"), ReservationGrowsTest.aliases()))
        .contains(ENGINE)
        .endsWith("A smaller document, or one of fewer and larger elements, asks for less.");
  }

  @Test
  void csvSaysWhatAsksForLess() {
    String row = "1,".repeat(99) + "1\n";
    assertThat(refused(Csv.class, FileReadTest.config(
                    "direction", "parse", "header", false, "inputFrom", "payload-text", "textPath", "payload.csv", "emit", "all-rows"),
                Map.of("csv", row.repeat(1_000))))
        .contains(ENGINE)
        .endsWith("A lower Page text limit (MB) or Limit asks for less.");
  }

  @Test
  void fileReadSaysWhatAsksForLess() throws Exception {
    Files.write(
        area.resolve("big.txt"), ("x".repeat(999) + "\n").repeat(900).getBytes(StandardCharsets.UTF_8));
    assertThat(
            refused(
                FileRead.class,
                FileReadTest.config("file", "files:big.txt", "readAs", "lines", "limit", 1_000),
                Map.of(),
                area))
        .contains(ENGINE)
        .endsWith("A lower Size limit (MB), or reading by lines or in chunks, asks for less.");
  }

  @Test
  void regexSaysWhatAsksForLess() {
    assertThat(
            refused(
                Regex.class,
                RegexTest.config("operation", "extract", "pattern", "\\d", "matches", "all", "most", 100_000),
                "1".repeat(1 << 20)))
        .contains(ENGINE)
        .endsWith("A lower Largest input asks for less.");
  }
}
