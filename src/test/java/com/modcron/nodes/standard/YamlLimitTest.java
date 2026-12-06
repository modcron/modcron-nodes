// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * The YAML node's limit tests: each is a small, plain document just past one limit, and each is
 * refused in words. The document just inside the limit is read, so the limit is where it says.
 */
class YamlLimitTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static String refusal(String yaml, Object... kv) {
    try (var h = YamlTest.node(kv)) {
      h.send(JSON.valueToTree(yaml), Set.of(), null);
      return h.nextError().error().what();
    }
  }

  static void accepted(String yaml, Object... kv) {
    try (var h = YamlTest.node(kv)) {
      h.send(JSON.valueToTree(yaml), Set.of(), null);
      assertThat(h.next("out").payload()).isNotNull();
    }
  }

  /** [[[ ... ]]] with this many lists. */
  static String flowLists(int depth) {
    return "[".repeat(depth) + "]".repeat(depth);
  }

  /** a:\n b:\n  c: ... one more map each line, this many levels, ending in 1. */
  static String blockMaps(int depth) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < depth - 1; i++) sb.append(" ".repeat(i)).append("k:\n");
    sb.append(" ".repeat(depth - 1)).append("k: 1\n");
    return sb.toString();
  }

  /** One list of `n` aliases of a list, after the list is named once: n+1 mentions of the anchor. */
  static String aliases(int n) {
    StringBuilder sb = new StringBuilder("base: &b [1, 2]\nuse:\n");
    for (int i = 0; i < n; i++) sb.append("  - *b\n");
    return sb.toString();
  }

  @Test
  void limitTestOneLevelPastTheDepthLimitIsRefusedAndTheLimitItselfIsRead() {
    int max = Documents.MAX_DEPTH;
    accepted(flowLists(max));
    String what = refusal(flowLists(max + 1));
    assertThat(what)
        .startsWith("The YAML in the text at payload is nested deeper than " + max + " levels (the depth limit)")
        .contains("at line 1, column " + (max + 1));
    accepted(blockMaps(max));
    assertThat(refusal(blockMaps(max + 1))).contains("nested deeper than " + max + " levels (the depth limit)");
  }

  @Test
  void limitTestFiftyOneAliasesAreRefusedAndFiftyAreRead() {
    accepted(aliases(Documents.MAX_ALIASES));
    String what = refusal(aliases(Documents.MAX_ALIASES + 1));
    assertThat(what)
        .startsWith("The YAML in the text at payload uses more than 50 aliases of lists or maps (the alias limit)")
        .contains("at line ");
  }

  @Test
  void limitTestAliasesOfTextAreNotCounted() {
    StringBuilder sb = new StringBuilder("name: &n Ada\nuse:\n");
    for (int i = 0; i < 200; i++) sb.append("  - *n\n");
    accepted(sb.toString());
  }

  /** Lines of a comment and one key: exactly this many characters in all. */
  static String ofSize(long chars) {
    String head = "a: 1\n";
    String line = "# " + "x".repeat(98) + "\n";
    StringBuilder sb = new StringBuilder(head);
    while (sb.length() + line.length() <= chars) sb.append(line);
    sb.append("#".repeat((int) (chars - sb.length())));
    return sb.toString();
  }

  @Test
  void limitTestOneByteOverTheSizeLimitIsRefusedAndTheLimitItselfIsRead() {
    String atLimit = ofSize(Documents.MAX_BYTES);
    assertThat(atLimit.length()).isEqualTo(Documents.MAX_BYTES);
    accepted(atLimit);
    assertThat(refusal(atLimit + " "))
        .isEqualTo(
            "The YAML in the text at payload is 16,777,217 bytes, over the size limit of 16 MiB"
                + " (16,777,216 bytes).");
  }

  @Test
  void limitTestOneByteOverTheSizeLimitInAnAttachmentIsRefused() {
    byte[] over = new byte[(int) Documents.MAX_BYTES + 1];
    java.util.Arrays.fill(over, (byte) ' ');
    byte[] doc = "a: 1".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(doc, 0, over, 0, doc.length);
    try (var h = YamlTest.node("direction", "parse")) {
      Message m = h.message("{}").withAttachment("big.yaml", "application/yaml", over);
      h.send(m);
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The YAML in the attachment big.yaml is 16,777,217 bytes, over the size limit of 16 MiB"
                  + " (16,777,216 bytes).");
    }
  }

  /** Each of six lists holds eight of the one before: 8 to the 7th is over a million nodes, with 48 aliases. */
  static String expanding() {
    StringBuilder sb = new StringBuilder("l0: &l0 [1, 2, 3, 4, 5, 6, 7, 8]\n");
    for (int i = 1; i <= 6; i++)
      sb.append("l")
          .append(i)
          .append(": &l")
          .append(i)
          .append(" [")
          .append(String.join(", ", java.util.Collections.nCopies(8, "*l" + (i - 1))))
          .append("]\n");
    return sb.toString();
  }

  @Test
  void limitTestMoreThanAMillionNodesAfterAliasesAreExpandedIsRefused() {
    String doc = expanding();
    assertThat(doc.length()).isLessThan(500);
    assertThat(refusal(doc))
        .startsWith(
            "The YAML in the text at payload has more than 1,000,000 nodes once its aliases are"
                + " expanded (the node limit)")
        .contains("at line ");
  }

  @Test
  void limitTestAnAliasThatContainsItselfIsRefused() {
    assertThat(refusal("a: &x [*x]\n"))
        .isEqualTo("The YAML in the text at payload has an alias of 'x' inside the list or map it names at line 1, column 8.");
  }

  @Test
  void limitTestAValueNestedPastTheDepthLimitIsNotWritten() {
    // called directly: no message can hold a value this deep
    var f = tools.jackson.databind.node.JsonNodeFactory.instance;
    tools.jackson.databind.JsonNode v = f.numberNode(1);
    for (int i = 0; i < Documents.MAX_DEPTH + 1; i++) v = f.arrayNode().add(v);
    var host = new TestHost<>(new Yaml.Config("build", null, null, null, null, null, null));
    var in = new TestMessage(v, Set.of(), 5, java.util.List.of(), null);
    var e = org.junit.jupiter.api.Assertions.assertThrows(com.modcron.node.NodeError.class, () -> new Yaml().onMessage(in, host));
    assertThat(e.getMessage())
        .isEqualTo(
            "The value to write as YAML is nested deeper than "
                + Documents.MAX_DEPTH
                + " levels (the depth limit).");
  }

  @Test
  void limitTestOneCharacterPastTheUnbrokenValueLimitIsRefusedAndTheLimitItselfIsRead() {
    int max = Documents.MAX_UNBROKEN;
    long t = System.nanoTime();
    accepted("a: " + "x".repeat(max) + "\nb: 1\n");
    assertThat((System.nanoTime() - t) / 1_000_000).as("ms").isLessThan(5_000);
    assertThat(refusal("a: " + "x".repeat(max + 1)))
        .isEqualTo(
            "The YAML in the text at payload has a single unbroken value (no space or line end) of"
                + " more than 1 MiB, which YAML reads very slowly (the unbroken value limit).");
    assertThat(refusal("a: \"" + "x".repeat(max + 1) + "\"")).contains("unbroken value limit");
  }
}
