// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/**
 * The XML node's limit tests: each is a small, plain document just past one limit, and each is
 * refused in words. The document just inside the limit is read, so the limit is where it says.
 */
class XmlLimitTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** What the node says for a text, and whether it came by the error output. */
  static String refusal(String xml) {
    try (var h = XmlTest.node("direction", "parse")) {
      h.send(JSON.valueToTree(xml), Set.of(), null);
      return h.nextError().error().what();
    }
  }

  static void accepted(String xml) {
    try (var h = XmlTest.node("direction", "parse")) {
      h.send(JSON.valueToTree(xml), Set.of(), null);
      assertThat(h.next("out").payload()).isNotNull();
    }
  }

  static String nested(int depth) {
    return "<a>".repeat(depth) + "</a>".repeat(depth);
  }

  @Test
  void limitTestOneLevelPastTheDepthLimitIsRefusedAndTheLimitItselfIsRead() {
    int max = Documents.MAX_DEPTH;
    accepted(nested(max));
    String what = refusal(nested(max + 1));
    assertThat(what)
        .startsWith(
            "The XML in the text at payload is nested deeper than " + max + " levels (the depth limit)")
        .contains("opens level " + (max + 1))
        .contains("line 1, column ");
  }

  @Test
  void limitTestADoctypeIsRefusedInWords() {
    String what = refusal("<!DOCTYPE a><a/>");
    assertThat(what)
        .startsWith("The XML in the text at payload has a DOCTYPE at line 1")
        .contains("DOCTYPE declarations are refused")
        .contains("remove it");
    // with an internal subset that defines an entity, and one that names a file
    assertThat(refusal("<!DOCTYPE a [<!ENTITY e \"x\">]><a>&e;</a>")).contains("has a DOCTYPE");
    assertThat(refusal("<!DOCTYPE a SYSTEM \"http://127.0.0.1:1/a.dtd\"><a/>")).contains("has a DOCTYPE");
  }

  @Test
  void limitTestADoctypeThatNamesAFileDoesNotReadIt(@TempDir Path dir) throws Exception {
    Path secret = dir.resolve("not-for-the-flow.txt");
    Files.writeString(secret, "CONTENT-OF-THE-FILE");
    String what =
        refusal(
            "<!DOCTYPE a [<!ENTITY e SYSTEM \"" + secret.toUri() + "\">]><a>&e;</a>");
    assertThat(what).contains("has a DOCTYPE").doesNotContain("CONTENT-OF-THE-FILE");
  }

  @Test
  void limitTestOneByteOverTheSizeLimitIsRefusedAndTheLimitItselfIsRead() {
    String head = "<a>";
    String tail = "</a>";
    long limit = Documents.MAX_BYTES;
    String atLimit = head + "x".repeat((int) (limit - head.length() - tail.length())) + tail;
    assertThat(atLimit.length()).isEqualTo(limit);
    accepted(atLimit);
    String what = refusal(atLimit + " ");
    assertThat(what)
        .isEqualTo(
            "The XML in the text at payload is 16,777,217 bytes, over the size limit of 16 MiB"
                + " (16,777,216 bytes).");
  }

  @Test
  void limitTestTheSizeLimitCountsBytesNotCharacters() {
    // 3-byte characters: 5,592,406 of them are 16,777,218 bytes in 5.6 million characters
    String text = "<a>" + "€".repeat(5_592_405 - 1) + "</a>"; // 7 + 3 * 5,592,404 bytes = 16,777,219
    assertThat(Documents.utf8Size(text)).isGreaterThan(Documents.MAX_BYTES);
    assertThat(text.length()).isLessThan((int) Documents.MAX_BYTES);
    assertThat(refusal(text)).contains("over the size limit of 16 MiB");
  }

  @Test
  void limitTestOneByteOverTheSizeLimitInAnAttachmentIsRefused() {
    byte[] over = new byte[(int) Documents.MAX_BYTES + 1];
    java.util.Arrays.fill(over, (byte) ' ');
    byte[] doc = "<a/>".getBytes(StandardCharsets.UTF_8);
    System.arraycopy(doc, 0, over, 0, doc.length);
    try (var h = XmlTest.node("direction", "parse")) {
      Message m = h.message("{}").withAttachment("big.xml", "application/xml", over);
      h.send(m);
      assertThat(h.nextError().error().what())
          .isEqualTo(
              "The XML in the attachment big.xml is 16,777,217 bytes, over the size limit of 16 MiB"
                  + " (16,777,216 bytes).");
    }
  }

  @Test
  void limitTestMoreThanAMillionElementsIsRefused() {
    String doc = "<r>" + "<e/>".repeat(1_000_000) + "</r>"; // 1,000,001 elements
    String what = refusal(doc);
    assertThat(what).startsWith("The XML in the text at payload has more than 1,000,000 elements (the element limit)");
    accepted("<r>" + "<e/>".repeat(999_999) + "</r>");
  }

  /** {"a":{"a":... 1}} with this many objects. */
  static tools.jackson.databind.JsonNode objects(int n) {
    var f = tools.jackson.databind.node.JsonNodeFactory.instance;
    tools.jackson.databind.JsonNode v = f.numberNode(1);
    for (int i = 0; i < n; i++) v = f.objectNode().set("a", v);
    return v;
  }

  /** A value nested deeper than a message can carry is called directly: no message holds it. */
  static String writeRefusal(tools.jackson.databind.JsonNode value) {
    var host = new TestHost<>(new Xml.Config("build", null, null, null, null, null, null, null, null, null, null, null));
    var in = new TestMessage(value, Set.of(), 5, java.util.List.of(), null);
    var e = org.junit.jupiter.api.Assertions.assertThrows(com.modcron.node.NodeError.class, () -> new Xml().onMessage(in, host));
    return e.getMessage();
  }

  @Test
  void limitTestAValueNestedPastTheDepthLimitIsNotWritten() {
    assertThat(writeRefusal(objects(Documents.MAX_DEPTH + 1)))
        .isEqualTo(
            "The value is nested deeper than "
                + Documents.MAX_DEPTH
                + " levels (the depth limit): the element 'a' would open level "
                + (Documents.MAX_DEPTH + 1)
                + ".");
    try (var h = XmlTest.node("direction", "build")) {
      h.send(h.message("{}").withPayload(objects(Documents.MAX_DEPTH)));
      assertThat(h.next("out").payload().asString()).startsWith("<a><a>").contains("1</a></a>");
    }
  }

  /** Core's engine is not reachable from a plugin: the mirror must say what the engine says. */
  @Test
  void limitTestTheDepthLimitIsTheEnginesMessageLimit() throws Exception {
    var f = Class.forName("com.modcron.engine.internal.SharedTrees").getDeclaredField("MAX_DEPTH");
    f.setAccessible(true);
    assertThat(Documents.MAX_DEPTH).isEqualTo(f.getInt(null));
  }

  @Test
  void limitTestAResultDeeperThanTheElementsIsRefusedInTheSameWords() {
    // 150 elements, each one a list of one (Always as list): 300 levels in the result
    String doc = "<a>".repeat(150) + "</a>".repeat(150);
    try (var h = XmlTest.node("direction", "parse", "alwaysAsList", java.util.List.of("a"))) {
      h.send(JSON.valueToTree(doc), Set.of(), null);
      assertThat(h.nextError().error().what())
          .startsWith("The result is nested deeper than 200 levels (the depth limit) at payload");
    }
  }
}
