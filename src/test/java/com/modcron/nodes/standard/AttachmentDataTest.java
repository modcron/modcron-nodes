// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.ProcessNode;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;

/**
 * Transform and Attachments turn text and base64 into an attachment and back with the same result,
 * which is written out here, and ask for the same working memory.
 */
class AttachmentDataTest {
  /** What a node gave, and what it asked for. */
  record Ran(Message message, long asked) {}

  static <C extends Record> Ran run(ProcessNode<C> node, Class<C> type, Object config, Message in)
      throws Exception {
    C c = FactsTest.JSON.convertValue(config, type);
    var memory = new AttachmentFromLeaseTest.Giving();
    Message out =
        AttachmentFromLeaseTest.only(node.onMessage(in, AttachmentFromLeaseTest.host(c, memory)));
    assertThat(memory.leases).hasSize(1);
    return new Ran(out, memory.leases.getFirst().held);
  }

  static Ran transform(String operation, Message in) throws Exception {
    return run(
        new Transform(),
        Transform.Config.class,
        Map.of(
            "operation", operation,
            "sourcePath", "payload.v",
            "targetPath", "payload.v",
            "attachmentName", "a",
            "contentType", "x/y"),
        in);
  }

  static Ran attachments(String operation, String as, Message in) throws Exception {
    return run(
        new Attachments(),
        Attachments.Config.class,
        Map.of(
            "operation", operation,
            "valueAt", "payload.v",
            "into", "payload.v",
            "name", "a",
            "as", as,
            "contentType", "x/y"),
        in);
  }

  /** The value as JSON, and the attachment's bytes in hex. */
  @ParameterizedTest(name = "{0} {1} is {2}")
  @CsvSource(
      delimiter = '|',
      value = {
        "text|\"\"|''",
        "text|\"plain\\n\"|706c61696e0a",
        "text|\"h\u00e9\"|68c3a9",
        "text|\"\u20ac\"|e282ac",
        "text|\"\\uD83D\\uDE00\"|f09f9880",
        "text|\"\\uFEFFx\"|efbbbf78",
        "base64|\"\"|''",
        "base64|\"/w==\"|ff",
        "base64|\"/wA=\"|ff00",
        "base64|\"/wCA\"|ff0080",
      })
  void bothNodesGiveTheSameAttachmentAndTheSameValueBack(String as, String value, String hex)
      throws Exception {
    JsonNode v = TestMessage.JSON.readTree(value);
    byte[] data = HexFormat.of().parseHex(hex);
    Message in = TestMessage.of("{\"v\": " + value + "}");
    Ran t = transform(as + "-to-attachment", in);
    Ran a = attachments("to-attachment", as, in);
    for (Ran r : List.of(t, a)) {
      assertThat(r.message().attachments().get("a").copyBytes()).isEqualTo(data);
      assertThat(r.message().attachments().get("a").contentType()).isEqualTo("x/y");
    }
    assertThat(a.asked()).isEqualTo(t.asked());

    Message back = TestMessage.of("{}").withAttachment("a", "x/y", data);
    t = transform("attachment-to-" + as, back);
    a = attachments("to-payload", as, back);
    for (Ran r : List.of(t, a)) assertThat(r.message().payload().get("v")).isEqualTo(v);
    assertThat(a.asked()).isEqualTo(t.asked());
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"' /w C\n A\t'", "/wCA"})
  void bothNodesLeaveWhitespaceOutOfBase64(String base64) throws Exception {
    Message in = TestMessage.of("{\"v\": " + TestMessage.JSON.writeValueAsString(base64) + "}");
    for (Ran r :
        List.of(transform("base64-to-attachment", in), attachments("to-attachment", "base64", in)))
      assertThat(r.message().attachments().get("a").copyBytes()).containsExactly(-1, 0, -128);
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"%%%%", "\u20ac", "/w=A", "a"})
  void bothNodesRefuseWhatIsNotBase64(String base64) {
    Message in = TestMessage.of("{\"v\": \"" + base64 + "\"}");
    assertThatThrownBy(() -> transform("base64-to-attachment", in))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("Cannot base64-to-attachment: ");
    assertThatThrownBy(() -> attachments("to-attachment", "base64", in))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("The text at payload.v is not base64: ");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"ff", "c3", "eda080"})
  void bothNodesRefuseAnAttachmentThatIsNotUtf8AsText(String hex) {
    Message in = TestMessage.of("{}").withAttachment("a", "x/y", HexFormat.of().parseHex(hex));
    assertThatThrownBy(() -> transform("attachment-to-text", in))
        .isInstanceOf(NodeError.class)
        .hasMessage(
            "The attachment 'a' is not UTF-8 text; to keep binary data use an attachment operation");
    assertThatThrownBy(() -> attachments("to-payload", "text", in))
        .isInstanceOf(NodeError.class)
        .hasMessage(
            "The attachment 'a' is not UTF-8 text: choose As base64 to put any data into the"
                + " payload.");
  }
}
