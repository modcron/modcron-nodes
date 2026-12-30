// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Attachment;
import com.modcron.node.Configs;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The Attachments node: each operation, what it refuses, and what the message's history shows. */
class AttachmentsTest {
  @TempDir Path area;

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static NodeHarness harness(Object... kv) {
    return NodeHarness.of(Attachments.class).config(config(kv)).start();
  }

  /** A message with these attachments, each holding its own name as text. */
  static Message with(NodeHarness h, String payload, String... names) {
    Message m = h.message(payload);
    for (String n : names) m = m.withAttachment(n, "text/plain", bytes(n));
    return m;
  }

  static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static String text(Message m, String name) {
    return new String(m.attachments().get(name).copyBytes(), StandardCharsets.UTF_8);
  }

  static Message run(String payload, String[] names, Object... kv) {
    try (var h = harness(kv)) {
      h.send(with(h, payload, names));
      return h.next("out");
    }
  }

  static String error(String payload, String[] names, Object... kv) {
    try (var h = harness(kv)) {
      h.send(with(h, payload, names));
      Message m = h.nextError();
      assertThat(m.attachments()).as("the message is unchanged").containsOnlyKeys(names);
      return m.error().what();
    }
  }

  static String[] names(String... n) {
    return n;
  }

  // rename

  /**
   * Guards the reason the node was made: a mail downloaded as the attachment 'response' had to be
   * written to a file and read back to get its subject as its name and its real content type.
   */
  @Test
  void aDownloadedMailNamedResponseIsRenamedToItsFileNameWithTheMailContentType() {
    try (var h =
        harness(
            "operation", "rename",
            "from", "response",
            "to", "{{payload.fileName}}",
            "contentType", "message/rfc822")) {
      byte[] mail = bytes("Subject: Offer 12\r\n\r\nHello");
      h.send(
          h.message("{\"fileName\": \"Offer 12.eml\", \"kind\": \"bot\"}")
              .withAttachment("response", "application/octet-stream", mail));
      Message m = h.next("out");
      assertThat(m.attachments()).containsOnlyKeys("Offer 12.eml");
      Attachment a = m.attachments().get("Offer 12.eml");
      assertThat(a.name()).isEqualTo("Offer 12.eml");
      assertThat(a.contentType()).isEqualTo("message/rfc822");
      assertThat(a.copyBytes()).isEqualTo(mail);
      assertThat(m.payload().toString())
          .isEqualTo("{\"fileName\":\"Offer 12.eml\",\"kind\":\"bot\"}");
    }
  }

  @Test
  void renameKeepsTheContentTypeAndTheOtherAttachments() {
    Message m = run("{}", names("a", "b"), "operation", "rename", "from", "a", "to", "c");
    assertThat(m.attachments()).containsOnlyKeys("b", "c");
    assertThat(text(m, "c")).isEqualTo("a");
    assertThat(m.attachments().get("c").contentType()).isEqualTo("text/plain");
  }

  @Test
  void renameToANameThatExistsIsAnErrorUnlessReplaceIsChosen() {
    assertThat(error("{}", names("a", "b"), "operation", "rename", "from", "a", "to", "b"))
        .isEqualTo(
            "The message already has an attachment named 'b': set If the name exists to replace, or"
                + " choose another name.");
    Message m =
        run(
            "{}", names("a", "b"),
            "operation", "rename", "from", "a", "to", "b", "ifNameExists", "replace");
    assertThat(m.attachments()).containsOnlyKeys("b");
    assertThat(text(m, "b")).isEqualTo("a");
  }

  @ParameterizedTest
  @CsvSource({"a", "''"})
  void renameToTheSameNameOrNoneChangesOnlyTheContentType(String to) {
    Message m =
        run(
            "{}", names("a", "b"),
            "operation", "rename", "from", "a", "to", to, "contentType", "application/pdf");
    assertThat(m.attachments()).containsOnlyKeys("a", "b");
    assertThat(m.attachments().get("a").contentType()).isEqualTo("application/pdf");
    assertThat(text(m, "a")).isEqualTo("a");
  }

  @Test
  void renameWithNoFromTakesTheOnlyAttachmentAndAsksForANameWhenThereAreSeveral() {
    assertThat(run("{}", names("a"), "operation", "rename", "to", "z").attachments())
        .containsOnlyKeys("z");
    assertThat(error("{}", names("a", "b"), "operation", "rename", "to", "z"))
        .isEqualTo("The message has 2 attachments (a, b): name one in From.");
    assertThat(error("{}", names(), "operation", "rename", "to", "z"))
        .isEqualTo("The message has no attachment to rename.");
  }

  @Test
  void renameOfAMissingAttachmentOrToAnEmptyNameIsAnErrorInWords() {
    assertThat(error("{}", names("a"), "operation", "rename", "from", "x", "to", "z"))
        .isEqualTo("The message has no attachment named 'x' (it has: a).");
    assertThat(error("{}", names("a"), "operation", "rename", "from", "a", "to", "{{payload.no}}"))
        .isEqualTo("The new name '' (from {{payload.no}}) cannot be used: it is empty.");
  }

  // remove

  @ParameterizedTest(name = "{0} {1} leaves {2}")
  @CsvSource(
      delimiter = '|',
      value = {
        "names|a.wav|b.wav,c.txt,report [1].pdf,x*y",
        "names|*.wav|c.txt,report [1].pdf,x*y",
        "names|*.WAV|a.wav,b.wav,c.txt,report [1].pdf,x*y",
        "names|report [1].pdf|a.wav,b.wav,c.txt,x*y",
        "names|*p*t*|a.wav,b.wav,c.txt,x*y",
        "names|a.wav*a.wav|a.wav,b.wav,c.txt,report [1].pdf,x*y",
        "names|{{payload.star}}|a.wav,b.wav,c.txt,report [1].pdf",
        "names|nothing|a.wav,b.wav,c.txt,report [1].pdf,x*y",
        "all-except|*.wav|a.wav,b.wav",
        "all|a.wav|",
      })
  void removeTakesOffWhatItsNamesMatch(String which, String name, String left) {
    Message m =
        run(
            "{\"star\": \"x*y\"}",
            names("a.wav", "b.wav", "c.txt", "report [1].pdf", "x*y"),
            "operation", "remove", "which", which, "names", List.of(name));
    assertThat(m.attachments().keySet())
        .containsExactlyInAnyOrder(left == null ? new String[0] : left.split(","));
  }

  /** A wildcard from the message is not one: a stranger's file name must not remove the others. */
  @Test
  void aStarThatComesFromTheMessageMatchesOnlyItself() {
    Message m =
        run(
            "{\"star\": \"*\"}", names("a", "*"),
            "operation", "remove", "names", List.of("{{payload.star}}"));
    assertThat(m.attachments()).containsOnlyKeys("a");
  }

  /** The pattern would match more than its author meant: every report instead of one's. */
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"{{payload.no}}*", "report-{{payload.no}}*", "*{{payload.no}}", "{{payload.no}}", "report-{{payload.no}}"})
  void aTemplateInNamesThatGivesNothingRemovesNothing(String name) {
    for (String which : List.of("names", "all-except"))
      assertThat(
              error(
                  "{}", names("report-1", "report-2"),
                  "operation", "remove", "which", which, "names", List.of(name)))
          .isEqualTo(
            "The name '"
                + name
                + "' in Names has a part that is empty for this message: nothing was done.");
  }

  @Test
  void aStarInAQuotedPathBelongsToThePathAndOneBesideItIsAWildcard() {
    Message m =
        run(
            "{\"a*b\": \"x\"}", names("x1", "x2", "y"),
            "operation", "remove", "names", List.of("{{payload[\"a*b\"]}}*"));
    assertThat(m.attachments()).containsOnlyKeys("y");
  }

  /** abcd has a, bc and cd, but the bc and the cd share their c. */
  @Test
  void whatStandsBetweenTwoWildcardsDoesNotOverlapTheEnd() {
    Message m =
        run(
            "{}", names("abcd", "abccd", "abcxcd"),
            "operation", "remove", "names", List.of("a*bc*cd"));
    assertThat(m.attachments()).containsOnlyKeys("abcd");
  }

  /** After the escaped braces the rest is ordinary text, so the * in it is a wildcard. */
  @Test
  void escapedBracesInNamesAreTextAndAStarAfterThemIsAWildcard() {
    Message m =
        run(
            "{}", names("{{x}}.wav", "{{yz}}.wav", "x.wav"),
            "operation", "remove", "names", List.of("\\{{*}}.wav"));
    assertThat(m.attachments()).containsOnlyKeys("x.wav");
  }

  @Test
  void aTemplateInTripleBracesInNamesEndsAtItsThirdBrace() {
    Message m =
        run(
            "{\"id\": \"7\"}", names("7-a", "7-b", "8-a"),
            "operation", "remove", "names", List.of("{{{payload.id}}}-*"));
    assertThat(m.attachments()).containsOnlyKeys("8-a");
  }

  @Test
  void aMissingNameIsAnErrorWhenAskedFor() {
    assertThat(
            error(
                "{}", names("a", "b"),
                "operation", "remove", "names", List.of("a", "*.wav"), "ifMissing", "error"))
        .isEqualTo("The message has no attachment named '*.wav' (it has: a, b).");
  }

  // to-attachment

  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      value = {
        "text|\"h\u00e9llo\"|h\u00e9llo|text/plain; charset=utf-8",
        "json|{\"a\":[1,\"\u20ac\"]}|{\"a\":[1,\"\u20ac\"]}|application/json",
        "json|\"x\"|\"x\"|application/json",
        "base64|\"JVBE Rg==\"|%PDF|application/pdf",
      })
  void aValueBecomesAnAttachmentAndStaysInThePayload(
      String as, String value, String content, String type) {
    Message m =
        run(
            "{\"id\": 7, \"v\": " + value + "}", names("keep"),
            "operation", "to-attachment",
            "valueAt", "payload.v",
            "as", as,
            "name", "{{payload.id}}.pdf");
    assertThat(m.attachments()).containsOnlyKeys("keep", "7.pdf");
    assertThat(text(m, "7.pdf")).isEqualTo(content);
    assertThat(m.attachments().get("7.pdf").contentType()).isEqualTo(type);
    assertThat(m.payload().has("v")).isTrue();
  }

  @ParameterizedTest(name = "{0} of {1}")
  @CsvSource(
      delimiter = '|',
      value = {
        "text|{\"v\": 5}|is not text (it is number): choose As json",
        "base64|{\"v\": \"%%\"}|The text at payload.v is not base64",
        "json|{}|There is no value at payload.v.",
      })
  void aValueThatCannotBecomeTheAttachmentIsAnErrorInWords(String as, String payload, String words) {
    assertThat(
            error(
                payload, names("keep"),
                "operation", "to-attachment", "valueAt", "payload.v", "as", as, "name", "n"))
        .contains(words);
  }

  @Test
  void toAttachmentWithANameThatExistsIsAnErrorUnlessReplaceIsChosen() {
    String[] there = names("a", "b");
    assertThat(
            error(
                "\"new\"", there,
                "operation", "to-attachment", "name", "a"))
        .isEqualTo(
            "The message already has an attachment named 'a': set If the name exists to replace, or"
                + " choose another name.");
    Message m =
        run(
            "\"new\"", there,
            "operation", "to-attachment", "name", "a", "ifNameExists", "replace");
    assertThat(m.attachments()).containsOnlyKeys("a", "b");
    assertThat(text(m, "a")).isEqualTo("new");
  }

  // new names

  /** What the message says, run through both operations that give an attachment a name. */
  static List<Message> named(String name) {
    List<Message> out = new ArrayList<>();
    for (String operation : List.of("rename", "to-attachment"))
      try (var h =
          harness(
              "operation", operation, "from", "a", "to", "{{payload.n}}", "name", "{{payload.n}}",
              "valueAt", "payload.v")) {
        var payload = StreamFlows.JSON.createObjectNode().put("n", name).put("v", "x");
        h.send(with(h, payload.toString(), "a"));
        h.awaitHandled(1);
        Message m = h.poll("error", Duration.ZERO);
        out.add(m != null ? m : h.next("out"));
      }
    return out;
  }

  /** The name becomes a file's name, a header or a log line elsewhere: a line break would break those. */
  @ParameterizedTest(name = "{0}")
  @ValueSource(ints = {'\n', '\r', 0, '\t', 0x1B, 0x7F, 0x85})
  void aNewNameWithALineBreakOrAnotherControlCharacterIsRefusedInWords(int character) {
    String c = Character.toString(character);
    for (String name : List.of("a" + c + "b.txt", "b.txt" + c, c + "b.txt"))
      for (Message m : named(name)) {
        assertThat(m.error()).isNotNull();
        assertThat(m.error().what())
            .startsWith("The new name '")
            .endsWith("cannot be used: it has a control character, such as a line break.");
        if (character <= 0x7F) assertThat(m.error().what()).as("shown escaped").doesNotContain(c);
        assertThat(m.attachments()).containsOnlyKeys("a");
      }
  }

  /** The code of a line break says nothing to most people. Other control characters keep theirs. */
  @ParameterizedTest(name = "{1}")
  @CsvSource(
      delimiter = '|',
      value = {"line\\nbreak|line⏎break", "line\\r\\nbreak|line⏎break", "line\\rbreak|line⏎break", "a\\tb|a\\u0009b"})
  void aLineBreakInARefusedNameIsShownAsOneSign(String json, String shown) {
    for (Map<String, Object> c :
        List.of(
            config("operation", "rename", "from", "a", "to", "{{payload.n}}"),
            config("operation", "to-attachment", "valueAt", "payload.n", "name", "{{payload.n}}")))
      assertThat(errorOf("{\"n\": \"" + json + "\"}", c, "a"))
          .isEqualTo(
              "The new name '"
                  + shown
                  + "' (from {{payload.n}}) cannot be used: it has a control character, such as a line break.");
  }

  /** An attachment may come with a line break in its name: every error of the node shows it so. */
  @Test
  void aLineBreakInTheNameOfAnAttachmentTheMessageHasIsShownAsOneSign() {
    assertThat(errorOf("{}", config("operation", "rename", "from", "x", "to", "y"), "a\nb"))
        .isEqualTo("The message has no attachment named 'x' (it has: a⏎b).");
    assertThat(errorOf("{}", config("operation", "to-payload", "as", "json"), "a\nb"))
        .startsWith("The attachment 'a⏎b' is not valid JSON: ");
    assertThat(errorOf("{\"n\": \"x\\ny\"}", config("operation", "rename", "from", "{{payload.n}}", "to", "z"), "a"))
        .isEqualTo("The message has no attachment named 'x⏎y' (it has: a).");

    byte[] large = new byte[(int) Sizes.MIB + 1];
    large[0] = (byte) 0xFF; // not UTF-8
    Message in = TestMessage.of("{}").withAttachment("a\nb", "text/plain", large);
    assertThat(refused(in, new AttachmentFromLeaseTest.Giving(), "operation", "to-payload", "sizeLimitMib", 1))
        .startsWith("The attachment 'a⏎b' is ")
        .contains("over this node's size limit");
    assertThat(refused(in, new AttachmentFromLeaseTest.Giving(), "operation", "to-payload"))
        .startsWith("The attachment 'a⏎b' is not UTF-8 text: ");
    assertThat(refused(in, new AttachmentFromLeaseTest.Counting(true), "operation", "rename", "to", "c"))
        .startsWith("Attachments cannot rename 'a⏎b' (");
  }

  static String refused(Message in, NodeMemory memory, Object... kv) {
    Attachments.Config c = Configs.build(Attachments.Config.class, config(kv));
    return org.assertj.core.api.Assertions.catchThrowableOfType(
            NodeError.class,
            () -> new Attachments().onMessage(in, AttachmentFromLeaseTest.host(c, memory)))
        .getMessage();
  }

  /** The byte count says what is wrong; 250 characters of the name before it would bury it. */
  @Test
  void aNewNameThatIsTooLongIsShownByItsStart() {
    String smile = "\uD83D\uDE00"; // one character in two chars: the cut must not halve it
    for (String c : List.of("x", smile))
      assertThat(
              errorOf(
                  "{\"n\": \"" + c.repeat(300) + "\"}",
                  config("operation", "rename", "from", "a", "to", "{{payload.n}}"),
                  "a"))
          .isEqualTo(
              "The new name '"
                  + c.repeat(40)
                  + "…' (from {{payload.n}}) cannot be used: it is "
                  + (c.equals("x") ? "300" : "1,200")
                  + " bytes in UTF-8, more than 255.");
  }

  /** Cut, the control character the error is about would not be seen. */
  @Test
  void aLongNameWithALineBreakIsShownWithTheLineBreak() {
    assertThat(
            errorOf(
                "{\"n\": \"" + "x".repeat(60) + "\\ny\"}",
                config("operation", "rename", "from", "a", "to", "{{payload.n}}"),
                "a"))
        .startsWith("The new name '" + "x".repeat(60) + "⏎y' (from ");
  }

  /** Text read from a file often ends with a line break: the error must show it there too. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      value = {"report\\n|report⏎", "\\r\\nreport|⏎report", "report\\t|report\\u0009"})
  void aLineBreakAtAnEndOfARefusedNameIsShown(String json, String shown) {
    assertThat(renamedTo(json))
        .isEqualTo(
            "The new name '"
                + shown
                + "' (from {{payload.n}}) cannot be used: it has a control character, such as a line break.");
  }

  /** Shown to its end when it is long too; past 200 characters the sign for more stands there. */
  @Test
  void aLineBreakAtTheEndOfALongNameIsShown() {
    assertThat(renamedTo("x".repeat(60) + "\\n"))
        .startsWith("The new name '" + "x".repeat(60) + "⏎' (from ");
    assertThat(renamedTo("x".repeat(300) + "\\n"))
        .startsWith("The new name '" + "x".repeat(200) + "…' (from ")
        .endsWith("cannot be used: it has a control character, such as a line break.");
  }

  @Test
  void aNewNameOfOnlyALineBreakIsCalledEmpty() {
    assertThat(renamedTo("\\n"))
        .isEqualTo("The new name '' (from {{payload.n}}) cannot be used: it is empty.");
  }

  static String renamedTo(String json) {
    return errorOf(
        "{\"n\": \"" + json + "\"}",
        config("operation", "rename", "from", "a", "to", "{{payload.n}}"),
        "a");
  }

  /** Two long names can start the same: cut to its start, the error would not say which is meant. */
  @Test
  void aLongNameThatIsTakenIsShownInFull() {
    String name = "report-".repeat(12) + "7";
    assertThat(errorOf("{}", config("operation", "rename", "from", "a", "to", name), "a", name))
        .startsWith("The message already has an attachment named '" + name + "': ");
  }

  /** In the form the choice stands below the name and the content type of the attachment it is about. */
  @Test
  void ifTheNameExistsComesAfterTheNameAndTheContentTypeInTheForm() {
    assertThat(
            java.util.Arrays.stream(Attachments.Config.class.getRecordComponents())
                .map(java.lang.reflect.RecordComponent::getName))
        .containsSubsequence("to", "name", "contentType", "ifNameExists");
  }

  static String errorOf(String payload, Map<String, Object> config, String... names) {
    try (var h = NodeHarness.of(Attachments.class).config(config).start()) {
      h.send(with(h, payload, names));
      return h.nextError().error().what();
    }
  }

  @Test
  void aNewNameThatIsEmptyIsRefusedInWords() {
    for (String name : List.of("", "  "))
      for (Message m : named(name))
        assertThat(m.error().what())
            .isEqualTo("The new name '' (from {{payload.n}}) cannot be used: it is empty.");
  }

  /** Counted in UTF-8, where a character takes up to four bytes. */
  @Test
  void aNewNameOf255BytesIsKeptAndOneOf256IsRefusedInWords() {
    for (String name : List.of("x".repeat(255), "x" + "\u00e9".repeat(127), "\u20ac".repeat(85)))
      for (Message m : named(name)) assertThat(m.attachments()).containsKey(name);
    for (String name : List.of("x".repeat(256), "\u00e9".repeat(128), "x" + "\u20ac".repeat(85)))
      for (Message m : named(name))
        assertThat(m.error().what())
            .endsWith("cannot be used: it is 256 bytes in UTF-8, more than 255.");
  }

  /** The spaces around a name were counted, so a name that fits was refused. */
  @Test
  void theSpacesAroundANewNameAreNotCountedInItsLength() {
    for (String name : List.of("x".repeat(255) + " ", "  " + "\u20ac".repeat(85)))
      for (Message m : named(name)) assertThat(m.attachments()).containsKey(name.strip());
    for (Message m : named(" " + "x".repeat(256) + " "))
      assertThat(m.error().what())
          .endsWith("cannot be used: it is 256 bytes in UTF-8, more than 255.");
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(
      strings = {"in/a.txt", "/etc/x", "..", "../../x", "C:\\x", "\\\\host\\x", "a:b*?.txt", "\uD83D\uDE00"})
  void slashesDotsAndOtherCharactersInANewNameAreKeptAsTheyAre(String name) {
    for (Message m : named(name)) {
      assertThat(m.error()).isNull();
      assertThat(m.attachments()).containsKey(name);
      assertThat(m.attachments().get(name).name()).isEqualTo(name);
    }
  }

  /** An attachment that came with such a name can still get another content type, or a good name. */
  @Test
  void anAttachmentThatAlreadyHasABadNameKeepsItWhenOnlyTheContentTypeChanges() {
    Message m =
        run("{}", names("a\nb"), "operation", "rename", "contentType", "application/pdf");
    assertThat(m.attachments().get("a\nb").contentType()).isEqualTo("application/pdf");
    assertThat(run("{}", names("a\nb"), "operation", "rename", "to", "c").attachments())
        .containsOnlyKeys("c");
  }

  // to-payload

  static Message toPayload(byte[] data, Object... kv) {
    try (var h = harness(kv)) {
      h.send(h.message("{\"id\": 7}").withAttachment("d", "application/octet-stream", data));
      h.awaitHandled(1);
      Message m = h.poll("error", Duration.ZERO);
      return m != null ? m : h.next("out");
    }
  }

  @Test
  void anAttachmentBecomesTextJsonOrBase64AndStaysOnTheMessage() {
    Message m = toPayload(bytes("h\u00e9\u20ac"), "operation", "to-payload", "as", "text");
    assertThat(m.payload().toString()).isEqualTo("{\"id\":7,\"content\":\"h\u00e9\u20ac\"}");
    assertThat(m.attachments()).containsOnlyKeys("d");
    m = toPayload(new byte[] {-1, 0, -128}, "operation", "to-payload", "as", "base64", "into", "payload.b");
    assertThat(m.payload().get("b").asString()).isEqualTo("/wCA");
    m = toPayload(bytes("\uFEFF{\"a\": [1, 2]}"), "operation", "to-payload", "as", "json", "into", "payload");
    assertThat(m.payload().toString()).isEqualTo("{\"a\":[1,2]}");
  }

  @Test
  void anAttachmentThatIsNotWhatItIsReadAsIsAnErrorInWords() {
    byte[] binary = {-1, 0, -128};
    assertThat(toPayload(binary, "operation", "to-payload", "as", "text").error().what())
        .isEqualTo(
            "The attachment 'd' is not UTF-8 text: choose As base64 to put any data into the payload.");
    for (byte[] bad :
        List.of(bytes("{\"a\": "), bytes(""), bytes("[1] 2"), "{\"a\":1}".getBytes(StandardCharsets.UTF_16LE)))
      assertThat(toPayload(bad, "operation", "to-payload", "as", "json").error().what())
          .startsWith("The attachment 'd' is not valid JSON: ");
    assertThat(
            toPayload(bytes("[".repeat(201) + "]".repeat(201)), "operation", "to-payload", "as", "json")
                .error()
                .what())
        .isEqualTo("The attachment 'd' is not valid JSON: it is " + Json.TOO_DEEP_TEXT);
  }

  @Test
  void anAttachmentAtTheSizeLimitIsReadAndOneByteMoreIsRefusedInWords() {
    byte[] at = new byte[(int) Sizes.MIB];
    java.util.Arrays.fill(at, (byte) 'x');
    Message m = toPayload(at, "operation", "to-payload", "sizeLimitMib", 1);
    assertThat(m.payload().get("content").asString()).hasSize((int) Sizes.MIB);
    assertThat(
            toPayload(new byte[(int) Sizes.MIB + 1], "operation", "to-payload", "sizeLimitMib", 1)
                .error()
                .what())
        .isEqualTo(
            "The attachment 'd' is 1.0 MB, over this node's size limit of 1.0 MB: raise Size limit"
                + " (MB) (at most 256), or leave it as an attachment.");
  }

  // list

  @Test
  void listWritesNameTypeSizeAndChecksum() {
    Message m = run("{\"id\": 7}", names("abc"), "operation", "list");
    assertThat(m.payload().toString())
        .isEqualTo(
            "{\"id\":7,\"attachments\":[{\"name\":\"abc\",\"contentType\":\"text/plain\",\"size\":3,"
                + "\"checksum\":\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\"}]}");
    m = run("{}", names(), "operation", "list", "into", "payload.files");
    assertThat(m.payload().toString()).isEqualTo("{\"files\":[]}");
  }

  // split

  @Test
  void splitSendsOneMessageForEachMatchWithThatAttachmentAlone() {
    try (var h = harness("operation", "split", "names", List.of("*.txt"))) {
      h.send(with(h, "{\"id\": 7}", "a.txt", "b.pdf", "c.txt"));
      Message a = h.next("out");
      Message c = h.next("out");
      h.expectNothing(Duration.ofMillis(200));
      assertThat(a.attachments()).containsOnlyKeys("a.txt");
      assertThat(c.attachments()).containsOnlyKeys("c.txt");
      assertThat(text(c, "c.txt")).isEqualTo("c.txt");
      assertThat(c.payload().toString()).isEqualTo("{\"id\":7}");
      SplitParts.Part p = SplitParts.find(c);
      assertThat(p.index()).isEqualTo(1);
      assertThat(p.count()).isEqualTo(2);
    }
  }

  @Test
  void splitWithNothingToSendSendsNothingOrIsAnError() {
    try (var h = harness("operation", "split")) {
      h.send("{}");
      h.awaitHandled(1);
      h.expectNothing(Duration.ofMillis(200));
      assertThat(h.log()).anyMatch(l -> l.contains("No attachment to split: nothing sent."));
    }
    assertThat(error("{}", names(), "operation", "split", "ifMissing", "error"))
        .isEqualTo("The message has no attachment to split.");
  }

  /** Remove and split hand on the very array the message came with. */
  @Test
  void removeAndSplitCopyNoAttachment() {
    try (var h = harness("operation", "split")) {
      Message in = with(h, "{}", "a", "b");
      byte[] a = in.attachments().get("a").bytesDoNotModify();
      h.send(in);
      assertThat(h.next("out").attachments().get("a").bytesDoNotModify()).isSameAs(a);
    }
    try (var h = harness("operation", "remove", "names", List.of("b"))) {
      Message in = with(h, "{}", "a", "b");
      byte[] a = in.attachments().get("a").bytesDoNotModify();
      h.send(in);
      assertThat(h.next("out").attachments().get("a").bytesDoNotModify()).isSameAs(a);
    }
  }

  // in a flow

  private StreamFlows flow() {
    return new StreamFlows(
        area, b -> b.nodeTypes(Attachments.class, Join.class));
  }

  private static void fire(String payload, String... names) {
    var host = StreamFlows.Start.HOST.get();
    Message m = host.newMessage(StreamFlows.JSON.readTree(payload));
    for (String n : names) m = m.withAttachment(n, "text/plain", bytes(n));
    host.emit("out", m);
  }

  @Test
  void joinPutsTheSplitMessagesBackTogetherWhenItHasCountedThemAll() throws Exception {
    try (var f = flow()) {
      f.node("split", "attachments", Map.of("operation", "split"))
          .node("join", "join", Map.of("mode", "split", "timeoutSeconds", 0))
          .sink("joined")
          .wire("start", "out", "split")
          .wire("split", "out", "join")
          .wire("join", "out", "joined")
          .deploy();
      fire("{\"id\": 7}", "a", "b", "c");
      Message m = StreamFlows.await("joined", Duration.ofSeconds(20));
      assertThat(m.payload().toString()).isEqualTo("[{\"id\":7},{\"id\":7},{\"id\":7}]");
      assertThat(m.sources()).hasSize(3);
      assertThat(m.tags()).noneMatch(t -> t.startsWith(SplitParts.TAG));
      assertThat(StreamFlows.all("joined")).isEmpty();
    }
  }

  /** The start's entry in the history keeps what each attachment was, not its data. */
  @Test
  void historyShowsARenamedAndARemovedAttachmentAsRemovedByTheNodeAndAReplacedOneAsReplaced()
      throws Exception {
    try (var f = flow()) {
      f.node(
              "rename",
              "attachments",
              Map.of("operation", "rename", "from", "a", "to", "b", "ifNameExists", "replace"))
          .node("remove", "attachments", Map.of("operation", "remove", "names", List.of("c")))
          .sink("end")
          .wire("start", "out", "rename")
          .wire("rename", "out", "remove")
          .wire("remove", "out", "end")
          .deploy();
      fire("{}", "a", "b", "c", "d");
      Message m = StreamFlows.await("end", Duration.ofSeconds(20));
      assertThat(m.attachments()).containsOnlyKeys("b", "d");
      assertThat(text(m, "b")).isEqualTo("a");
      Map<String, Attachment> before = m.history().getFirst().attachments();
      assertThat(before.get("a").kept()).isFalse();
      assertThat(before.get("a").removedBy()).isEqualTo("rename");
      assertThat(before.get("a").replaced()).isFalse();
      assertThat(before.get("b").kept()).isFalse();
      assertThat(before.get("b").removedBy()).isEqualTo("rename");
      assertThat(before.get("b").replaced()).isTrue();
      assertThat(before.get("c").kept()).isFalse();
      assertThat(before.get("c").removedBy()).isEqualTo("remove");
      assertThat(before.get("d").kept()).isTrue();
    }
  }

  // working memory

  /** Every operation that copies or builds something asks for it first, waiting for room. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(
      delimiter = '|',
      value = {
        "{\"operation\": \"rename\", \"to\": \"b\"}|rename 'a' (1.0 MB)|1",
        "{\"operation\": \"to-attachment\", \"valueAt\": \"payload.t\", \"name\": \"n\"}"
            + "|make an attachment of the text at payload.t (1,048,576 characters)|1",
        "{\"operation\": \"to-attachment\", \"as\": \"json\", \"name\": \"n\"}"
            + "|make an attachment of the value at payload (1.0 MB as JSON)|1",
        "{\"operation\": \"to-attachment\", \"valueAt\": \"payload.t\", \"as\": \"base64\", \"name\": \"n\"}"
            + "|make an attachment of the text at payload.t (1,048,576 characters)|1.75",
        "{\"operation\": \"to-payload\"}|put 'a' (1.0 MB) into the payload|1",
        "{\"operation\": \"to-payload\", \"as\": \"base64\"}|put 'a' (1.0 MB) into the payload as base64|2.6",
      })
  void whatIsBuiltIsAskedForFirstAndRefusedInWordsWhenThereIsNoRoom(
      String config, String work, double megabytes) throws Exception {
    Attachments.Config c = FactsTest.JSON.readValue(config, Attachments.Config.class);
    String aMegabyte = "x".repeat((int) Sizes.MIB);
    Message in =
        TestMessage.of("{\"t\": \"" + aMegabyte + "\"}")
            .withAttachment("a", "text/plain", bytes(aMegabyte));

    var given = new AttachmentFromLeaseTest.Giving();
    new Attachments().onMessage(in, AttachmentFromLeaseTest.host(c, given));
    assertThat(given.leases)
        .singleElement()
        .satisfies(l -> assertThat(l.held).isGreaterThanOrEqualTo((long) (megabytes * Sizes.MIB)));

    var none = new AttachmentFromLeaseTest.Counting(true);
    assertThatThrownBy(
            () -> new Attachments().onMessage(in, AttachmentFromLeaseTest.host(c, none)))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("Attachments cannot " + work + " now: it needs ")
        .hasMessageContaining("No room now. A smaller attachment asks for less.");
    assertThat(none.asked).containsExactly("waiting");
  }

  /** A server with room, whose leases cannot make an attachment and note that they were closed. */
  static final class Failing implements NodeMemory {
    int given;
    int closed;

    @Override
    public MemoryLease reserve(long bytes) {
      given++;
      return new MemoryLease() {
        @Override
        public long bytes() {
          return bytes;
        }

        @Override
        public void grow(long more) {}

        @Override
        public Attachment attachment(String name, String contentType, byte[] data) {
          throw new IllegalStateException("no attachment");
        }

        @Override
        public void close() {
          closed++;
        }
      };
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) {
      return reserve(bytes);
    }
  }

  /**
   * What was reserved is given back when the work fails after that: the attachment cannot be made, the
   * result cannot be written at its path (there is no tenth item), or the data is not JSON.
   */
  @ParameterizedTest(name = "{0} of {1}")
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '\'',
      value = {
        "{\"operation\": \"rename\", \"to\": \"b\"}|1",
        "{\"operation\": \"to-attachment\", \"valueAt\": \"payload.t\", \"name\": \"n\"}|1",
        "{\"operation\": \"to-attachment\", \"valueAt\": \"payload.t\", \"as\": \"base64\", \"name\": \"n\"}|1",
        "{\"operation\": \"to-attachment\", \"as\": \"json\", \"name\": \"n\"}|1",
        "{\"operation\": \"to-payload\", \"into\": \"payload.l[9]\"}|1",
        "{\"operation\": \"to-payload\", \"as\": \"base64\", \"into\": \"payload.l[9]\"}|1",
        "{\"operation\": \"to-payload\", \"as\": \"json\", \"into\": \"payload.l[9]\"}|1",
        "{\"operation\": \"to-payload\", \"as\": \"json\"}|{",
        "{\"operation\": \"to-payload\", \"as\": \"json\"}|' '",
        "{\"operation\": \"list\", \"into\": \"payload.l[9]\"}|1",
      })
  void memoryIsGivenBackWhenTheWorkFailsAfterItWasReserved(String config, String data)
      throws Exception {
    Attachments.Config c = FactsTest.JSON.readValue(config, Attachments.Config.class);
    Message in =
        TestMessage.of("{\"t\": \"abcd\", \"l\": []}")
            .withAttachment("a", "text/plain", bytes(data));
    Failing memory = new Failing();
    assertThatThrownBy(
            () -> new Attachments().onMessage(in, AttachmentFromLeaseTest.host(c, memory)))
        .isInstanceOf(Exception.class);
    assertThat(memory.given).as("reserved").isEqualTo(1);
    assertThat(memory.closed).as("given back").isEqualTo(1);
  }

  // simulate and the draft check

  @Test
  void simulatingGivesTheResultOfARealRun() {
    var r =
        com.modcron.engine.NodeTester.run(
            Attachments.class,
            "{\"operation\": \"to-attachment\", \"valueAt\": \"payload.t\", \"name\": \"n.txt\"}",
            "{\"t\": \"hi\"}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs()).hasSize(1);
    var a = r.outputs().getFirst().message().attachments();
    assertThat(a).singleElement().satisfies(x -> assertThat(x.name()).isEqualTo("n.txt"));
    assertThat(a.getFirst().size()).isEqualTo(2);
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(
      delimiter = '|',
      value = {
        "{\"operation\": \"rename\", \"from\": \"a\"}|to",
        "{\"operation\": \"rename\", \"to\": \"{{payload.}}\"}|to",
        "{\"operation\": \"rename\", \"to\": \"b\", \"ifNameExists\": \"no\"}|ifNameExists",
        "{\"operation\": \"remove\"}|names",
        "{\"operation\": \"remove\", \"which\": \"all-except\", \"names\": [\" \"]}|names",
        "{\"operation\": \"to-attachment\"}|name",
        "{\"operation\": \"to-attachment\", \"name\": \"a\\nb\"}|name",
        "{\"operation\": \"to-attachment\", \"name\": \"n\", \"ifNameExists\": \"no\"}|ifNameExists",
        "{\"operation\": \"rename\", \"to\": \"a\\tb\"}|to",
        "{\"operation\": \"to-payload\", \"into\": \"tags\"}|into",
        "{\"operation\": \"to-payload\", \"sizeLimitMib\": 257}|sizeLimitMib",
        "{\"operation\": \"to-payload\", \"as\": \"xml\"}|as",
        "{\"operation\": \"fold\"}|operation",
        "{\"operation\": \"remove\", \"which\": \"all\"}|",
        "{\"operation\": \"rename\", \"from\": \"response\", \"to\": \"{{payload.fileName}}\"}|",
        "{\"operation\": \"split\"}|",
        "{\"operation\": \"list\"}|",
      })
  void theDraftCheckNamesTheFieldThatIsWrong(String config, String field) {
    Attachments.Config c = FactsTest.JSON.readValue(config, Attachments.Config.class);
    List<String> fields = new ArrayList<>();
    for (Problem p : new Attachments().validate(c, null)) fields.add(p.field());
    if (field == null) assertThat(fields).isEmpty();
    else assertThat(fields).containsExactly(field);
  }

  @Test
  void aConfigWithNothingSetRenames() throws Exception {
    Attachments.Config c = Configs.build(Attachments.Config.class, Map.of());
    assertThat(c.operation()).isEqualTo("rename");
    assertThat(c.ifNameExists()).isEqualTo("error");
    assertThat(c.ifMissing()).isEqualTo("ignore");
  }
}
