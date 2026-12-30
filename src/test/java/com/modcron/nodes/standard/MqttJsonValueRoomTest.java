package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A large JSON body MQTT In makes into a value has the value's working memory reserved first,
 * counted from the text as Transform's json-parse counts it ({@link Json#treeEstimate}), and held
 * until the message is handed on. With no room, nothing is built: a QoS 0 message is dropped in
 * words (node log and alarm), a QoS 1/2 one waits at the broker. A small body asks for nothing.
 */
class MqttJsonValueRoomTest {

  /** Working memory that records each ask and each give-back, and refuses when told to. */
  static final class Memory implements NodeMemory {
    final List<Long> asked = new ArrayList<>();
    final List<Long> givenBack = new ArrayList<>();
    final List<java.time.Duration> waits = new ArrayList<>();
    boolean refuse;

    @Override
    public MemoryLease reserve(long bytes) {
      return reserve(bytes, java.time.Duration.ZERO);
    }

    @Override
    public MemoryLease reserve(long bytes, java.time.Duration wait) {
      asked.add(bytes);
      waits.add(wait);
      if (refuse) {
        throw new Overloaded("The server has no room for " + bytes + " bytes now.");
      }
      return new MemoryLease() {
        boolean closed;

        @Override
        public long bytes() {
          return bytes;
        }

        @Override
        public void grow(long more) {
          throw new Overloaded("no growth here");
        }

        @Override
        public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
          if (!closed) {
            closed = true;
            givenBack.add(bytes);
          }
        }
      };
    }
  }

  static TestHost<MqttIn.Config> host(String as, int qos, Memory memory) {
    return new TestHost<>(new MqttIn.Config(null, "plant/a", qos, as, null)) {
      @Override
      public NodeMemory memory() {
        return memory;
      }
    };
  }

  /** Small records, as a meter sends them: {@code [{"i":1,"v":"ab"},…]}, about this many bytes. */
  static String records(int bytes) {
    StringBuilder b = new StringBuilder("[");
    while (b.length() < bytes - 20) b.append("{\"i\":1,\"v\":\"ab\"},");
    return b.append("{\"i\":0,\"v\":\"z\"}]").toString();
  }

  static MqttShared.Incoming incoming(String text, int qos) {
    return new MqttShared.Incoming("plant/a", text.getBytes(StandardCharsets.UTF_8), qos, false, false);
  }

  @Test
  void aLargeJsonBodyHasItsValueCountedFromTheTextBeforeItIsBuiltAndGivenBackOnceHandedOn() {
    for (String as : new String[] {"json", "auto"}) {
      String text = records(200_000);
      var memory = new Memory();
      var h = host(as, 0, memory);
      var d = new MqttIn().receive(h, as, incoming(text, 0));
      assertThat(d).as(as).isEqualTo(MqttShared.Delivery.TAKEN);
      assertThat(h.emitted).as(as).hasSize(1);
      assertThat(memory.asked).as(as + ": the value's estimate, asked once").containsExactly(Json.treeEstimate(text));
      assertThat(memory.asked.get(0)).as(as + ": by the tree, not the text").isGreaterThan(20L * text.length());
      assertThat(memory.givenBack).as(as + ": given back once handed on").containsExactly(Json.treeEstimate(text));
    }
  }

  @Test
  void withNoRoomAQos0MessageIsDroppedInWordsAndNothingIsBuilt() {
    for (String as : new String[] {"json", "auto"}) {
      String text = records(200_000);
      var memory = new Memory();
      memory.refuse = true;
      var h = host(as, 0, memory);
      var d = new MqttIn().receive(h, as, incoming(text, 0));
      assertThat(d).as(as).isEqualTo(MqttShared.Delivery.DROPPED);
      assertThat(h.emitted).as(as).isEmpty();
      assertThat(memory.asked).as(as).hasSize(1);
      String words = String.join("\n", h.logLines);
      assertThat(words)
          .as(as)
          .contains("on plant/a was dropped: its JSON")
          .contains(Sizes.count(text.length()) + " characters")
          .contains("needs " + Sizes.words(Json.treeEstimate(text)) + " of working memory")
          .contains("The server has no room for")
          .contains("A QoS 0 message is not sent again.")
          .contains(
              "With 'Payload as' set to 'text' it needs less memory, and is passed on as text if there is room.");
      assertThat(h.alarms).as(as + ": the alarm says it too").anyMatch(a -> a.contains("on plant/a was dropped: its JSON") && a.contains("of working memory"));
    }
  }

  @Test
  void withNoRoomAQos1MessageWaitsAtTheBroker() {
    String text = records(200_000);
    var memory = new Memory();
    memory.refuse = true;
    var h = host("auto", 1, memory);
    var d = new MqttIn().receive(h, "auto", incoming(text, 1));
    assertThat(d).isEqualTo(MqttShared.Delivery.REFUSED);
    assertThat(h.emitted).isEmpty();
    assertThat(String.join("\n", h.logLines))
        .contains("on plant/a was not taken: its JSON")
        .contains("The message waits at the broker and is offered again.")
        .doesNotContain("dropped");
  }

  @Test
  void theValuesMemoryIsGivenBackWhenTheFlowRefusesTheMessage() {
    String text = records(200_000);
    var memory = new Memory();
    var h = host("auto", 0, memory);
    h.emitRefusal = new Overloaded("the flow is full");
    new MqttIn().receive(h, "auto", incoming(text, 0));
    assertThat(memory.givenBack).containsExactly(Json.treeEstimate(text));
  }

  /** The read's reservation of a QoS 0 message for one node: records its growth, or refuses it. */
  static final class ReadLease implements MemoryLease {
    final List<Long> grown = new ArrayList<>();
    final List<java.time.Duration> waits = new ArrayList<>();
    boolean refuse;

    @Override
    public long bytes() {
      return 0;
    }

    @Override
    public void grow(long more) {
      grow(more, java.time.Duration.ZERO);
    }

    @Override
    public void grow(long more, java.time.Duration wait) {
      waits.add(wait);
      if (refuse) throw new Overloaded("The server has no room for " + more + " more bytes now.");
      grown.add(more);
    }

    @Override
    public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close() {}
  }

  static MqttShared.Incoming incoming(String text, MemoryLease work) {
    return new MqttShared.Incoming("plant/a", text.getBytes(StandardCharsets.UTF_8), 0, false, false, work);
  }

  /**
   * A message for one node grows the reservation made for its read by the value, in one ask: a
   * second lease beside the read's would make the node hold memory already, so a value larger than
   * the server's working memory, given only when nothing else is held, would never be given.
   */
  @Test
  void theReadsReservationGrowsByTheValueAndNoSecondLeaseIsTaken() {
    String text = records(200_000);
    var memory = new Memory();
    var work = new ReadLease();
    var h = host("auto", 0, memory);
    assertThat(new MqttIn().receive(h, "auto", incoming(text, work))).isEqualTo(MqttShared.Delivery.TAKEN);
    // the read's reservation held room for the text, never made beside the value (parsed from the bytes)
    assertThat(work.grown).containsExactly(Json.treeEstimate(text) - text.length());
    assertThat(work.waits).containsExactly(java.time.Duration.ZERO);
    assertThat(memory.asked).as("no second lease").isEmpty();
  }

  @Test
  void whenTheReadsReservationCannotGrowTheMessageIsDroppedInWords() {
    String text = records(200_000);
    var memory = new Memory();
    var work = new ReadLease();
    work.refuse = true;
    var h = host("auto", 0, memory);
    assertThat(new MqttIn().receive(h, "auto", incoming(text, work))).isEqualTo(MqttShared.Delivery.DROPPED);
    assertThat(h.emitted).isEmpty();
    assertThat(String.join("\n", h.logLines)).contains("on plant/a was dropped: its JSON").contains("no room for");
  }

  @Test
  void aBodyUnder64KbAsksForNothing() {
    String text = records(60_000);
    var memory = new Memory();
    memory.refuse = true;
    var h = host("auto", 0, memory);
    assertThat(new MqttIn().receive(h, "auto", incoming(text, 0))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(memory.asked).isEmpty();
  }

  @Test
  void largeTextAndLargeBinaryAskForNothing() {
    String text = "x".repeat(200_000);
    for (String as : new String[] {"text", "auto", "json"}) {
      var memory = new Memory();
      memory.refuse = true;
      var h = host(as, 0, memory);
      assertThat(new MqttIn().receive(h, as, incoming(text, 0))).as(as).isEqualTo(MqttShared.Delivery.TAKEN);
      assertThat(memory.asked).as(as + ": not JSON, nothing to count").isEmpty();
    }
  }

  @Test
  void theAskDoesNotWait() {
    String text = records(200_000);
    var memory = new Memory();
    new MqttIn().receive(host("auto", 0, memory), "auto", incoming(text, 0));
    assertThat(memory.waits).containsExactly(java.time.Duration.ZERO);
  }

  /**
   * One long text: the parser holds it in pieces (two bytes a character) and joins them in a
   * builder (one byte a character for Latin-1) while it reads it, beside the value: counted with
   * the value, in the same ask.
   */
  @Test
  void aLongTextAsksForWhatTheParserHoldsWhileItReadsIt() {
    String text = "{\"d\":\"" + "x".repeat(300_000) + "\"}";
    var memory = new Memory();
    var h = host("auto", 0, memory);
    assertThat(new MqttIn().receive(h, "auto", incoming(text, 0))).isEqualTo(MqttShared.Delivery.TAKEN);
    Json.Estimate e = Json.estimate(text);
    assertThat(e.longestText()).isGreaterThanOrEqualTo(300_000);
    assertThat(memory.asked).containsExactly(e.tree() + 3L * e.longestText());
  }

  /**
   * With the read's reservation (QoS 0, one node), the value and the parser's hold grow it, less
   * the room it held for the text: a large body read as JSON is parsed from its bytes and its text
   * is never made beside the value. A body that is not JSON after all is still passed as text.
   */
  @Test
  void aLongTextGrowsTheReadsReservationLessTheTextItNeverMakes() {
    String text = "{\"d\":\"" + "\u00e9x".repeat(150_000) + "\"}";
    var work = new ReadLease();
    var h = host("json", 0, new Memory());
    assertThat(new MqttIn().receive(h, "json", incoming(text, work))).isEqualTo(MqttShared.Delivery.TAKEN);
    Json.Estimate e = Json.estimate(text);
    long bytes = text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    assertThat(work.grown).containsExactly(e.tree() + 3L * e.longestText() - bytes);
    assertThat(((com.modcron.node.Message) h.emitted.get(0)[1]).payload().get("payload").get("d").asString()).isEqualTo("\u00e9x".repeat(150_000));

    String broken = "{\"d\":\"" + "x".repeat(300_000) + "\" oops";
    var asText = host("json", 0, new Memory());
    assertThat(new MqttIn().receive(asText, "json", incoming(broken, new ReadLease()))).isEqualTo(MqttShared.Delivery.TAKEN);
    assertThat(((com.modcron.node.Message) asText.emitted.get(0)[1]).payload().get("payload").asString()).isEqualTo(broken);
    assertThat(String.join("\n", asText.logLines)).contains("is not JSON; passed as text");
  }
}
