// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static com.modcron.nodes.standard.MqttJsonValueRoomTest.host;
import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import com.modcron.nodes.standard.MqttJsonValueRoomTest.Memory;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A large body MQTT In passes on as text has the text's working memory reserved before it is made,
 * when it is not all ASCII: Java holds a text with one character beyond Latin-1 at two bytes a
 * character, more than the read's reservation has room for. With no room nothing is built: a QoS 0
 * message is dropped in words, a QoS 1/2 one waits at the broker or, if it can never fit, is
 * acknowledged and dropped. All ASCII, or under {@link MqttIn#TEXT_RESERVE_FROM}: nothing is asked for,
 * so no server is too busy for it.
 */
class MqttTextRoomTest {

  /** The read's reservation: {@code held} bytes, growing or refusing as told. */
  static final class Read implements MemoryLease {
    long held;
    final List<Long> grown = new ArrayList<>();
    boolean refuse;

    Read(long held) {
      this.held = held;
    }

    @Override
    public long bytes() {
      return held;
    }

    @Override
    public void grow(long more) {
      if (refuse) throw new Overloaded("The server has no room for " + more + " more bytes now.");
      grown.add(more);
      held += more;
    }

    @Override
    public com.modcron.node.Attachment attachment(String name, String type, byte[] b) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close() {}
  }

  static final String PLAIN = "x".repeat(MqttIn.TEXT_RESERVE_FROM);

  static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static MqttShared.Incoming incoming(byte[] body, int qos, MemoryLease work) {
    return new MqttShared.Incoming("plant/a", body, qos, false, false, work);
  }

  static String text(TestHost<MqttIn.Config> h) {
    assertThat(h.emitted).hasSize(1);
    return ((Message) h.emitted.get(0)[1]).payload().get("payload").asString();
  }

  /** Not isEqualTo: its failure would print the texts, some MB each. */
  static void same(TestHost<MqttIn.Config> h, String text) {
    assertThat(text(h).equals(text)).as("the text as it was sent").isTrue();
  }

  @Test
  void aTextWithACharacterBeyondLatin1GrowsTheReadsReservationToTheTextsPeak() {
    for (String text : new String[] {"\u6f22" + PLAIN, PLAIN + "\u6f22", PLAIN + "\ud83d\ude00"}) {
      for (String as : new String[] {"text", "auto", "json"}) {
        byte[] b = utf8(text);
        var read = new Read(2L * b.length);
        var memory = new Memory();
        var h = host(as, 0, memory);
        assertThat(new MqttIn().receive(h, as, incoming(b, 0, read))).as(as).isEqualTo(MqttShared.Delivery.TAKEN);
        same(h, text);
        // the payload, the pieces and the text, at two bytes a character each
        assertThat(read.held).as(as).isGreaterThanOrEqualTo(b.length + 4L * text.length());
        assertThat(read.held).as(as + ": not more than that").isLessThan(b.length + 4L * text.length() + 1_000);
        assertThat(read.grown).as(as + ": in one ask").hasSize(1);
        assertThat(memory.asked).as(as + ": no second lease").isEmpty();
      }
    }
  }

  /** At one byte a character the text and its pieces are twice its characters. */
  @Test
  void aLatin1TextIsCountedAtOneByteACharacter() {
    String text = "\u00e9" + PLAIN;
    byte[] b = utf8(text);
    var read = new Read(2L * b.length);
    var h = host("text", 0, new Memory());
    assertThat(new MqttIn().receive(h, "text", incoming(b, 0, read))).isEqualTo(MqttShared.Delivery.TAKEN);
    same(h, text);
    assertThat(read.held).isBetween(b.length + 2L * text.length(), b.length + 2L * text.length() + 1_000);
  }

  @Test
  void anAsciiTextAndASmallOneAskForNothing() {
    for (String text : new String[] {PLAIN, "\u6f22" + "x".repeat(1_000), "\u6f22" + "x".repeat(100_000)}) {
      byte[] b = utf8(text);
      var read = new Read(2L * b.length);
      var memory = new Memory();
      var h = host("text", 0, memory);
      assertThat(new MqttIn().receive(h, "text", incoming(b, 0, read))).isEqualTo(MqttShared.Delivery.TAKEN);
      same(h, text);
      assertThat(read.grown).isEmpty();
      assertThat(memory.asked).isEmpty();
    }
  }

  /** A read with no reservation of its own (QoS 1 and 2): a lease, held until the flow has it. */
  @Test
  void withNoReservationOfItsReadTheTextsLeaseIsHeldUntilTheMessageIsHandedOn() {
    String text = PLAIN + "\u6f22";
    var memory = new Memory();
    var before = new ArrayList<Integer>();
    var h =
        new TestHost<>(new MqttIn.Config(null, "plant/a", 1, "text", null)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return memory;
          }

          @Override
          public void emit(String output, Message message) {
            before.add(memory.givenBack.size());
            super.emit(output, message);
          }
        };
    assertThat(new MqttIn().receive(h, "text", incoming(utf8(text), 1, null))).isEqualTo(MqttShared.Delivery.TAKEN);
    same(h, text);
    assertThat(memory.asked).containsExactly(new LargeText.Measure(text.length(), true).building());
    assertThat(before).as("none given back when it was handed on").containsExactly(0);
    assertThat(memory.givenBack).isEqualTo(memory.asked);
  }

  @Test
  void withNoRoomAQos0TextIsDroppedInWords() {
    String text = PLAIN + "\u6f22";
    byte[] b = utf8(text);
    var read = new Read(2L * b.length);
    read.refuse = true;
    var h = host("text", 0, new Memory());
    assertThat(new MqttIn().receive(h, "text", incoming(b, 0, read))).isEqualTo(MqttShared.Delivery.DROPPED);
    assertThat(h.emitted).isEmpty();
    assertThat(String.join("\n", h.logLines))
        .contains("on plant/a was dropped: its text (4,194,305 characters) needs ")
        .contains("of working memory the server has no room for now.")
        .contains("A QoS 0 message is not sent again.")
        .contains("With 'Payload as' set to 'binary' it is passed on as an attachment, which needs less.")
        .doesNotContain("JSON");
    assertThat(h.alarms).anyMatch(a -> a.contains("on plant/a was dropped: its text"));
  }

  /** The limit itself: one byte under it, a server with no room at all takes the text. */
  @Test
  void aTextUnderTheLimitIsTakenThoughThereIsNoRoomAndOneAtItIsNot() {
    String under = "\u6f22" + "x".repeat(MqttIn.TEXT_RESERVE_FROM - 4);
    for (int qos : new int[] {0, 1}) {
      for (String text : new String[] {under, under + "x"}) {
        byte[] b = utf8(text);
        var read = new Read(2L * b.length);
        read.refuse = true;
        var memory = new Memory();
        memory.refuse = true;
        var h = host("text", qos, memory);
        var d = new MqttIn().receive(h, "text", incoming(b, qos, qos == 0 ? read : null));
        if (b.length < MqttIn.TEXT_RESERVE_FROM) {
          assertThat(d).as("QoS " + qos).isEqualTo(MqttShared.Delivery.TAKEN);
          same(h, text);
        } else {
          assertThat(d)
              .as("QoS " + qos)
              .isEqualTo(qos == 0 ? MqttShared.Delivery.DROPPED : MqttShared.Delivery.REFUSED);
          assertThat(h.emitted).isEmpty();
        }
      }
    }
  }

  @Test
  void withNoRoomNowAQos1TextWaitsAtTheBroker() {
    var memory = new Memory();
    memory.refuse = true;
    var h = host("text", 1, memory);
    assertThat(new MqttIn().receive(h, "text", incoming(utf8(PLAIN + "\u6f22"), 1, null)))
        .isEqualTo(MqttShared.Delivery.REFUSED);
    assertThat(h.emitted).isEmpty();
    assertThat(String.join("\n", h.logLines))
        .contains("on plant/a was not taken: its text")
        .contains("The message waits at the broker and is offered again.")
        .doesNotContain("dropped");
  }

  @Test
  void aQos1TextThatCanNeverFitIsDroppedWithTheNeverAlarm() {
    var h =
        new TestHost<>(new MqttIn.Config(null, "plant/a", 1, "text", null)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return new MqttNeverAcknowledgedTest.NeverPast(200_000);
          }
        };
    assertThat(new MqttIn().receive(h, "text", incoming(utf8(PLAIN + "\u6f22"), 1, null)))
        .isEqualTo(MqttShared.Delivery.DROPPED);
    assertThat(String.join("\n", h.logLines))
        .contains("on plant/a can never be taken and was dropped: its text")
        .contains("It was acknowledged, so the broker does not send it again.");
    assertThat(h.alarm).startsWith("See the node log for what to change: 1 message on plant/a can never be taken and was dropped");
  }

  /**
   * A body made into a text first and refused for its value after (a zero byte in its first four
   * sends it the text's way): the text's memory is given back, or each offer of it would hold more.
   */
  @Test
  void aTextWhoseValueIsThenRefusedGivesItsMemoryBack() {
    var memory = new Memory();
    var h =
        new TestHost<>(new MqttIn.Config(null, "plant/a", 1, "json", null)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            memory.refuse = !memory.asked.isEmpty(); // room for the text, none for the value
            return memory;
          }
        };
    assertThat(new MqttIn().receive(h, "json", incoming(utf8("[\u0000" + PLAIN + "\u6f22"), 1, null)))
        .isEqualTo(MqttShared.Delivery.REFUSED);
    assertThat(h.emitted).isEmpty();
    assertThat(memory.asked).as("the text's, then the value's").hasSize(2);
    assertThat(memory.givenBack).containsExactly(memory.asked.get(0));
  }

  /**
   * The alarm of a text that can never fit, as the help says: at QoS 0 the next message taken ends
   * it, at QoS 1 it stays.
   */
  @Test
  void theAlarmOfATextThatCanNeverFitEndsWithTheNextMessageAtQos0Only() {
    for (int qos : new int[] {0, 1}) {
      var h =
          new TestHost<>(new MqttIn.Config(null, "plant/a", qos, "text", null)) {
            @Override
            public com.modcron.node.NodeMemory memory() {
              return new MqttNeverAcknowledgedTest.NeverPast(200_000);
            }
          };
      var node = new MqttIn();
      assertThat(node.receive(h, "text", incoming(utf8(PLAIN + "\u6f22"), qos, null)))
          .isEqualTo(MqttShared.Delivery.DROPPED);
      assertThat(h.alarm).as("QoS " + qos).isNotNull();
      assertThat(h.logLines.stream().filter(l -> l.startsWith("error: ")).count())
          .as("QoS " + qos + ": an error line")
          .isEqualTo(qos);
      assertThat(node.receive(h, "text", incoming(utf8("small"), qos, null)))
          .isEqualTo(MqttShared.Delivery.TAKEN);
      if (qos == 0) {
        assertThat(h.alarm).as("ended by the next message").isNull();
      } else {
        assertThat(h.alarm).as("still there").startsWith("See the node log for what to change: 1 message on plant/a can never be taken");
      }
    }
  }

  /** Not JSON after its value was counted: what the reservation grew by is there for the text. */
  @Test
  void whatAFailedParseGrewTheReservationByIsUsedForTheText() {
    String text = "{\"a\":\"" + PLAIN + "\u6f22\",\"b\":";
    byte[] b = utf8(text);
    var read = new Read(2L * b.length);
    var h = host("json", 0, new Memory());
    assertThat(new MqttIn().receive(h, "json", incoming(b, 0, read))).isEqualTo(MqttShared.Delivery.TAKEN);
    same(h, text);
    assertThat(read.grown).as("the value's ask alone").hasSize(1);
  }
}
