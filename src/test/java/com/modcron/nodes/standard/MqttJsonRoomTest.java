package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * A QoS 0 body read as JSON is built within the working memory reserved for its read: the parse
 * asks for nothing more, so nothing the previous version took is refused for its parse (the tree
 * a parse builds is not counted, as before), and a body that is not JSON still passes as text.
 */
class MqttJsonRoomTest {

  /** A reservation that counts what it holds and refuses every growth, with or without a wait. */
  static final class Fixed implements com.modcron.node.MemoryLease {
    final long held;
    int asked;

    Fixed(long held) {
      this.held = held;
    }

    @Override
    public long bytes() {
      return held;
    }

    @Override
    public void grow(long more) {
      asked++;
      throw new com.modcron.node.Overloaded("no room for " + more + " more");
    }

    @Override
    public void grow(long more, java.time.Duration wait) {
      asked++;
      throw new com.modcron.node.Overloaded("no room for " + more + " more");
    }

    @Override
    public com.modcron.node.Attachment attachment(String name, String type, byte[] bytes) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close() {}
  }

  @Test
  void aJsonBodyIsParsedWithinItsReadsReservationAndAsksForNothingMore() {
    for (String as : new String[] {"json", "auto"}) {
      var h = new TestHost<>(new MqttIn.Config(null, "plant/a", 0, as, null));
      byte[] b = "{\"t\":1}".getBytes(StandardCharsets.UTF_8);
      var lease = new Fixed(2L * b.length);
      var m = MqttIn.build(h, new MqttShared.Incoming("plant/a", b, 0, false, false, lease), as);
      assertThat(m).as(as).isNotNull();
      assertThat(m.payload().get("payload").get("t").asInt()).as(as + ": parsed").isEqualTo(1);
      assertThat(lease.asked).as(as + ": the parse asked for no more").isZero();
      assertThat(h.logLines).as(as).noneMatch(l -> l.contains("dropped") || l.contains("is not JSON"));
    }
  }

  /** What a QoS 0 message reserves before its body is read: twice its length in every mode (measured). */
  @Test
  void aQos0MessageReservesTwiceItsLengthInEveryMode() {
    for (String as : new String[] {"auto", "text", "json", "binary", "", null}) {
      assertThat(MqttIn.readNeed(as, 10L << 20)).as(String.valueOf(as)).isEqualTo(20L << 20);
    }
  }

  @Test
  void aBodyThatIsNotJsonIsStillPassedAsTextInJsonMode() {
    var h = new TestHost<>(new MqttIn.Config(null, "plant/a", 0, "json", null));
    byte[] b = "plain words".getBytes(StandardCharsets.UTF_8);
    var m = MqttIn.build(h, new MqttShared.Incoming("plant/a", b, 0, false, false, new Fixed(2L * b.length)), "json");
    assertThat(m.payload().get("payload").asText()).isEqualTo("plain words");
    assertThat(h.logLines).anyMatch(l -> l.contains("is not JSON; passed as text"));
  }
}
