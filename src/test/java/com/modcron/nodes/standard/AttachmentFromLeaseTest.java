// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Attachment;
import com.modcron.node.Configs;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * What a node writes or keeps as an attachment is counted before it is held and becomes the
 * attachment from the lease, never copied by the message: XML and YAML written out ({@link
 * CountedBytes}, {@link Documents#attach}), Stream Buffer's pieces ({@link StreamBuffer#piece}) and
 * TCP Request's answer kept as bytes ({@link TcpRequest#keep}). The bytes written are the UTF-8 of
 * the text, as {@code String.getBytes} makes them.
 */
class AttachmentFromLeaseTest {
  private static final int MB = 1 << 20;

  /** A message that notes which way an attachment was put on it. */
  static final List<String> PUT = new ArrayList<>();

  static Message message() {
    return (Message)
        java.lang.reflect.Proxy.newProxyInstance(
            Message.class.getClassLoader(),
            new Class<?>[] {Message.class},
            (proxy, method, args) -> {
              if (method.getName().equals("withAttachment")) {
                PUT.add(args.length == 1 ? "from-lease" : "copied");
                return proxy;
              }
              return null;
            });
  }

  /** Working memory that notes each reservation, whether it waited, and can refuse them all. */
  static final class Counting implements NodeMemory {
    final boolean refuse;
    final List<String> asked = new ArrayList<>();
    final List<UnpackingCountTest.Recording> leases = new ArrayList<>();
    long held;

    Counting(boolean refuse) {
      this.refuse = refuse;
    }

    private MemoryLease give(long bytes, String how) {
      asked.add(how);
      if (refuse) throw new Overloaded("No room now.");
      UnpackingCountTest.Recording l = new UnpackingCountTest.Recording(Long.MAX_VALUE);
      l.grow(bytes);
      held += bytes;
      leases.add(l);
      return l;
    }

    @Override
    public MemoryLease reserve(long bytes) {
      return give(bytes, "now");
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) {
      return give(bytes, "waiting");
    }
  }

  static byte[] written(UnpackingCountTest.Recording lease, CharSequence... parts) {
    CountedBytes w = new CountedBytes(new WorkBudget(lease));
    for (CharSequence p : parts) w.append(p);
    return w.bytes();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "plain ASCII <a>1</a>",
        "two bytes: é ß ü",
        "three bytes: € 中文 \uFFFD",
        "four bytes: 😀 𝄞",
        "a lone low \uDC00 here",
        "a lone high \uD800 here",
        "a high after a high \uD800\uD83D\uDE00",
        "a high at the end \uD800",
        "\uDE00\uD83D reversed",
      })
  void theBytesAreTheUtf8OfTheText(String text) {
    String s = text.repeat(3);
    assertThat(written(new UnpackingCountTest.Recording(Long.MAX_VALUE), s))
        .isEqualTo(s.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void theBytesAreTheUtf8OfTheTextAcrossAGrowthAndSplitWrites() {
    // each character ends right across the first growth (64 KB), and a surrogate pair is written
    // in two writes
    for (String c : List.of("é", "€", "😀", "\uD800", "\uDC00")) {
      for (int before = 65530; before <= 65536; before++) {
        String s = "x".repeat(before) + c + "y";
        UnpackingCountTest.Recording lease = new UnpackingCountTest.Recording(Long.MAX_VALUE);
        CountedBytes w = new CountedBytes(new WorkBudget(lease));
        for (int i = 0; i < s.length(); i++) w.append(s.charAt(i));
        assertThat(w.bytes()).as(before + " + " + c).isEqualTo(s.getBytes(StandardCharsets.UTF_8));
      }
    }
    String pair = "a😀b";
    UnpackingCountTest.Recording lease = new UnpackingCountTest.Recording(Long.MAX_VALUE);
    CountedBytes w = new CountedBytes(new WorkBudget(lease));
    w.write(pair, 0, 2);
    w.write(pair, 2, 2);
    assertThat(w.bytes()).isEqualTo(pair.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void eachGrowthIsCountedWithTheOldArrayBesideTheNew() {
    UnpackingCountTest.Recording lease = new UnpackingCountTest.Recording(Long.MAX_VALUE);
    byte[] bytes = written(lease, "x".repeat(4 * MB)); // fills the array: no shorter copy
    assertThat(bytes).hasSize(4 * MB);
    assertThat(lease.held)
        .as("2 MB and 4 MB held while the last growth copies")
        .isGreaterThanOrEqualTo(MemoryEstimate.bytes(2 * MB) + MemoryEstimate.bytes(4 * MB));
  }

  @Test
  void theShorterCopyAtTheEndIsCountedBesideTheArray() {
    UnpackingCountTest.Recording lease = new UnpackingCountTest.Recording(Long.MAX_VALUE);
    byte[] bytes = written(lease, "x".repeat(4 * MB - 1));
    assertThat(bytes).hasSize(4 * MB - 1);
    assertThat(lease.held)
        .as("the 4 MB array and its shorter copy held at once")
        .isGreaterThanOrEqualTo(MemoryEstimate.bytes(4 * MB) + MemoryEstimate.bytes(4 * MB - 1));
  }

  @Test
  void aWrittenDocumentStartsFromAFirstStepWaitingForIt() {
    Counting memory = new Counting(false);
    try (MemoryLease lease = Documents.writeLease(memory, "XML")) {
      assertThat(lease.bytes()).isEqualTo(WorkBudget.STEP);
    }
    assertThat(memory.asked).containsExactly("waiting");
  }

  @Test
  void writtenBytesAreCountedAsTheyGrowAndAttachedFromTheLease() {
    PUT.clear();
    UnpackingCountTest.Recording lease = new UnpackingCountTest.Recording(Long.MAX_VALUE);
    byte[] bytes = written(lease, "x".repeat(3 * MB));
    assertThat(bytes).hasSize(3 * MB);
    assertThat(lease.held).as("the bytes are counted").isGreaterThanOrEqualTo(bytes.length);
    Documents.attach(message(), lease, "data.xml", "application/xml", bytes);
    assertThat(PUT).containsExactly("from-lease");
    assertThat(lease.attached).isTrue();
  }

  @Test
  void aPieceIsCountedBeforeItIsCopiedAndAttachedFromTheLease() {
    PUT.clear();
    Counting memory = new Counting(false);
    StreamBuffer.piece(message(), memory, new byte[2 * MB], MB, false, "in", "text/plain");
    assertThat(memory.held).as("the piece is counted").isGreaterThanOrEqualTo(MB);
    assertThat(memory.asked).as("nothing held: it may wait").containsExactly("waiting");
    assertThat(PUT).containsExactly("from-lease");
    assertThat(memory.leases.getFirst().attached).isTrue();
  }

  @Test
  void aPieceWhileOneIsHeldBackIsCountedWithoutWaitingAndAttachedFromTheLease() {
    PUT.clear();
    Counting memory = new Counting(false);
    StreamBuffer.piece(message(), memory, new byte[2 * MB], MB, true, "in", "text/plain");
    assertThat(memory.held).as("the piece is counted").isGreaterThanOrEqualTo(MB);
    assertThat(memory.asked).as("a piece held back: it never waits").containsExactly("now");
    assertThat(PUT).containsExactly("from-lease");
  }

  @Test
  void aPieceWithNoRoomIsRefusedInWordsThatSayWhatAsksForLess() {
    for (boolean holding : new boolean[] {false, true}) {
      PUT.clear();
      Counting memory = new Counting(true);
      assertThatThrownBy(
              () ->
                  StreamBuffer.piece(
                      message(), memory, new byte[2 * MB], MB, holding, "in", "text/plain"))
          .isInstanceOf(Overloaded.class)
          .hasMessageContaining("No room now.")
          .hasMessageContaining("A lower Largest piece (bytes) asks for less.");
      assertThat(PUT).isEmpty();
    }
  }

  /** A lease whose attachment is a plain one, noted: what a node makes from it can be checked. */
  static final class Noting implements MemoryLease {
    final List<String> made = new ArrayList<>();
    long held;

    Noting(long bytes) {
      held = bytes;
    }

    @Override
    public long bytes() {
      return held;
    }

    @Override
    public void grow(long more) {
      held += more;
    }

    @Override
    public Attachment attachment(String name, String contentType, byte[] bytes) {
      made.add(name);
      return new TestMessage.Att(name, contentType, bytes);
    }

    @Override
    public void close() {}
  }

  /** Working memory that gives {@link Noting} leases. */
  static final class Giving implements NodeMemory {
    final List<Noting> leases = new ArrayList<>();

    @Override
    public MemoryLease reserve(long bytes) {
      Noting l = new Noting(bytes);
      leases.add(l);
      return l;
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) {
      return reserve(bytes);
    }
  }

  static <C extends Record> TestHost<C> host(C config, NodeMemory memory) {
    return new TestHost<>(config) {
      @Override
      public NodeMemory memory() {
        return memory;
      }
    };
  }

  static Message only(com.modcron.node.Outputs o) {
    assertThat(o.emissions()).hasSize(1);
    return o.emissions().getFirst().message();
  }

  @Test
  void theXmlNodeWritesItsAttachmentIntoTheLeaseAndAttachesItFromThere() throws Exception {
    Giving memory = new Giving();
    Xml.Config c =
        Configs.build(
            Xml.Config.class,
            Map.of("direction", "build", "outputTo", "attachment", "attachmentName", "o.xml"));
    String big = "é".repeat(2 * MB);
    Message out = only(new Xml().onMessage(TestMessage.of("{\"a\":\"" + big + "\"}"), host(c, memory)));
    assertThat(memory.leases).hasSize(1);
    Noting lease = memory.leases.getFirst();
    assertThat(lease.made).as("made from the lease").containsExactly("o.xml");
    assertThat(lease.held).as("4 MB written, counted").isGreaterThanOrEqualTo(4L * MB);
    assertThat(out.attachments().get("o.xml").copyBytes())
        .isEqualTo(("<a>" + big + "</a>").getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void theYamlNodeWritesItsAttachmentIntoTheLeaseAndAttachesItFromThere() throws Exception {
    Giving memory = new Giving();
    Yaml.Config c =
        Configs.build(
            Yaml.Config.class,
            Map.of("direction", "build", "outputTo", "attachment", "attachmentName", "o.yaml"));
    String big = "é".repeat(2 * MB);
    Message out = only(new Yaml().onMessage(TestMessage.of("{\"a\":\"" + big + "\"}"), host(c, memory)));
    assertThat(memory.leases).hasSize(1);
    Noting lease = memory.leases.getFirst();
    assertThat(lease.made).as("made from the lease").containsExactly("o.yaml");
    assertThat(lease.held).as("4 MB written, counted").isGreaterThanOrEqualTo(4L * MB);
    assertThat(new String(out.attachments().get("o.yaml").copyBytes(), StandardCharsets.UTF_8))
        .isEqualTo("a: " + big + "\n");
  }

  @Test
  void aTcpAnswerIsCountedAndAttachedFromTheLease() throws Exception {
    PUT.clear();
    Counting memory = new Counting(false);
    TcpRequest.keep(message(), memory, "answer", new byte[MB]);
    assertThat(memory.held).as("the answer is counted").isGreaterThanOrEqualTo(MB);
    assertThat(PUT).containsExactly("from-lease");
    assertThat(memory.leases.getFirst().attached).isTrue();
  }

  @Test
  void aTcpAnswerWithNoRoomIsRefusedInWordsThatSayTheRequestWasSent() {
    PUT.clear();
    Counting memory = new Counting(true);
    assertThatThrownBy(() -> TcpRequest.keep(message(), memory, "answer", new byte[MB]))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("The device answered 1.0 MB")
        .hasMessageContaining("No room now.")
        .hasMessageContaining("may have been carried out");
    assertThat(PUT).isEmpty();
  }
}
