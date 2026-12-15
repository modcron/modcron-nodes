// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * The body of an answer read as it arrives, fed as the HTTP client feeds it: pieces as they are
 * asked for, then the end or a failure.
 */
class AnswerBodyTest {
  /** What the HTTP client was asked for, and whether it was told to stop. */
  static final class Asked implements Flow.Subscription {
    final AtomicLong requested = new AtomicLong();
    final AtomicBoolean cancelled = new AtomicBoolean();

    @Override
    public void request(long n) {
      requested.addAndGet(n);
    }

    @Override
    public void cancel() {
      cancelled.set(true);
    }
  }

  final Asked asked = new Asked();

  /** The body as HTTP Request's stream output reads it, subscribed to the stand-in client. */
  HttpResponse.BodySubscriber<InputStream> body() {
    HttpResponse.BodySubscriber<InputStream> s = AnswerBody.HANDLER.apply(null);
    s.onSubscribe(asked);
    return s;
  }

  static List<ByteBuffer> piece(String... texts) {
    return java.util.Arrays.stream(texts)
        .map(t -> ByteBuffer.wrap(t.getBytes(StandardCharsets.UTF_8)))
        .toList();
  }

  static InputStream stream(HttpResponse.BodySubscriber<InputStream> s) {
    return s.getBody().toCompletableFuture().join();
  }

  /** Reads until the stream throws, and gives what was read and what it threw. */
  static String readUntilItThrows(InputStream in, AtomicReference<IOException> thrown) {
    StringBuilder got = new StringBuilder();
    byte[] b = new byte[3];
    try {
      for (int r; (r = in.read(b)) >= 0; ) got.append(new String(b, 0, r, StandardCharsets.UTF_8));
    } catch (IOException e) {
      thrown.set(e);
    }
    return got.toString();
  }

  @Test
  void everyLineReceivedBeforeTheConnectionBrokeIsReadThenTheFailure() throws Exception {
    var s = body();
    InputStream in = stream(s);
    s.onNext(piece("one\n"));
    assertThat(in.read()).isEqualTo('o'); // the reader takes the first piece, and asks for one more
    s.onNext(piece("two\n", "three\n")); // received, not read yet
    s.onError(new IOException("connection reset"));
    AtomicReference<IOException> thrown = new AtomicReference<>();
    assertThat(readUntilItThrows(in, thrown)).isEqualTo("ne\ntwo\nthree\n");
    assertThat(thrown.get()).hasMessageContaining("closed");
    assertThat(thrown.get().getCause()).hasMessageContaining("connection reset");
    // the words the node gives say it was the far end
    assertThat(HttpRequestNode.brokeOff(13, 0, thrown.get()))
        .contains("closed the connection before the answer ended");
  }

  @Test
  void aFailureBeforeAnythingArrivedIsThrownAtOnce() {
    var s = body();
    s.onError(new IOException("connection reset"));
    assertThatThrownBy(() -> stream(s).read())
        .isInstanceOf(IOException.class)
        .hasMessageContaining("closed")
        .hasRootCauseMessage("connection reset");
  }

  @Test
  void theNextPieceIsAskedForOnlyAsTheReaderTakesOne() throws Exception {
    var s = body();
    InputStream in = stream(s);
    assertThat(asked.requested.get()).isEqualTo(1);
    s.onNext(piece("ab"));
    assertThat(asked.requested.get()).isEqualTo(1); // received and held: nothing more asked for
    assertThat(in.read()).isEqualTo('a');
    assertThat(asked.requested.get()).isEqualTo(2);
    s.onNext(piece("cd"));
    assertThat(in.read()).isEqualTo('b');
    assertThat(asked.requested.get()).isEqualTo(2); // the piece being read is not done yet
    assertThat(in.read()).isEqualTo('c');
    assertThat(asked.requested.get()).isEqualTo(3);
  }

  @Test
  void anAnswerThatEndsIsReadWholeThenEnds() throws Exception {
    var s = body();
    InputStream in = stream(s);
    s.onNext(piece("one\n"));
    s.onComplete();
    assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo("one\n");
    assertThat(in.read()).isEqualTo(-1);
  }

  @Test
  void closingLetsTheAnswerGoAndAReadAfterSaysClosed() throws Exception {
    var s = body();
    InputStream in = stream(s);
    s.onNext(piece("one\n"));
    in.close();
    assertThat(asked.cancelled).isTrue();
    assertThatThrownBy(in::read).isInstanceOf(IOException.class).hasMessageContaining("closed");
  }

  @Test
  void closingFromAnotherThreadEndsAReadThatWaits() throws Exception {
    var s = body();
    InputStream in = stream(s);
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    Thread reader =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    in.read();
                  } catch (Throwable t) {
                    thrown.set(t);
                  }
                });
    awaitWaiting(reader);
    in.close();
    reader.join(java.time.Duration.ofSeconds(10));
    assertThat(reader.isAlive()).isFalse();
    assertThat(thrown.get()).isInstanceOf(IOException.class).hasMessageContaining("closed");
    assertThat(asked.cancelled).isTrue();
  }

  @Test
  void anInterruptedReadLetsTheAnswerGoAndKeepsTheInterrupt() throws Exception {
    var s = body();
    InputStream in = stream(s);
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    AtomicBoolean stillInterrupted = new AtomicBoolean();
    Thread reader =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    in.read();
                  } catch (Throwable t) {
                    thrown.set(t);
                    stillInterrupted.set(Thread.currentThread().isInterrupted());
                  }
                });
    awaitWaiting(reader);
    reader.interrupt();
    reader.join(java.time.Duration.ofSeconds(10));
    assertThat(thrown.get()).isInstanceOf(IOException.class);
    assertThat(stillInterrupted).isTrue();
    assertThat(asked.cancelled).isTrue();
    // A later read, from a thread that is not interrupted, finds the answer let go and does not
    // wait for a piece that will never come.
    AtomicReference<Throwable> later = new AtomicReference<>();
    Thread again =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    in.read();
                  } catch (Throwable t) {
                    later.set(t);
                  }
                });
    again.join(java.time.Duration.ofSeconds(10));
    if (again.isAlive()) {
      again.interrupt();
      throw new AssertionError("a read after the interrupted one waits instead of failing");
    }
    assertThat(later.get()).isInstanceOf(IOException.class).hasMessageContaining("closed");
  }

  /** Waits until the thread waits for the next piece (its state says so, nothing is timed). */
  static void awaitWaiting(Thread t) throws InterruptedException {
    long end = System.nanoTime() + 10_000_000_000L;
    while (t.getState() != Thread.State.WAITING) {
      if (System.nanoTime() > end) throw new AssertionError("the reader never waited: " + t.getState());
      Thread.sleep(5);
    }
  }
}
