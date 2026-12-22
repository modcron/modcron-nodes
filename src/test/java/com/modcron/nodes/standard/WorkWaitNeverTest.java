// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.node.HttpRequest;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeMemory;
import com.modcron.node.Overloaded;
import java.lang.reflect.Constructor;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A refusal the server says is "never" (more than it can ever give one node) stays "never" when a
 * node adds its own words to it: the doors answer 413 (HTTP In, HTTP Stream In) or close with the
 * never words (WebSocket In), as they do for the server's refusal itself. The words of the server
 * here do not hold the phrase older servers used, so only the flag can tell.
 */
class WorkWaitNeverTest {

  private static final String WORDS =
      "The message needs more working memory than one node may take. It will not be given";

  private static final String HINT = "A lower limit asks for less.";

  /** Whether this server's Node API has the flag; where it has not, a copy cannot carry it. */
  private static final Constructor<Overloaded> WITH_FLAG = withFlag();

  @SuppressWarnings("unchecked")
  private static Constructor<Overloaded> withFlag() {
    try {
      return Overloaded.class.getConstructor(String.class, String.class, String.class, boolean.class);
    } catch (NoSuchMethodException | SecurityException e) {
      return null;
    }
  }

  private static final String NO_NEVER = "this server's Node API has no Overloaded.never()";

  /** The server's refusal that says "never" (through the flag where the API has it). */
  private static Overloaded engineNever() {
    if (WITH_FLAG == null) {
      return new RefusalNeverTest.TooLargeForAnyInbox();
    }
    try {
      return WITH_FLAG.newInstance(WORDS, WORDS, "", true);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  /** Working memory that refuses every ask with {@code refusal}. */
  private record Refuses(Overloaded refusal) implements NodeMemory {
    @Override
    public MemoryLease reserve(long bytes) {
      throw refusal;
    }

    @Override
    public MemoryLease reserve(long bytes, Duration wait) {
      throw refusal;
    }
  }

  private static Overloaded caught(Runnable ask) {
    try {
      ask.run();
    } catch (Overloaded e) {
      return e;
    }
    throw new AssertionError("not refused");
  }

  @Test
  void aRefusalWithNothingAddedIsThrownAsItWas() {
    var refusal = engineNever();
    var asked = new Refuses(refusal);
    Overloaded now = caught(() -> WorkWait.now(asked, 1 << 20, null));
    Overloaded waited = caught(() -> WorkWait.reserve(asked, 1 << 20, " "));
    assertThat(now).isSameAs(refusal);
    assertThat(waited).isSameAs(refusal);
    assertThat(WorkWait.hinted(refusal, null)).isSameAs(refusal);
    assertThat(WorkWait.hinted(refusal, "")).isSameAs(refusal);
    assertThat(WorkWait.hinted(refusal, " ")).isSameAs(refusal);
  }

  @Test
  void aNeverStaysNeverWhenTheHintIsAdded() {
    assumeTrue(WITH_FLAG != null, NO_NEVER);
    var asked = new Refuses(engineNever());
    for (Overloaded e :
        List.of(
            caught(() -> WorkWait.now(asked, 1 << 20, HINT)),
            caught(() -> WorkWait.reserve(asked, 1 << 20, HINT)),
            WorkWait.hinted(engineNever(), HINT))) {
      assertThat(e.getMessage()).startsWith(WORDS).endsWith(HINT).doesNotContain(Refusal.EVER);
      assertThat(Refusal.never(e, 1)).as("never, from the flag").isTrue();
    }
  }

  @Test
  void aCopyKeepsTheWordsAsItsFactAndSaysNoAdvice() {
    assumeTrue(WITH_FLAG != null, NO_NEVER);
    var asked = new Refuses(engineNever());
    for (Overloaded e :
        List.of(
            caught(() -> WorkWait.now(asked, 1 << 20, HINT)),
            caught(() -> WorkWait.reserve(asked, 1 << 20, HINT)),
            WorkWait.hinted(engineNever(), HINT))) {
      assertThat(e.fact()).isEqualTo(e.getMessage());
      assertThat(e.advice()).isEmpty();
    }
  }

  @Test
  void aWaitOfOneSecondIsSaidEvenWithNoHintAndTheNeverStays() {
    assumeTrue(WITH_FLAG != null, NO_NEVER);
    var refusal = engineNever();
    NodeMemory slow =
        new NodeMemory() {
          @Override
          public MemoryLease reserve(long bytes) {
            throw refusal;
          }

          @Override
          public MemoryLease reserve(long bytes, Duration wait) {
            try {
              Thread.sleep(1100);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            throw refusal;
          }
        };
    Overloaded e = caught(() -> WorkWait.reserve(slow, 1 << 20, null));
    assertThat(e.getMessage()).isEqualTo(WORDS + " It waited 1 second for room.");
    assertThat(Refusal.never(e, 1)).isTrue();
  }

  @Test
  void aRefusalThatIsNotNeverStaysNotNeverWhenTheHintIsAdded() {
    var asked = new Refuses(new Overloaded("The inbox of a node is full for now."));
    Overloaded e = caught(() -> WorkWait.reserve(asked, 1 << 20, HINT));
    assertThat(e.getMessage()).endsWith(HINT);
    assertThat(Refusal.never(e, 1)).isFalse();
  }

  private static String records() {
    return "[" + "{\"i\":1},".repeat(20_000) + "{\"i\":0}]";
  }

  private static HttpRequest post(String path, String body, boolean withLength) {
    Map<String, List<String>> headers =
        withLength ? Map.of("content-length", List.of(String.valueOf(body.length()))) : Map.of();
    return new HttpRequest(
        "POST", path, Map.of(), headers, "application/json", body.getBytes(StandardCharsets.UTF_8));
  }

  private static void assertNever(com.modcron.node.HttpReply answer) {
    assertThat(answer.status()).isEqualTo(413);
    assertThat(answer.headers()).doesNotContainKey("Retry-After");
    assertThat(new String(answer.body(), StandardCharsets.UTF_8))
        .contains("\"code\":\"can-never-fit\"");
  }

  @Test
  void httpInAnswers413ForABodyTheServerSaysIsNever() {
    assumeTrue(WITH_FLAG != null, NO_NEVER);
    for (boolean withLength : new boolean[] {true, false}) {
      NodeMemory memory = new Refuses(engineNever());
      var host =
          new TestHost<>(new HttpIn.Config("/r", "POST", "accepted", 30)) {
            @Override
            public NodeMemory memory() {
              return memory;
            }
          };
      new HttpIn().start(host);
      var reply = new TestHost.Reply();
      host.httpHandler.handle(post("/r", records(), withLength), reply);
      assertNever(reply.answer);
      assertThat(host.emitted).isEmpty();
    }
  }

  @Test
  void httpStreamInAnswers413ForABodyTheServerSaysIsNever() {
    assumeTrue(WITH_FLAG != null, NO_NEVER);
    for (boolean withLength : new boolean[] {true, false}) {
      NodeMemory memory = new Refuses(engineNever());
      var host =
          new TestHost<>(
              new HttpStreamIn.Config("/in", "POST", null, 30, null, null, null, null)) {
            @Override
            public NodeMemory memory() {
              return memory;
            }
          };
      var node = new HttpStreamIn();
      node.start(host);
      var reply = new TestHost.Reply();
      host.httpHandler.handle(post("/in", records(), withLength), reply);
      assertNever(reply.answer);
      assertThat(host.emitted).isEmpty();
      node.stop(host);
    }
  }

  @Test
  void webSocketInClosesWithTheNeverWordsForAMessageTheServerSaysIsNever() {
    assumeTrue(WITH_FLAG != null, NO_NEVER);
    NodeMemory memory = new Refuses(engineNever());
    var host =
        new TestHost<>(WebSocketBusyTest.listen("reply")) {
          @Override
          public NodeMemory memory() {
            return memory;
          }
        };
    new WebSocketIn().start(host);
    var client = new WebSocketBusyTest.Client();
    host.wsHandler.text(client, records());
    assertThat(client.closeCode).isEqualTo(1013);
    assertThat(client.closeReason).isEqualTo(Refusal.CLOSE_REASON);
    assertThat(client.sent).isEmpty();
  }
}
