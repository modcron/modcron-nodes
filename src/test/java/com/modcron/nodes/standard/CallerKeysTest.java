// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpReply;
import com.modcron.node.Message;
import com.modcron.node.Problem;
import com.modcron.node.store.StoreRefused.Reason;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * "Callers need a key" on HTTP In and HTTP Stream In, on the real engine: a caller whose key is a
 * record of the store of caller keys is let in with the record's value on payload.caller and its
 * key header left out of the message; anyone else gets 401 from the node; a deleted key stops
 * working at once; a store that cannot be read answers 503 and raises the alarm.
 */
class CallerKeysTest {
  static final JsonMapper JSON = JsonMapper.builder().build();
  static final Duration SOON = Duration.ofSeconds(10);

  /** The node types, each with a config that turns keys on. */
  enum Kind {
    HTTP_IN(HttpIn.class, Map.of("reply", "accepted")),
    STREAM_IN(HttpStreamIn.class, Map.of("waitSeconds", 1)),
    STREAM_IN_BODY_STREAMED(HttpStreamIn.class, Map.of("bodyAs", "stream", "waitSeconds", 1));

    final Class<?> type;
    final Map<String, Object> extra;

    Kind(Class<?> type, Map<String, Object> extra) {
      this.type = type;
      this.extra = extra;
    }
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static NodeHarness start(Kind kind, String sentIn) throws Exception {
    Map<String, Object> config = new HashMap<>(kind.extra);
    config.put("path", "/orders");
    config.put("method", "POST");
    config.put("callersNeedKey", true);
    config.put("keyStore", "callers");
    if (sentIn != null) config.put("keySentIn", sentIn);
    NodeHarness h = NodeHarness.of((Class) kind.type).config(config).start();
    h.store("callers").put("k-shop-1", JSON.readTree("{\"name\":\"Shop\",\"plan\":\"free\"}"));
    return h;
  }

  /** Sends a request; for a node that holds its caller (Stream In), the answer is not awaited. */
  static CompletableFuture<HttpReply> post(NodeHarness h, Map<String, String> headers) {
    return CompletableFuture.supplyAsync(
        () ->
            h.http(
                "POST", "/orders", headers, "{\"a\":1}".getBytes(StandardCharsets.UTF_8), SOON));
  }

  static HttpReply refused(NodeHarness h, Map<String, String> headers) throws Exception {
    HttpReply r = post(h, headers).get();
    assertThat(h.poll("out", Duration.ofMillis(200))).as("nothing goes into the flow").isNull();
    return r;
  }

  static String text(HttpReply r) {
    return new String(r.body(), StandardCharsets.UTF_8);
  }

  @Test
  void aCallerWithAKnownKeyIsLetInWithItsRecordOnTheMessageAndItsKeyLeftOut() throws Exception {
    for (Kind kind : Kind.values()) {
      try (NodeHarness h = start(kind, null)) {
        post(h, Map.of("x-api-key", "k-shop-1", "x-other", "kept"));
        Message m = h.next("out", SOON);
        JsonNode p = m.payload();
        assertThat(p.get("caller").toString()).as(kind.name()).isEqualTo("{\"name\":\"Shop\",\"plan\":\"free\"}");
        assertThat(p.get("headers").has("x-api-key")).as("the key is left out").isFalse();
        assertThat(p.get("headers").get("x-other").asString()).isEqualTo("kept");
        assertThat(p.toString()).doesNotContain("k-shop-1");
      }
    }
  }

  @Test
  void noKeyOrAnUnknownKeyIs401InWordsAndNothingGoesIntoTheFlow() throws Exception {
    for (Kind kind : Kind.values()) {
      try (NodeHarness h = start(kind, null)) {
        HttpReply none = refused(h, Map.of());
        assertThat(none.status()).as(kind.name()).isEqualTo(401);
        assertThat(text(none)).isEqualTo("A caller key is needed: send it in the x-api-key header.");
        HttpReply wrong = refused(h, Map.of("x-api-key", "k-nobody"));
        assertThat(wrong.status()).isEqualTo(401);
        assertThat(text(wrong)).isEqualTo("The caller key sent in the x-api-key header is not known here.");
        assertThat(text(wrong)).doesNotContain("k-nobody");
        HttpReply tooLong = refused(h, Map.of("x-api-key", "k".repeat(300)));
        assertThat(tooLong.status()).isEqualTo(401);
        assertThat(text(tooLong))
            .as("a key too long for any store is said so, not as if none was sent")
            .isEqualTo(
                "The caller key sent in the x-api-key header is longer than 256 characters, so it is not known here.");
        assertThat(wrong.headers()).doesNotContainKey("WWW-Authenticate");
      }
    }
  }

  @Test
  void bearerTakesTheKeyAfterTheSchemeAndRefusalsSayWwwAuthenticate() throws Exception {
    for (Kind kind : Kind.values()) {
      try (NodeHarness h = start(kind, CallerKeys.BEARER)) {
        HttpReply none = refused(h, Map.of());
        assertThat(none.status()).as(kind.name()).isEqualTo(401);
        assertThat(none.headers().get("WWW-Authenticate")).isEqualTo("Bearer");
        assertThat(text(none)).isEqualTo("A caller key is needed: send it as Authorization: Bearer <key>.");
        HttpReply wrong = refused(h, Map.of("Authorization", "Bearer k-nobody"));
        assertThat(wrong.headers().get("WWW-Authenticate")).isEqualTo("Bearer error=\"invalid_token\"");
        HttpReply tooLong = refused(h, Map.of("Authorization", "Bearer " + "k".repeat(300)));
        assertThat(tooLong.status()).isEqualTo(401);
        assertThat(tooLong.headers().get("WWW-Authenticate"))
            .as("a key too long for any store is an invalid token")
            .isEqualTo("Bearer error=\"invalid_token\"");
        assertThat(text(tooLong))
            .isEqualTo(
                "The caller key sent as Authorization: Bearer <key> is longer than 256 characters, so it is not known here.");
        HttpReply basic = refused(h, Map.of("Authorization", "Basic k-shop-1"));
        assertThat(basic.status()).isEqualTo(401);
        post(h, Map.of("Authorization", "bearer  k-shop-1"));
        JsonNode p = h.next("out", SOON).payload();
        assertThat(p.get("caller").get("name").asString()).isEqualTo("Shop");
        assertThat(p.get("headers").has("authorization")).isFalse();
      }
    }
  }

  @Test
  void aHeaderOfYourOwnWorks() throws Exception {
    try (NodeHarness h = start(Kind.HTTP_IN, "X-Shop-Key")) {
      assertThat(refused(h, Map.of("x-api-key", "k-shop-1")).status()).isEqualTo(401);
      assertThat(post(h, Map.of("x-shop-key", "k-shop-1")).get().status()).isEqualTo(202);
      assertThat(h.next("out", SOON).payload().get("headers").has("x-shop-key")).isFalse();
    }
  }

  @Test
  void aDeletedKeyIsRefusedFromTheNextRequest() throws Exception {
    for (Kind kind : Kind.values()) {
      try (NodeHarness h = start(kind, null)) {
        post(h, Map.of("x-api-key", "k-shop-1"));
        assertThat(h.next("out", SOON)).isNotNull();
        h.store("callers").delete("k-shop-1");
        assertThat(refused(h, Map.of("x-api-key", "k-shop-1")).status()).as(kind.name()).isEqualTo(401);
        h.store("callers").put("k-shop-1", JSON.readTree("\"back\""));
        post(h, Map.of("x-api-key", "k-shop-1"));
        assertThat(h.next("out", SOON).payload().get("caller").asString()).isEqualTo("back");
      }
    }
  }

  @Test
  void aStoreThatCannotBeReadAnswers503AndRaisesTheAlarmAndNeverLetsAnyoneIn() throws Exception {
    for (Kind kind : Kind.values()) {
      try (NodeHarness h = start(kind, null)) {
        h.refuseStore("callers", Reason.UNAVAILABLE);
        HttpReply r = refused(h, Map.of("x-api-key", "k-shop-1"));
        assertThat(r.status()).as(kind.name()).isEqualTo(503);
        assertThat(r.headers()).containsKey("Retry-After");
        assertThat(text(r)).isEqualTo(CallerKeys.UNREADABLE);
        assertThat(h.awaitAlarm().text())
            .as("one sentence in our words, whatever the store said")
            .isEqualTo("The store of caller keys 'callers' cannot be read; callers are refused (503) until it can be read.");
        h.stopRefusingStore("callers");
        post(h, Map.of("x-api-key", "k-shop-1"));
        assertThat(h.next("out", SOON)).isNotNull();
        assertThat(h.alarm()).as("ended by the next good read").isNull();
      }
    }
  }

  @Test
  void offByDefaultSoAnUpgradeChangesNothing() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(HttpIn.class).config(Map.of("path", "/orders", "method", "POST")).start()) {
      assertThat(post(h, Map.of("x-api-key", "anything")).get().status()).isEqualTo(202);
      JsonNode p = h.next("out", SOON).payload();
      assertThat(p.has("caller")).isFalse();
      assertThat(p.get("headers").get("x-api-key").asString()).isEqualTo("anything");
    }
  }

  @Test
  void theDraftCheckAsksForAStoreAndAHeaderName() {
    var on = new HttpIn.Config("/o", "POST", "accepted", 30, null, null, null, null, true, "x key", null);
    List<Problem> problems = new java.util.ArrayList<>();
    CallerKeys.validate(on.keys(), problems);
    assertThat(problems).extracting(Problem::field).containsExactlyInAnyOrder("keyStore", "keySentIn");
    problems.clear();
    CallerKeys.validate(
        new HttpIn.Config("/o", "POST", "accepted", 30, null, null, null, null, false, "x key", null).keys(),
        problems);
    assertThat(problems).isEmpty();
  }

  /** A draft view whose stores hold {@code holds}; everything else as {@link TestHost#draft}. */
  static com.modcron.node.DraftView holding(com.modcron.node.DraftView.StoreHolds holds) {
    var base = TestHost.draft(true, true, java.util.Set.of());
    return new com.modcron.node.DraftView() {
      public boolean replyConnected() {
        return base.replyConnected();
      }

      public List<JsonNode> otherConfigs(String t) {
        return base.otherConfigs(t);
      }

      public boolean reachableDownstream(String t) {
        return true;
      }

      public boolean reachableUpstream(String t) {
        return true;
      }

      public boolean secretExists(String n) {
        return false;
      }

      public boolean variableExists(String n) {
        return false;
      }

      public boolean outputWired(String o) {
        return true;
      }

      public StoreHolds storeHolds(String name) {
        return "callers".equals(name) ? holds : StoreHolds.RECORDS;
      }
    };
  }

  @Test
  void theDraftCheckWarnsWhenTheStoreOfCallerKeysIsMissingOrEmpty() {
    var on = new HttpIn.Config("/o", "POST", "accepted", 30, null, null, null, null, true, null, "callers");
    for (var holds : com.modcron.node.DraftView.StoreHolds.values()) {
      List<Problem> problems = new java.util.ArrayList<>();
      CallerKeys.warnOnStore(on.keys(), holding(holds), problems);
      switch (holds) {
        case MISSING ->
            assertThat(problems)
                .singleElement()
                .satisfies(
                    p -> {
                      assertThat(p.field()).isEqualTo("keyStore");
                      assertThat(p.message())
                          .isEqualTo(
                              "The store of caller keys callers is missing: every caller is refused until it holds their keys.");
                    });
        case EMPTY ->
            assertThat(problems)
                .singleElement()
                .satisfies(p -> assertThat(p.message()).contains("callers is empty"));
        default -> assertThat(problems).as(holds.name()).isEmpty();
      }
    }
    // off, or no store chosen (that is an error of its own): nothing more said
    List<Problem> problems = new java.util.ArrayList<>();
    CallerKeys.warnOnStore(
        new HttpIn.Config("/o", "POST", "accepted", 30, null, null, null, null, false, null, "callers").keys(),
        holding(com.modcron.node.DraftView.StoreHolds.MISSING),
        problems);
    assertThat(problems).isEmpty();
  }

  @Test
  void httpInsDraftCheckGivesTheWarning() {
    var draft = holding(com.modcron.node.DraftView.StoreHolds.EMPTY);
    var in = new HttpIn.Config("/o", "POST", "accepted", 30, null, null, null, null, true, null, "callers");
    assertThat(new HttpIn().validate(in, draft)).extracting(Problem::field).contains("keyStore");
  }
}
