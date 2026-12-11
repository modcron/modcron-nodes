// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.DraftView;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.Problem;
import com.modcron.node.StreamInfo;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** HTTP Stream In without a listener: the answer's head from the origin, and the draft check. */
class HttpStreamInTest {

  static Message origin(String json) {
    return new TestMessage(TestMessage.JSON.readTree(json), Set.of(), 5, List.of(), null);
  }

  static final String UPSTREAM =
      "{\"status\":200,\"headers\":{\"content-type\":\"text/event-stream\","
          + "\"connection\":\"keep-alive\",\"transfer-encoding\":\"chunked\","
          + "\"keep-alive\":\"timeout=5\",\"te\":\"trailers\",\"trailer\":\"x\","
          + "\"upgrade\":\"h2c\",\"proxy-authenticate\":\"Basic\","
          + "\"set-cookie\":[\"a=1\",\"b=2\"],\"x-kept\":\"yes\"}}";

  @Test
  void theHeadComesFromTheOriginWithoutHopByHopHeaders() throws Exception {
    var head =
        StreamedHead.of(
            origin(UPSTREAM),
            HttpStreamIn.DEFAULT_STATUS,
            HttpStreamIn.DEFAULT_HEADERS,
            StreamInfo.NONE);
    assertThat(head.status()).isEqualTo(200);
    assertThat(head.headers())
        .containsOnlyKeys("content-type", "set-cookie", "x-kept")
        .containsEntry("set-cookie", List.of("a=1", "b=2"));
    assertThat(head.length()).isEqualTo(-1);
  }

  @Test
  void contentLengthOnlyWhenItIsTheStreamsLength() throws Exception {
    String withLength = "{\"status\":200,\"headers\":{\"content-length\":\"10\"}}";
    assertThat(head(withLength, new StreamInfo(null, null, 10)).length()).isEqualTo(10);
    assertThat(head(withLength, new StreamInfo(null, null, 11)).length()).isEqualTo(-1);
    assertThat(head(withLength, StreamInfo.NONE).length()).isEqualTo(-1);
    assertThat(head(withLength, StreamInfo.NONE).headers()).doesNotContainKey("content-length");
    String without = "{\"status\":200,\"headers\":{}}";
    assertThat(head(without, new StreamInfo(null, "text/csv", 7)).length()).isEqualTo(7);
    assertThat(head(without, new StreamInfo(null, "text/csv", 7)).headers())
        .containsEntry("content-type", List.of("text/csv"));
  }

  @Test
  void aBadStatusOrHeadersIsRefusedInWords() {
    assertThatThrownBy(() -> head("{\"status\":\"ok\",\"headers\":{}}", StreamInfo.NONE))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("not a number from 200 to 599");
    assertThatThrownBy(() -> head("{\"status\":200,\"headers\":\"x\"}", StreamInfo.NONE))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("not an object");
  }

  @Test
  void aFixedStatusAndNoHeaders() throws Exception {
    var head = StreamedHead.of(origin("\"hello\""), "201", "", StreamInfo.NONE);
    assertThat(head.status()).isEqualTo(201);
    assertThat(head.headers()).isEmpty();
  }

  static StreamedHead head(String json, StreamInfo info) throws NodeError {
    return StreamedHead.of(
        origin(json), HttpStreamIn.DEFAULT_STATUS, HttpStreamIn.DEFAULT_HEADERS, info);
  }

  // ---- the draft check

  static DraftView draft(Map<String, List<JsonNode>> byType, boolean responseDownstream) {
    return new DraftView() {
      public List<JsonNode> otherConfigs(String t) {
        return byType.getOrDefault(t, List.of());
      }

      public boolean reachableDownstream(String t) {
        return responseDownstream && t.equals("http-response");
      }

      public boolean reachableUpstream(String t) {
        return false;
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
    };
  }

  static JsonNode json(String s) {
    return TestMessage.JSON.readTree(s);
  }

  static List<Problem> check(HttpStreamIn.Config c, DraftView d) {
    return new HttpStreamIn().validate(c, d);
  }

  @Test
  void aPathAnHttpInHoldsIsRefusedInWords() {
    var d = draft(Map.of("http-in", List.of(json("{\"path\":\"/dl\",\"method\":\"GET\"}"))), false);
    assertThat(check(new HttpStreamIn.Config("dl", "GET", 30), d))
        .singleElement()
        .satisfies(
            p -> assertThat(p.message()).contains("/dl", "another HTTP In node", "GET"));
    // HTTP In's own default method is POST: no clash with GET
    var post = draft(Map.of("http-in", List.of(json("{\"path\":\"/dl\"}"))), false);
    assertThat(check(new HttpStreamIn.Config("/dl", "GET", 30), post)).isEmpty();
    assertThat(check(new HttpStreamIn.Config("/dl", "ANY", 30), post)).hasSize(1);
  }

  @Test
  void aPathAnotherHttpStreamInHoldsIsRefused() {
    var d = draft(Map.of("http-stream-in", List.of(json("{\"path\":\"/dl\"}"))), false);
    assertThat(check(new HttpStreamIn.Config("/dl", null, 30), d))
        .singleElement()
        .satisfies(p -> assertThat(p.message()).contains("another HTTP Stream In node"));
    var other = draft(Map.of("http-stream-in", List.of(json("{\"path\":\"/dl\",\"listener\":\"x\"}"))), false);
    assertThat(check(new HttpStreamIn.Config("/dl", null, 30), other)).isEmpty();
  }

  @Test
  void bodySettingsAreChecked() {
    var d = draft(Map.of(), false);
    assertThat(check(new HttpStreamIn.Config("/a", "POST", null, 30, null, null, "stream", 1024), d))
        .isEmpty();
    assertThat(check(new HttpStreamIn.Config("/a", "POST", null, 30, null, null, "stream", null), d))
        .isEmpty(); // empty: no limit
    assertThat(check(new HttpStreamIn.Config("/a", "POST", null, 30, null, null, "file", null), d))
        .singleElement()
        .satisfies(p -> assertThat(p.field()).isEqualTo("bodyAs"));
    assertThat(check(new HttpStreamIn.Config("/a", "POST", null, 30, null, null, "stream", 0), d))
        .singleElement()
        .satisfies(p -> assertThat(p.field()).isEqualTo("maxBodyMib"));
  }

  @Test
  void settingsAreChecked() {
    var d = draft(Map.of(), false);
    assertThat(check(new HttpStreamIn.Config("", "GET", 30), d)).hasSize(1);
    assertThat(check(new HttpStreamIn.Config("/a", "GET", 0), d)).hasSize(1);
    assertThat(check(new HttpStreamIn.Config("/a", null, null, 30, "99", null), d)).hasSize(1);
    assertThat(check(new HttpStreamIn.Config("/a", null, null, 30, "{{payload.", null), d))
        .isNotEmpty();
    assertThat(check(new HttpStreamIn.Config("/a", "GET", 30), draft(Map.of(), true)))
        .singleElement()
        .satisfies(p -> assertThat(p.message()).contains("HTTP Response"));
  }
}
