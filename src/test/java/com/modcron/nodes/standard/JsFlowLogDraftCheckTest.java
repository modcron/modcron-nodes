// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Problem;
import com.modcron.node.Severity;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * The draft check and the argument checks of a script's {@code flowLog(name)}: a log the code names
 * that the Logs field does not list is a warning (the script would fail when it runs; the deploy is
 * not blocked), and a wrong argument is a TypeError in words before anything reaches a log.
 */
class JsFlowLogDraftCheckTest {
  static final Duration SOON = Duration.ofSeconds(10);

  static List<Problem> check(String code, String... logs) {
    return new JsFunction()
        .validate(
            new JsFunction.Config(code, null, List.of(logs), null, 1000, null), null);
  }

  @Test
  void aLiteralLogTheListDoesNotHaveIsAWarningOnTheLogsField() {
    List<Problem> p =
        check(
            "flowLog('signups').write({}); flowLog(\"server/audit\").write('x'); return message;",
            "signups");
    assertThat(p).hasSize(1);
    assertThat(p.getFirst().field()).isEqualTo("flowLogs");
    assertThat(p.getFirst().severity()).isEqualTo(Severity.WARNING);
    assertThat(p.getFirst().message())
        .isEqualTo(
            "Add log 'server/audit' to this node's Logs list: the code uses"
                + " flowLog('server/audit'), or the script gets FlowLogUnavailable when it runs.");
  }

  @Test
  void aListedNameIsFoundWhateverSpacesAreAroundItInTheList() {
    assertThat(check("flowLog('signups').write({}); return message;", "  signups ")).isEmpty();
  }

  @Test
  void aNameBuiltAtRunTimeOrACallOnSomethingElseIsNotWarnedAbout() {
    assertThat(
            check(
                "flowLog('sign' + 'ups').write({}); var n = 'x'; flowLog(n).write({});"
                    + " helpers.flowLog('other'); return message;"))
        .isEmpty();
  }

  @Test
  void theDraftCheckCountsTheRestAfterFive() {
    StringBuilder code = new StringBuilder();
    for (int i = 0; i < 8; i++) code.append("flowLog('l").append(i).append("');");
    List<Problem> p = check(code + " return message;");
    assertThat(p).hasSize(JsFunction.MAX_UNDECLARED_WARNINGS + 1);
    assertThat(p.getLast().message()).startsWith("3 more logs");
  }

  @Test
  void assigningFlowLogIsWarnedAboutAsAGlobal() {
    assertThat(check("flowLog = 1; return message;"))
        .extracting(Problem::message)
        .anySatisfy(m -> assertThat(m).contains("`flowLog` is a global"));
  }

  // arguments, checked before any log is asked

  static JsonNode caught(String call) throws Exception {
    String code =
        "try { " + call + "; return {payload: {threw: false}}; }"
            + " catch (e) { return {payload: {threw: true, name: e.name, message: e.message}}; }";
    try (NodeHarness h =
        NodeHarness.of(JsFunction.class)
            .config(Map.of("code", code, "timeoutMillis", JsTestLimits.GENEROUS_MILLIS))
            .start()) {
      h.send("{}");
      return h.next("out", SOON).payload();
    }
  }

  @Test
  void aLogsNameThatIsNotTextIsATypeErrorInWords() throws Exception {
    for (String call : List.of("flowLog()", "flowLog('')", "flowLog(3)", "flowLog({})")) {
      JsonNode r = caught(call);
      assertThat(r.path("name").asString()).as(call).isEqualTo("TypeError");
      assertThat(r.path("message").asString())
          .as(call)
          .isEqualTo(
              "flowLog(name) needs a log's name as text, such as flowLog('signups') or"
                  + " flowLog('server/signups')");
    }
  }
}
