// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.DraftProblem;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.spi.InMemoryConfigurationRepository;
import com.modcron.node.HttpReply;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.Severity;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The HTTP Response node is gone. A flow saved with it, deployed by the previous version, comes up
 * on this one with the node not started: the engine says so in a warning that names the way to
 * answer instead, it does not stop other changes from deploying, and a caller of the flow gets the
 * 504 of a request nobody answers. A node of that type that is new or changed is refused. Wiring
 * the answer to HTTP In's reply connector in its place works, with the same hold.
 */
class HttpResponseRemovedTest {

  /** The node as the previous version had it, only to make the saved flow. */
  @NodeType(id = "http-response", name = "HTTP Response")
  public static class Old implements ProcessNode<NoConfig> {
    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      return Outputs.to("out", in);
    }
  }

  final HttpInReplyConnectorFlowTest.Listener listener = new HttpInReplyConnectorFlowTest.Listener();
  final InMemoryConfigurationRepository repo = new InMemoryConfigurationRepository();
  final List<Engine> engines = new ArrayList<>();

  @AfterEach
  void stop() {
    engines.forEach(Engine::close);
    FilePagesFlowTest.Sink.GOT.clear();
  }

  Engine engine(Class<?>... more) {
    var types =
        new ArrayList<Class<?>>(
            List.of(
                HttpIn.class,
                HttpInReplyConnectorFlowTest.Pass.class,
                FilePagesFlowTest.Sink.class));
    types.addAll(List.of(more));
    Engine e =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(types.toArray(Class<?>[]::new))
            .configurationRepository(repo)
            .httpListener(listener)
            .build();
    e.start();
    engines.add(e);
    return e;
  }

  /** The flow of the previous version: HTTP In waits for the HTTP Response that answers. */
  static Flow oldFlow() {
    var nodes =
        List.of(
            HttpInReplyConnectorFlowTest.node(
                "h", "http-in", Map.of("path", "/old", "reply", "wait", "waitSeconds", 1)),
            HttpInReplyConnectorFlowTest.node("r", "http-response", Map.of()),
            HttpInReplyConnectorFlowTest.sink("error"));
    var wires =
        List.of(
            HttpInReplyConnectorFlowTest.wire("h", "out", "r"),
            HttpInReplyConnectorFlowTest.wire("r", "error", "error"));
    return new Flow("f", "default", "f", "", nodes, wires, List.of());
  }

  /** The same flow rewired: a node passes the message to HTTP In's reply connector. */
  static Flow rewiredFlow() {
    var nodes =
        List.of(
            HttpInReplyConnectorFlowTest.node(
                "h", "http-in", Map.of("path", "/old", "reply", "wait", "waitSeconds", 1)),
            HttpInReplyConnectorFlowTest.node("p", "reply-test-pass", Map.of()),
            HttpInReplyConnectorFlowTest.sink("error"));
    var wires = List.of(HttpInReplyConnectorFlowTest.wire("h", "out", "p"));
    return new Flow("f", "default", "f", "", nodes, wires, List.of())
        .withReplyConnections(List.of(HttpInReplyConnectorFlowTest.reply("p", "out", "h")));
  }

  /** Deployed by the previous version, then started on this one. */
  Engine upgraded() {
    Engine before = engine(Old.class);
    before.configure().putFlow(oldFlow());
    before.configure().deploy("test");
    before.shutdown(java.time.Duration.ZERO);
    engines.remove(before);
    return engine();
  }

  static List<DraftProblem> about(List<DraftProblem> problems, String nodeId) {
    return problems.stream().filter(p -> nodeId.equals(p.nodeId())).toList();
  }

  @Test
  void theSavedFlowComesUpWithAWarningThatNamesTheWayToAnswerAndOtherChangesDeploy() {
    Engine e = upgraded();
    var check = e.configure().check();
    assertThat(check.ok()).isTrue();
    assertThat(about(check.problems(), "r"))
        .singleElement()
        .satisfies(
            p -> {
              assertThat(p.severity()).isEqualTo(Severity.WARNING);
              // the engine's sentence: what it says, not every word of it
              assertThat(p.message())
                  .contains("r is not started")
                  .contains("'http-response'")
                  .contains("not installed")
                  .contains("reply connector of HTTP In");
            });
    // a change to another flow deploys; the old node stays as it was
    e.configure()
        .putFlow(
            new Flow(
                "g",
                "default",
                "g",
                "",
                List.of(HttpInReplyConnectorFlowTest.sink("other")),
                List.of(),
                List.of()));
    e.configure().deploy("test");
  }

  @Test
  void aCallerOfTheSavedFlowGetsThe504OfARequestNobodyAnswers() throws Exception {
    Engine e = upgraded();
    HttpReply r = HttpInReplyConnectorFlowTest.answer(listener.request("/old", "{\"k\":7}"));
    assertThat(r.status()).isEqualTo(504);
    assertThat(HttpInReplyConnectorFlowTest.text(r)).isEqualTo("No answer from the flow in time.");
    assertThat(e.configure().check().ok()).isTrue();
  }

  @Test
  void aNodeOfTheTypeThatIsNewOrChangedIsRefusedAtTheDraftCheckAndAtDeploy() {
    Engine e = upgraded();
    // changed: its config
    e.configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                List.of(
                    HttpInReplyConnectorFlowTest.node(
                        "h", "http-in", Map.of("path", "/old", "reply", "wait", "waitSeconds", 1)),
                    HttpInReplyConnectorFlowTest.node("r", "http-response", Map.of("x", 1)),
                    HttpInReplyConnectorFlowTest.sink("error")),
                List.of(HttpInReplyConnectorFlowTest.wire("h", "out", "r")),
                List.of()));
    var refused = about(e.configure().check().problems(), "r");
    assertThat(refused).extracting(DraftProblem::severity).containsExactly(Severity.ERROR);
    // a node that is new or changed is refused in the engine's words, which name the type and say
    // how to answer instead, as the warning for a node that runs unchanged does
    assertThat(refused.getFirst().message())
        .contains("'http-response'")
        .contains("not installed")
        .contains("reply connector of HTTP In");
    assertThatThrownBy(() -> e.configure().deploy("test")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void rewiringTheAnswerToTheReplyConnectorDeploysAndTheCallerIsAnswered() throws Exception {
    Engine e = upgraded();
    e.configure().putFlow(rewiredFlow());
    var check = e.configure().check();
    assertThat(check.ok()).isTrue();
    assertThat(check.problems()).noneMatch(p -> p.severity() == Severity.ERROR);
    e.configure().deploy("test");
    HttpReply r = HttpInReplyConnectorFlowTest.answer(listener.request("/old", "{\"k\":7}"));
    assertThat(r.status()).isEqualTo(200);
    assertThat(HttpInReplyConnectorFlowTest.text(r)).contains("\"body\":{\"k\":7}");
  }

  @Test
  void nothingElseInTheModuleNamesTheRemovedType() throws IOException {
    String self = "HttpResponseRemovedTest.java";
    for (String root : List.of("src/main", "src/test", "README.md", "docs")) {
      Path start = Path.of(root);
      if (!Files.exists(start)) continue;
      try (Stream<Path> files = Files.walk(start)) {
        for (Path f : files.filter(Files::isRegularFile).toList()) {
          if (f.getFileName().toString().equals(self)) continue;
          String text =
              new String(Files.readAllBytes(f), java.nio.charset.StandardCharsets.ISO_8859_1);
          assertThat(text)
              .as(f.toString())
              .doesNotContain("http-response")
              .doesNotContain("HTTP Response");
        }
      }
    }
  }

  // ---- the saved Reply "wait" is not reported as a setting that is not one of the options

  @Test
  void aSavedWaitGivesNoWarningAboutTheOptionAfterTheRewire() {
    Engine e = engine();
    e.configure().putFlow(rewiredFlow());
    var problems = e.configure().check().problems();
    assertThat(about(problems, "h")).as("what the check says about HTTP In").isEmpty();
  }

  @Test
  void waitIsOfferedOnlyToANodeThatHasItSaved() {
    var http = new HttpIn();
    List<String> forSaved =
        http.options("reply", new HttpIn.Config("/p", "POST", "wait", 5), null).stream()
            .map(com.modcron.node.Choice::value)
            .toList();
    assertThat(forSaved).containsExactly("accepted", "connector", "wait");
    for (String reply : new String[] {"accepted", "connector", null}) {
      assertThat(http.options("reply", new HttpIn.Config("/p", "POST", reply, 5), null).stream()
              .map(com.modcron.node.Choice::value))
          .as("offered to a node with Reply %s", reply)
          .containsExactly("accepted", "connector");
    }
    assertThat(
            http.options("reply", new HttpIn.Config("/p", "POST", "wait", 5), null).getLast().label())
        .isEqualTo("wait (older setting: answered through the reply connector)");
  }

  @Test
  void aSavedWaitWithNothingOnItsReplyConnectorStillSaysNobodyAnswers() {
    var problems =
        new HttpIn()
            .validate(
                new HttpIn.Config("/p", "POST", "wait", 20),
                TestHost.draft(false, false, java.util.Set.of(), List.of(), false));
    assertThat(problems).singleElement().satisfies(p -> {
      assertThat(p.severity()).isEqualTo(Severity.WARNING);
      assertThat(p.field()).isEqualTo("reply");
      assertThat(p.message())
          .startsWith("Nobody answers: callers get 504 after 20 s")
          .contains("Connect a node to the reply connector");
    });
  }
}
