// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.SimulationRequest;
import com.modcron.engine.SimulationResult;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.Configs;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ServiceView;
import com.modcron.testing.NodeHarness;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The three network nodes' settings (what the draft check refuses), the connection each declares,
 * the rule that a connection not declared is refused, and what a test run shows.
 */
class NetworkNodesSettingsTest {
  static final JsonMapper JSON = JsonMapper.builder().build();
  NodeHarness h;

  @AfterEach
  void stop() {
    if (h != null) h.close();
  }

  static List<Problem> problems(Map<String, Object> values) {
    return new TcpRequest().validate(Configs.build(TcpRequest.Config.class, values), null);
  }

  static Map<String, Object> device(Object... more) {
    var m = new java.util.LinkedHashMap<String, Object>();
    m.put("host", "plc.local");
    m.put("port", 502);
    for (int i = 0; i < more.length; i += 2) m.put((String) more[i], more[i + 1]);
    return m;
  }

  @Test
  void aGoodDevicePasses() {
    assertThat(problems(device())).isEmpty();
    assertThat(problems(device("framing", "length prefix", "prefixBytes", "2"))).isEmpty();
    assertThat(problems(device("framing", "delimiter", "delimiter", "0d 0a", "delimiterAs", "hex")))
        .isEmpty();
  }

  @Test
  void theDeviceIsFixedText() {
    assertThat(problems(device("host", "{{payload.host}}")))
        .anySatisfy(p -> assertThat(p.field() + p.message()).contains("host").contains("fixed text"));
    assertThat(problems(device("host", ""))).anySatisfy(p -> assertThat(p.field()).isEqualTo("host"));
    assertThat(problems(device("host", "plc.local:502")))
        .anySatisfy(p -> assertThat(p.message()).contains("Port"));
    assertThat(problems(device("port", 0))).anySatisfy(p -> assertThat(p.field()).isEqualTo("port"));
    assertThat(problems(device("port", 70000))).anySatisfy(p -> assertThat(p.field()).isEqualTo("port"));
  }

  @Test
  void framingSettingsAreChecked() {
    assertThat(problems(device("framing", "delimiter")))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("delimiter"));
    assertThat(problems(device("framing", "delimiter", "delimiter", "xyz", "delimiterAs", "hex")))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("delimiter"));
    assertThat(problems(device("framing", "delimiter", "delimiter", "\\q")))
        .anySatisfy(p -> assertThat(p.message()).contains("\\q is not known"));
    assertThat(problems(device("framing", "fixed length")))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("fixedBytes"));
    assertThat(problems(device("framing", "fixed length", "fixedBytes", 2000, "maxFrameKib", 1)))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("fixedBytes"));
    assertThat(problems(device("framing", "length prefix", "prefixBytes", "3")))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("prefixBytes"));
    assertThat(problems(device("maxFrameKib", 16385)))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("maxFrameKib"));
    assertThat(problems(device("maxFrameKib", 16384))).isEmpty();
    assertThat(problems(device("framing", "whatever arrives", "quietSeconds", 0)))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("quietSeconds"));
  }

  @Test
  void timeLimitsEncodingAndPathsAreChecked() {
    assertThat(problems(device("connectSeconds", 0)))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("connectSeconds"));
    assertThat(problems(device("readSeconds", -1)))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("readSeconds"));
    assertThat(problems(device("writeSeconds", 0)))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("writeSeconds"));
    assertThat(problems(device("encoding", "KOI8-R")))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("encoding"));
    assertThat(problems(device("send", "payload[")))
        .anySatisfy(p -> assertThat(p.field()).isEqualTo("send"));
    assertThat(problems(device("resultPath", "")))
        .as("blank means payload").noneSatisfy(p -> assertThat(p.field()).isEqualTo("resultPath"));
    assertThat(
            new TcpOut()
                .validate(Configs.build(TcpOut.Config.class, device("connectSeconds", 0)), null))
        .isNotEmpty();
    assertThat(
            new UdpOut().validate(Configs.build(UdpOut.Config.class, Map.of("host", "{{x}}")), null))
        .isNotEmpty();
  }

  @Test
  void eachTcpNodeDeclaresItsDeviceAndUdpDeclaresNothing() {
    var out = Configs.build(TcpOut.Config.class, device("host", "PLC.local", "tls", true));
    var req = Configs.build(TcpRequest.Config.class, device());
    assertThat(new TcpOut().connections(out, ServiceView.NONE))
        .containsExactly(ConnectionNeed.tcp("plc.local", 502, true));
    assertThat(new TcpRequest().connections(req, ServiceView.NONE))
        .containsExactly(ConnectionNeed.tcp("plc.local", 502, false));
    assertThat(
            new TcpRequest()
                .connections(
                    Configs.build(TcpRequest.Config.class, device("host", "{{x}}")), ServiceView.NONE))
        .as("a bad host declares nothing; the draft check refuses it")
        .isEmpty();
    assertThat(
            new UdpOut()
                .connections(Configs.build(UdpOut.Config.class, device()), ServiceView.NONE))
        .isEmpty();
  }

  /** A node of this test that connects without declaring it. */
  @NodeType(id = "t-undeclared", name = "Undeclared")
  public static class Undeclared implements ProcessNode<Undeclared.Config> {
    public record Config(int port) {}

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) throws Exception {
      host.network()
          .connect(StandInPeer.LOCAL, host.config().port(), com.modcron.node.TcpOptions.DEFAULTS)
          .close();
      return Outputs.to("out", in);
    }
  }

  @Test
  void aConnectionThatWasNotDeclaredIsRefused() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      h = NodeHarness.of(Undeclared.class).config(Map.of("port", p.port())).start();
      h.send("\"x\"");
      assertThat(h.nextError().error().what()).contains("does not declare");
      assertThat(p.accepted.get()).isZero();
      h.close();
      // the shipped nodes open exactly what they declare (the harness refuses any other)
      h = NodeHarness.of(TcpOut.class).config(Map.of("host", "127.0.0.1", "port", p.port())).start();
      h.send("\"x\"");
      assertThat(h.next("out").payload().asString()).isEqualTo("x");
    }
  }

  // ---------------------------------------------------------------- test run

  SimulationResult simulate(Class<?> type, String id, Map<String, Object> config, String payload)
      throws Exception {
    h = NodeHarness.of(type).config(config).start();
    JsonNode cfg = JSON.valueToTree(config);
    return h.engine()
        .operate()
        .simulate(
            new SimulationRequest(id, cfg, null, JSON.readTree(payload), null, null, null, false, false));
  }

  @Test
  void aTestRunOfTcpOutConnectsToNothingAndSaysWhatItWouldSend() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      SimulationResult r =
          simulate(
              TcpOut.class,
              "tcp-out",
              Map.of("host", "127.0.0.1", "port", p.port(), "framing", "delimiter",
                  "delimiter", "\\r\\n", "tls", false),
              "\"PING\"");
      assertThat(r.error()).isNull();
      assertThat(r.outputs().getFirst().message().payload().asString()).isEqualTo("PING");
      assertThat(p.accepted.get()).isZero();
      String log = r.logLines().stream().map(l -> l.text()).reduce("", (a, b) -> a + b + "\n");
      assertThat(log)
          .contains("127.0.0.1:" + p.port())
          .contains("delimiter 0d 0a")
          .contains("6 bytes")
          .contains("PING\\r\\n");
    }
  }

  @Test
  void aTestRunOfTcpRequestPutsThePreviewAtTheResultPath() throws Exception {
    try (StandInPeer p = StandInPeer.collecting()) {
      SimulationResult r =
          simulate(
              TcpRequest.class,
              "tcp-request",
              Map.of("host", "127.0.0.1", "port", p.port(), "tls", true, "framing", "length prefix"),
              "\"hi\"");
      assertThat(r.error()).isNull();
      JsonNode out = r.outputs().getFirst().message().payload();
      assertThat(out.get("simulated").asBoolean()).isTrue();
      assertThat(out.get("target").asString()).isEqualTo("127.0.0.1:" + p.port());
      assertThat(out.get("tls").asBoolean()).isTrue();
      assertThat(out.get("framing").asString()).isEqualTo("length prefix, 2 bytes");
      assertThat(out.get("sends").get("bytes").asInt()).isEqualTo(4);
      assertThat(out.get("sends").get("as").asString()).as("a binary length: hex").isEqualTo("hex");
      assertThat(out.get("sends").get("start").asString()).isEqualTo("00 02 68 69");
      assertThat(p.accepted.get()).isZero();
    }
  }

  @Test
  void aTestRunShowsOnlyTheFirst200BytesAndSendsNoDatagram() throws Exception {
    try (DatagramSocket d = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
      d.setSoTimeout(300);
      SimulationResult r =
          simulate(
              UdpOut.class,
              "udp-out",
              Map.of("host", "127.0.0.1", "port", d.getLocalPort()),
              "\"" + "a".repeat(500) + "\"");
      assertThat(r.error()).isNull();
      String log = r.logLines().stream().map(l -> l.text()).reduce("", (a, b) -> a + b + "\n");
      assertThat(log).contains("500 bytes").contains("the first 200 as text").contains("a".repeat(200));
      assertThat(log).doesNotContain("a".repeat(201));
      org.junit.jupiter.api.Assertions.assertThrows(
          java.net.SocketTimeoutException.class,
          () -> d.receive(new DatagramPacket(new byte[10], 10)));
    }
  }

  @Test
  void theNodesAreSafeToSimulate() {
    for (Class<?> c : List.of(TcpOut.class, TcpRequest.class, UdpOut.class)) {
      assertThat(c.getAnnotation(NodeType.class).simulateSafe()).as(c.getSimpleName()).isTrue();
    }
  }

  @Test
  void aNodeErrorFromTheEngineStaysInTheWordsOfThePeer() {
    // NodeError carries no stack of our own for plain refusals: the text is what the person sees
    assertThat(new NodeError("x").getMessage()).isEqualTo("x");
  }
}
