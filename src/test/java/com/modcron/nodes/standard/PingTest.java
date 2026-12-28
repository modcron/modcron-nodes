// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import java.net.InetAddress;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class PingTest {
  static final String LINUX_OUTPUT =
      """
      PING 192.0.2.1 (192.0.2.1) 56(84) bytes of data.
      64 bytes from 192.0.2.1: icmp_seq=1 ttl=64 time=0.037 ms
      64 bytes from 192.0.2.1: icmp_seq=2 ttl=64 time=0.052 ms
      64 bytes from 192.0.2.1: icmp_seq=4 ttl=64 time=12.5 ms

      --- 192.0.2.1 ping statistics ---
      4 packets transmitted, 3 received, 25% packet loss, time 3056ms
      rtt min/avg/max/mdev = 0.037/4.196/12.500/5.857 ms
      """;

  static final String MAC_OUTPUT =
      """
      PING 192.0.2.1 (192.0.2.1): 56 data bytes
      64 bytes from 192.0.2.1: icmp_seq=0 ttl=64 time=1.234 ms

      --- 192.0.2.1 ping statistics ---
      1 packets transmitted, 1 packets received, 0.0% packet loss
      round-trip min/avg/max/stddev = 1.234/1.234/1.234/0.000 ms
      """;

  static final String LOST_OUTPUT =
      """
      PING 192.0.2.9 (192.0.2.9) 56(84) bytes of data.

      --- 192.0.2.9 ping statistics ---
      2 packets transmitted, 0 received, 100% packet loss, time 1024ms
      """;

  static final String WINDOWS_OUTPUT =
      """
      Pinging 192.0.2.1 with 32 bytes of data:
      Reply from 192.0.2.1: bytes=32 time<1ms TTL=128
      Reply from 192.0.2.1: bytes=32 time=3ms TTL=128
      Request timed out.
      """;

  @Test
  void readsLinuxOutput() {
    var r = Ping.parse(LINUX_OUTPUT, 4);
    assertThat(r.transmitted()).isEqualTo(4);
    assertThat(r.received()).isEqualTo(3);
    assertThat(r.replies()).containsExactly(0.037, 0.052, 12.5);
    assertThat(r.min()).isEqualTo(0.037);
    assertThat(r.avg()).isEqualTo(4.196);
    assertThat(r.max()).isEqualTo(12.5);
    assertThat(r.mdev()).isEqualTo(5.857);
  }

  @Test
  void readsMacLostAndWindowsOutput() {
    var mac = Ping.parse(MAC_OUTPUT, 1);
    assertThat(mac.received()).isEqualTo(1);
    assertThat(mac.mdev()).isEqualTo(0.0);

    var lost = Ping.parse(LOST_OUTPUT, 2);
    assertThat(lost.transmitted()).isEqualTo(2);
    assertThat(lost.received()).isZero();
    assertThat(lost.replies()).isEmpty();
    assertThat(lost.min()).isNull();

    var win = Ping.parse(WINDOWS_OUTPUT, 3);
    assertThat(win.transmitted()).isEqualTo(3);
    assertThat(win.received()).isEqualTo(2);
    assertThat(win.max()).isEqualTo(3.0);
  }

  @Test
  void aUsageOrPermissionErrorIsNotAReport() {
    assertThat(Ping.parse("ping: socket: Operation not permitted\n", 4)).isNull();
    assertThat(Ping.parse("", 4)).isNull();
  }

  @Test
  void theCommandLineHoldsOnlyNumbersAndTheResolvedAddress() throws Exception {
    var args = new Ping().command(InetAddress.getByName("127.0.0.1"), 3, 2, 0.5);
    assumeTrue(args != null, "ping is not known on this system");
    assertThat(args.getFirst()).isEqualTo("ping");
    assertThat(args.getLast()).isEqualTo("127.0.0.1");
    assertThat(args).doesNotContain("sh", "bash");
  }

  @Test
  void aHostThatLooksLikeAnOptionOrIsUnknownIsAnError() {
    var node = new Ping();
    for (String bad : new String[] {"-c 1000000 localhost", "no-such-host.invalid", "a b", ""}) {
      var c = new Ping.Config(bad, 1, 1, 1.0, null, null);
      assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(c)))
          .isInstanceOf(NodeError.class);
    }
    assertThatThrownBy(() ->
            node.onMessage(
                TestMessage.of("{}"),
                new TestHost<>(new Ping.Config("localhost", 0, 1, 1.0, null, null))))
        .hasMessageContaining("count");
  }

  @Test
  void usesTheSystemPingForTheLoopbackAddress() throws Exception {
    var c = new Ping.Config("127.0.0.1", 2, 2, 0.2, null, null);
    Outputs o = new Ping().onMessage(TestMessage.of("{\"keep\":1}"), new TestHost<>(c));
    var p = o.emissions().getFirst().message().payload();
    assumeTrue(
        p.get("method").asString().equals("system-ping"),
        "this machine has no ping that can be used; the fallback test covers it");
    assertThat(p.get("reachable").asBoolean()).isTrue();
    assertThat(p.get("transmitted").asInt()).isEqualTo(2);
    assertThat(p.get("received").asInt()).isEqualTo(2);
    assertThat(p.get("lossPercent").asDouble()).isEqualTo(0.0);
    assertThat(p.get("replies")).hasSize(2);
    assertThat(p.get("rttAvg").asDouble()).isGreaterThanOrEqualTo(0.0);
    assertThat(p.get("address").asString()).isEqualTo("127.0.0.1");
  }

  /** A stand-in for the ping command that prints a fixed report, to test the plumbing. */
  java.nio.file.Path fakePing(String body, int exitCode) throws Exception {
    java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("modcron-ping");
    java.nio.file.Path script = dir.resolve("ping");
    java.nio.file.Files.writeString(
        script,
        "#!/bin/sh\nprintf '%s ' \"$@\" > \""
            + dir
            + "/args\"\ncat <<'EOF'\n"
            + body
            + "EOF\nexit "
            + exitCode
            + "\n");
    script.toFile().setExecutable(true);
    return script;
  }

  @Test
  void runsTheCommandWithoutAShellAndReadsItsReport() throws Exception {
    assumeTrue(System.getProperty("os.name").toLowerCase().contains("linux"));
    java.nio.file.Path script = fakePing(LINUX_OUTPUT, 1);
    var c = new Ping.Config("127.0.0.1", 4, 2, 1.0, null, null);
    Outputs o = new Ping(script.toString()).onMessage(TestMessage.of("{}"), new TestHost<>(c));
    var p = o.emissions().getFirst().message().payload();
    assertThat(p.get("method").asString()).isEqualTo("system-ping");
    assertThat(p.get("transmitted").asInt()).isEqualTo(4);
    assertThat(p.get("received").asInt()).isEqualTo(3);
    assertThat(p.get("lossPercent").asDouble()).isEqualTo(25.0);
    assertThat(p.get("rttMdev").asDouble()).isEqualTo(5.857);
    assertThat(p.get("reachable").asBoolean()).isTrue();
    assertThat(java.nio.file.Files.readString(script.resolveSibling("args")).strip())
        .isEqualTo("-n -c 4 -W 2 -i 1.0 127.0.0.1");
  }

  @Test
  void aCommandThatGivesNoReportFallsBack() throws Exception {
    assumeTrue(System.getProperty("os.name").toLowerCase().contains("linux"));
    java.nio.file.Path script = fakePing("ping: socket: Operation not permitted\n", 2);
    var c = new Ping.Config("127.0.0.1", 1, 1, 0.2, null, null);
    Outputs o = new Ping(script.toString()).onMessage(TestMessage.of("{}"), new TestHost<>(c));
    assertThat(o.emissions().getFirst().message().payload().get("method").asString())
        .isEqualTo("java-isreachable");
  }

  @Test
  void theFallbackIsSaidOncePerStartWithItsReasonAndWhatWouldHelp() throws Exception {
    assumeTrue(System.getProperty("os.name").toLowerCase().contains("linux"));
    java.nio.file.Path script =
        fakePing("ping: socktype: SOCK_RAW\nping: socket: Operation not permitted\n", 2);
    var host = new TestHost<>(new Ping.Config("127.0.0.1", 1, 1, 0.2, null, null));
    var node = new Ping(script.toString());
    node.start(host);
    for (int i = 0; i < 3; i++) node.onMessage(TestMessage.of("{}"), host);
    assertThat(infoLines(host))
        .singleElement()
        .asString()
        .contains("used: it is not allowed to open its socket. This node")
        .contains("java-isreachable")
        .contains("--sysctl net.ipv4.ping_group_range=\"10001 10001\"");

    node.start(host);
    node.onMessage(TestMessage.of("{}"), host);
    assertThat(infoLines(host)).as("said again after a new start").hasSize(2);
  }

  @Test
  void theFallbackLineNamesAMissingCommandAndASystemPingSaysNothing() throws Exception {
    assumeTrue(System.getProperty("os.name").toLowerCase().contains("linux"));
    var c = new Ping.Config("127.0.0.1", 1, 1, 0.2, null, null);
    var missing = new TestHost<>(c);
    new Ping("modcron-no-such-ping-command").onMessage(TestMessage.of("{}"), missing);
    assertThat(infoLines(missing))
        .singleElement()
        .asString()
        .contains("modcron-no-such-ping-command");

    var works = new TestHost<>(c);
    new Ping(fakePing(LINUX_OUTPUT, 0).toString()).onMessage(TestMessage.of("{}"), works);
    assertThat(infoLines(works)).isEmpty();
  }

  @Test
  void theLogNeverQuotesWhatPingPrintedSoItCannotNameTheHostInAnyForm() throws Exception {
    assumeTrue(System.getProperty("os.name").toLowerCase().contains("linux"));
    for (String form :
        new String[] {
          "localhost", "LocalHost", "localhost.localdomain", "127.0.0.1", "127.1",
          "::1", "0:0:0:0:0:0:0:1", "0000:0000:0000:0000:0000:0000:0000:0001", "::ffff:127.0.0.1"
        }) {
      var host = new TestHost<>(new Ping.Config("localhost", 1, 1, 0.2, null, null));
      var node = new Ping(fakePing("ping: " + form + ": some failure\n", 2).toString());
      for (int i = 0; i < 2; i++) node.onMessage(TestMessage.of("{}"), host); // info, then debug
      assertThat(host.logLines).as(form).hasSize(2);
      assertThat(host.logLines)
          .as(form)
          .allMatch(l -> l.contains("could not be used: it gave no report (exit code 2)"))
          .noneMatch(l -> l.contains("some failure"));
    }
  }

  @Test
  void aRefusedSocketIsSaidInOurOwnWordsWithoutTheHost() throws Exception {
    for (String why :
        new String[] {
          "socket: Operation not permitted", "socket: Permission denied", "missing cap_net_raw+p"
        }) {
      assertSaidAtInfoAndDebug(
          fakePing("ping: LOCALHOST: " + why + "\n", 2).toString(),
          "it is not allowed to open its socket");
    }
  }

  @Test
  void emptyAndLongOutputAreOnlySaidAsNoReport() throws Exception {
    assertSaidAtInfoAndDebug(fakePing("", 1).toString(), "it gave no report (exit code 1)");
    assertSaidAtInfoAndDebug(
        fakePing("ping: localhost " + "y".repeat(5000) + "\n", 2).toString(),
        "it gave no report (exit code 2)");
  }

  @Test
  void aCommandThatCannotBeStartedIsNamedWithoutItsArguments() throws Exception {
    assertSaidAtInfoAndDebug("modcron-no-such-ping-command", "modcron-no-such-ping-command");
    java.nio.file.Path notExecutable = java.nio.file.Files.createTempFile("modcron-ping", "");
    assertSaidAtInfoAndDebug(notExecutable.toString(), notExecutable.toString());
  }

  @Test
  void aSystemWhosePingIsNotKnownFallsBackAndSaysSo() throws Exception {
    assertSaidAtInfoAndDebug(
        new Ping() {
          @Override
          List<String> command(InetAddress address, int count, int timeout, double interval) {
            return null;
          }
        },
        "there is no known way to call it on this system for this address");
  }

  private static void assertSaidAtInfoAndDebug(String command, String reason) throws Exception {
    assumeTrue(System.getProperty("os.name").toLowerCase().contains("linux"));
    assertSaidAtInfoAndDebug(new Ping(command), reason);
  }

  /** Two messages: the first line at info, the second at debug; neither names the host. */
  private static void assertSaidAtInfoAndDebug(Ping node, String reason) throws Exception {
    var host = new TestHost<>(new Ping.Config("localhost", 1, 1, 0.2, null, null));
    for (int i = 0; i < 2; i++) {
      Outputs o = node.onMessage(TestMessage.of("{}"), host);
      assertThat(o.emissions().getFirst().message().payload().get("method").asString())
          .isEqualTo("java-isreachable");
    }
    assertThat(host.logLines).as(reason).hasSize(2);
    assertThat(host.logLines.get(0)).startsWith("info: ");
    assertThat(host.logLines.get(1)).startsWith("debug: ");
    assertThat(host.logLines)
        .as(reason)
        .allSatisfy(
            l ->
                assertThat(l)
                    .contains("could not be used: ")
                    .contains(reason)
                    .doesNotContainIgnoringCase("localhost")
                    .doesNotContain("127.0.0.1", "yyy"));
  }

  private static java.util.List<String> infoLines(TestHost<?> host) {
    return host.logLines.stream().filter(l -> l.startsWith("info: ")).toList();
  }

  @Test
  void fallsBackToIsReachableWhenThereIsNoPingCommand() throws Exception {
    var c = new Ping.Config("127.0.0.1", 2, 1, 0.2, null, "payload.ping");
    Outputs o =
        new Ping("modcron-no-such-ping-command")
            .onMessage(TestMessage.of("{\"keep\":1}"), new TestHost<>(c));
    var p = o.emissions().getFirst().message().payload();
    assertThat(p.get("keep").asInt()).isEqualTo(1);
    var ping = p.get("ping");
    assertThat(ping.get("method").asString()).isEqualTo("java-isreachable");
    assertThat(ping.get("transmitted").asInt()).isEqualTo(2);
    assertThat(ping.get("reachable").asBoolean()).isTrue();
  }

  @Test
  void anUnreachableHostIsANormalResultUnlessChosenAsAnError() throws Exception {
    // 192.0.2.0/24 is reserved for documentation, so nothing answers; no real traffic is expected
    // to succeed. With no route the lookup of reachability simply fails.
    var quiet = new Ping.Config("192.0.2.1", 1, 1, 0.2, null, null);
    Outputs o =
        new Ping("modcron-no-such-ping-command")
            .onMessage(TestMessage.of("{}"), new TestHost<>(quiet));
    var p = o.emissions().getFirst().message().payload();
    assertThat(p.get("reachable").asBoolean()).isFalse();
    assertThat(p.get("lossPercent").asDouble()).isEqualTo(100.0);
    assertThat(p.has("rttAvg")).isFalse();

    var strict = new Ping.Config("192.0.2.1", 1, 1, 0.2, true, null);
    Outputs e =
        new Ping("modcron-no-such-ping-command")
            .onMessage(TestMessage.of("{}"), new TestHost<>(strict));
    assertThat(e.isError()).isTrue();
    assertThat(e.errorWhat()).contains("No reply");
    assertThat(e.errorMessage().payload().get("received").asInt()).isZero();
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, Set.of());
    var node = new Ping();
    assertThat(node.validate(new Ping.Config("localhost", 4, 2, 1.0, null, null), draft)).isEmpty();
    assertThat(node.validate(new Ping.Config("", 0, 0, -1.0, null, "tags"), draft)).hasSize(5);
    assertThat(node.validate(new Ping.Config("h", 1, 1, 0.1, null, null), draft)).hasSize(1);
    assertThat(Ping.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe()).isFalse();
  }

  @Test
  void throughTheEngine() {
    SimulationResult r =
        NodeTester.run(
            Ping.class, "{\"host\":\"127.0.0.1\",\"count\":1,\"timeoutSeconds\":1}", "{}");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("reachable");
  }
}
