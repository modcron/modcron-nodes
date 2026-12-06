// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.node.NodeError;
import com.modcron.node.Outputs;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.xbill.DNS.AAAARecord;
import org.xbill.DNS.ARecord;
import org.xbill.DNS.DClass;
import org.xbill.DNS.Flags;
import org.xbill.DNS.MXRecord;
import org.xbill.DNS.Message;
import org.xbill.DNS.Name;
import org.xbill.DNS.PTRRecord;
import org.xbill.DNS.Rcode;
import org.xbill.DNS.Record;
import org.xbill.DNS.SRVRecord;
import org.xbill.DNS.Section;
import org.xbill.DNS.TXTRecord;
import org.xbill.DNS.Type;

/** Runs against a small name server in this test, so it needs no network. */
class DnsTest {
  DatagramSocket udp;
  ServerSocket tcp;
  DatagramSocket silent;
  int port;
  final AtomicInteger udpQueries = new AtomicInteger();
  final AtomicInteger tcpQueries = new AtomicInteger();
  volatile boolean running = true;
  final Dns node = new Dns();

  @BeforeEach
  void start() throws Exception {
    // The same port for udp and tcp, as a real name server has.
    for (int attempt = 0; ; attempt++) {
      udp = new DatagramSocket(0, InetAddress.getLoopbackAddress());
      try {
        tcp = new ServerSocket(udp.getLocalPort(), 10, InetAddress.getLoopbackAddress());
        break;
      } catch (java.io.IOException e) {
        udp.close();
        if (attempt > 20) throw e;
      }
    }
    port = udp.getLocalPort();
    // Nobody answers on 127.0.0.2: the same port as the real server, another address.
    silent = new DatagramSocket(new java.net.InetSocketAddress("127.0.0.2", port));
    Thread.startVirtualThread(this::serveUdp);
    Thread.startVirtualThread(this::serveTcp);
  }

  @AfterEach
  void stop() throws Exception {
    running = false;
    udp.close();
    tcp.close();
    silent.close();
  }

  void serveUdp() {
    byte[] buf = new byte[512];
    while (running) {
      try {
        DatagramPacket p = new DatagramPacket(buf, buf.length);
        udp.receive(p);
        udpQueries.incrementAndGet();
        Message q = new Message(java.util.Arrays.copyOf(p.getData(), p.getLength()));
        byte[] r = answer(q, false).toWire();
        udp.send(new DatagramPacket(r, r.length, p.getSocketAddress()));
      } catch (Exception e) {
        if (!running) return;
      }
    }
  }

  void serveTcp() {
    while (running) {
      try (Socket s = tcp.accept()) {
        tcpQueries.incrementAndGet();
        DataInputStream in = new DataInputStream(s.getInputStream());
        byte[] b = new byte[in.readUnsignedShort()];
        in.readFully(b);
        byte[] r = answer(new Message(b), true).toWire();
        DataOutputStream out = new DataOutputStream(s.getOutputStream());
        out.writeShort(r.length);
        out.write(r);
        out.flush();
      } catch (Exception e) {
        if (!running) return;
      }
    }
  }

  Message answer(Message q, boolean overTcp) throws Exception {
    Record question = q.getQuestion();
    String n = question.getName().toString();
    Message r = new Message(q.getHeader().getID());
    r.getHeader().setFlag(Flags.QR);
    r.getHeader().setFlag(Flags.AA);
    r.addRecord(question, Section.QUESTION);
    Name name = question.getName();
    switch (n) {
      case "host.test." -> {
        if (question.getType() == Type.AAAA) {
          r.addRecord(
              new AAAARecord(name, DClass.IN, 60, InetAddress.getByName("2001:db8::1")),
              Section.ANSWER);
        } else {
          r.addRecord(
              new ARecord(name, DClass.IN, 300, InetAddress.getByName("192.0.2.1")),
              Section.ANSWER);
          r.addRecord(
              new ARecord(name, DClass.IN, 300, InetAddress.getByName("192.0.2.2")),
              Section.ANSWER);
        }
      }
      case "mail.test." -> {
        r.addRecord(
            new MXRecord(name, DClass.IN, 120, 10, Name.fromString("mx1.test.")), Section.ANSWER);
        r.addRecord(
            new MXRecord(name, DClass.IN, 120, 20, Name.fromString("mx2.test.")), Section.ANSWER);
      }
      case "text.test." ->
          r.addRecord(
              new TXTRecord(name, DClass.IN, 30, List.of("v=spf1", "-all")), Section.ANSWER);
      case "_sip._tcp.test." ->
          r.addRecord(
              new SRVRecord(name, DClass.IN, 30, 1, 5, 5060, Name.fromString("sip.test.")),
              Section.ANSWER);
      case "1.2.0.192.in-addr.arpa." ->
          r.addRecord(
              new PTRRecord(name, DClass.IN, 30, Name.fromString("host.test.")), Section.ANSWER);
      case "nodata.test." -> {}
      case "gone.test." -> r.getHeader().setRcode(Rcode.NXDOMAIN);
      case "broken.test." -> r.getHeader().setRcode(Rcode.SERVFAIL);
      case "big.test." -> {
        if (overTcp) {
          r.addRecord(new TXTRecord(name, DClass.IN, 30, "long answer"), Section.ANSWER);
        } else {
          r.getHeader().setFlag(Flags.TC);
        }
      }
      default -> r.getHeader().setRcode(Rcode.NXDOMAIN);
    }
    return r;
  }

  Dns.Config config(String name, String type) {
    return new Dns.Config(name, type, List.of("127.0.0.1"), port, 2, null, null, null);
  }

  com.modcron.node.Message run(Dns.Config c, Outputs[] holder) throws Exception {
    Outputs o = node.onMessage(TestMessage.of("{\"keep\":1}"), new TestHost<>(c));
    holder[0] = o;
    return o.isError() ? o.errorMessage() : o.emissions().getFirst().message();
  }

  tools.jackson.databind.JsonNode lookup(String name, String type) throws Exception {
    return run(config(name, type), new Outputs[1]).payload();
  }

  @Test
  void looksUpAnAddressWithTtlsServerAndTime() throws Exception {
    var p = lookup("host.test", "A");
    assertThat(p.get("name").asString()).isEqualTo("host.test.");
    assertThat(p.get("type").asString()).isEqualTo("A");
    assertThat(p.get("rcode").asString()).isEqualTo("NOERROR");
    assertThat(p.get("authoritative").asBoolean()).isTrue();
    assertThat(p.get("answers")).hasSize(2);
    var first = p.get("answers").get(0);
    assertThat(first.get("ttl").asInt()).isEqualTo(300);
    assertThat(first.get("data").asString()).isEqualTo("192.0.2.1");
    assertThat(first.get("address").asString()).isEqualTo("192.0.2.1");
    assertThat(first.get("class").asString()).isEqualTo("IN");
    assertThat(p.get("server").asString()).isEqualTo("127.0.0.1:" + port);
    assertThat(p.get("protocol").asString()).isEqualTo("udp");
    assertThat(p.get("timeMillis").asLong()).isGreaterThanOrEqualTo(0);
  }

  @Test
  void answersKeepTheirShapePerType() throws Exception {
    assertThat(lookup("host.test", "AAAA").get("answers").get(0).get("address").asString())
        .isEqualTo("2001:db8:0:0:0:0:0:1");
    var mx = lookup("mail.test", "MX").get("answers");
    assertThat(mx.get(1).get("priority").asInt()).isEqualTo(20);
    assertThat(mx.get(1).get("target").asString()).isEqualTo("mx2.test.");
    var txt = lookup("text.test", "TXT").get("answers").get(0).get("strings");
    assertThat(txt.get(0).asString()).isEqualTo("v=spf1");
    assertThat(txt.get(1).asString()).isEqualTo("-all");
    var srv = lookup("_sip._tcp.test", "SRV").get("answers").get(0);
    assertThat(srv.get("port").asInt()).isEqualTo(5060);
    assertThat(srv.get("weight").asInt()).isEqualTo(5);
  }

  @Test
  void anAddressForPtrBecomesAReverseName() throws Exception {
    var p = lookup("192.0.2.1", "PTR");
    assertThat(p.get("name").asString()).isEqualTo("1.2.0.192.in-addr.arpa.");
    assertThat(p.get("answers").get(0).get("data").asString()).isEqualTo("host.test.");
  }

  @Test
  void theNameMayUseAPathAndTheResultPathKeepsThePayload() throws Exception {
    var c =
        new Dns.Config(
            "{{payload.host}}", "A", List.of("127.0.0.1"), port, 2, null, null, "payload.dns");
    var o =
        node.onMessage(TestMessage.of("{\"host\":\"host.test\"}"), new TestHost<>(c))
            .emissions()
            .getFirst()
            .message();
    assertThat(o.payload().get("host").asString()).isEqualTo("host.test");
    assertThat(o.payload().get("dns").get("answers")).hasSize(2);
  }

  @Test
  void noRecordsOfTheTypeIsNotAnError() throws Exception {
    Outputs[] h = new Outputs[1];
    var m = run(config("nodata.test", "A"), h);
    assertThat(h[0].isError()).isFalse();
    assertThat(m.payload().get("rcode").asString()).isEqualTo("NOERROR");
    assertThat(m.payload().get("answers")).isEmpty();
  }

  @Test
  void nxdomainIsNormalUnlessChosenAsAnError() throws Exception {
    Outputs[] h = new Outputs[1];
    var m = run(config("gone.test", "A"), h);
    assertThat(h[0].isError()).isFalse();
    assertThat(m.payload().get("rcode").asString()).isEqualTo("NXDOMAIN");

    var strict = new Dns.Config("gone.test", "A", List.of("127.0.0.1"), port, 2, null, true, null);
    run(strict, h);
    assertThat(h[0].isError()).isTrue();
    assertThat(h[0].errorWhat()).contains("NXDOMAIN");
  }

  @Test
  void otherRcodesGoToTheErrorOutputWithTheAnswer() throws Exception {
    Outputs[] h = new Outputs[1];
    var m = run(config("broken.test", "A"), h);
    assertThat(h[0].isError()).isTrue();
    assertThat(h[0].errorWhat()).contains("SERVFAIL");
    assertThat(m.payload().get("rcode").asString()).isEqualTo("SERVFAIL");
  }

  @Test
  void tcpFromTheStartAndFallbackForTruncatedAnswers() throws Exception {
    var viaUdp = lookup("big.test", "TXT");
    assertThat(viaUdp.get("answers")).hasSize(1); // truncated over udp, repeated over tcp
    assertThat(tcpQueries.get()).isEqualTo(1);

    var c = new Dns.Config("host.test", "A", List.of("127.0.0.1"), port, 2, "tcp", null, null);
    int udpBefore = udpQueries.get();
    var p = run(c, new Outputs[1]).payload();
    assertThat(p.get("protocol").asString()).isEqualTo("tcp");
    assertThat(p.get("answers")).hasSize(2);
    assertThat(udpQueries.get()).isEqualTo(udpBefore);
  }

  @Test
  void theNextNameServerIsTriedWhenOneDoesNotAnswer() throws Exception {
    var c =
        new Dns.Config(
            "host.test", "A", List.of("127.0.0.2", "127.0.0.1"), port, 1, null, null, null);
    long start = System.currentTimeMillis();
    var p = run(c, new Outputs[1]).payload();
    assertThat(p.get("server").asString()).isEqualTo("127.0.0.1:" + port);
    assertThat(p.get("answers")).hasSize(2);
    assertThat(System.currentTimeMillis() - start).isGreaterThanOrEqualTo(900);
  }

  @Test
  void noAnswerFromAnyNameServerIsAnError() {
    var c = new Dns.Config("host.test", "A", List.of("127.0.0.2"), port, 1, null, null, null);
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(c)))
        .isInstanceOf(NodeError.class)
        .hasMessageContaining("No name server answered")
        .hasMessageContaining("127.0.0.2:" + port);
  }

  @Test
  void badInputGoesToTheErrorOutput() {
    assertThatThrownBy(() -> lookup("", "A")).isInstanceOf(NodeError.class);
    assertThatThrownBy(() -> lookup("host.test", "BOGUS"))
        .hasMessageContaining("Unknown record type");
    assertThatThrownBy(() -> lookup("a..b", "A")).hasMessageContaining("Not a valid name");
    var noHost =
        new Dns.Config(
            "host.test", "A", List.of("no-such-host.invalid"), port, 1, null, null, null);
    assertThatThrownBy(() -> node.onMessage(TestMessage.of("{}"), new TestHost<>(noHost)))
        .hasMessageContaining("Cannot find the name server");
  }

  @Test
  void validates() {
    var draft = TestHost.draft(false, false, Set.of());
    assertThat(node.validate(config("host.test", "MX"), draft)).isEmpty();
    assertThat(
            node.validate(
                new Dns.Config("", "NOPE", null, 70000, 0, "icmp", null, "history[-1]"), draft))
        .hasSize(6);
    assertThat(Dns.class.getAnnotation(com.modcron.node.NodeType.class).simulateSafe()).isFalse();
  }

  @Test
  void throughTheEngine() {
    SimulationResult r =
        NodeTester.run(
            Dns.class,
            "{\"name\":\"host.test\",\"type\":\"A\",\"servers\":[\"127.0.0.1\"],\"port\":"
                + port
                + "}",
            "{}");
    assertThat(r.error()).isNull();
    assertThat(r.toString()).contains("192.0.2.1");
  }

  /** dnsjava's shutdown hook thread, if it has one now. */
  static Object nioShutdownHook() throws Exception {
    var f = org.xbill.DNS.NioClient.class.getDeclaredField("closeThread");
    f.setAccessible(true);
    return f.get(null);
  }

  @Test
  void aLookupInFlightAcrossTheLastReleaseLeavesNoShutdownHook() throws Exception {
    // dnsjava's selector added a JVM shutdown hook of the plugin's classes, and a lookup's
    // late work could start it again after the last release closed it: the hook stayed, and with it
    // the replaced plugin's class loader. Its selector must never add one.
    try (DatagramSocket silent = new DatagramSocket(0, InetAddress.getLoopbackAddress())) {
      Dns.Config c =
          new Dns.Config(
              "example.org", "A", List.of("127.0.0.1"), silent.getLocalPort(), 1, null, null, null);
      Dns n = new Dns();
      var host = new TestHost<>(c);
      n.start(host);
      Thread lookup =
          Thread.ofPlatform()
              .start(() -> {
                try {
                  n.onMessage(TestMessage.of("{}"), new TestHost<>(c));
                } catch (Exception expected) {
                  // nobody answers: it times out
                }
              });
      Thread.sleep(200); // the lookup is in flight: the selector runs
      n.stop(host); // the node's hold goes; the lookup's own is the last
      for (int i = 0; i < 20 && lookup.isAlive(); i++) {
        assertThat(nioShutdownHook()).as("a shutdown hook while the lookup is in flight").isNull();
        Thread.sleep(100);
      }
      lookup.join(5_000);
      Thread.sleep(300); // its late work
      assertThat(nioShutdownHook()).as("a shutdown hook after the last release").isNull();
      // and its selector is closed, and stays closed after the re-check: no thread of dnsjava's
      // keeps running (asserted by thread)
      Thread.sleep(Dns.RECHECK.toMillis() + 1_000);
      assertThat(dnsjavaThreads()).as("dnsjava threads after the last release").isEmpty();
    }
  }

  /** Live threads of dnsjava's (its selector), by name. */
  static List<String> dnsjavaThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(Thread::isAlive)
        .map(Thread::getName)
        .filter(n -> n.startsWith("dnsjava"))
        .toList();
  }
}
