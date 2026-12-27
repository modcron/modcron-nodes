// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.nodes.standard.MqttConnectNotReadTest.AtOnceBroker;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A QoS 0 message this server can never take, dropped at the read gate: the nodes told are those
 * whose subscription matches its topic, each once. Two links on one connection; a broker stand-in.
 */
class MqttNeverDroppedLinksTest {
  AtOnceBroker broker;
  final List<MqttShared.Link> links = new java.util.ArrayList<>();

  @AfterEach
  void stop() throws Exception {
    for (MqttShared.Link l : links) {
      l.close();
    }
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    if (broker != null) {
      broker.close();
    }
  }

  /** Working memory that refuses, in the engine's words, every ask: more than it can ever give. */
  static final class NeverLeases implements MqttShared.Leases {
    final MqttNotReadLossTest.CountedShare share = new MqttNotReadLossTest.CountedShare(1 << 24);

    @Override
    public com.modcron.node.ConnectionLease client() {
      return share.open(null);
    }

    @Override
    public com.modcron.node.ConnectionLease filter(String filter) {
      return share.open(null);
    }

    @Override
    public com.modcron.node.NodeMemory memory() {
      return MqttNotReadGateTest.refusing(
          "'q' asked for 200 KB: more than this server " + Refusal.EVER + ".");
    }

    @Override
    public long qos0Need(long length) {
      return 2 * length;
    }
  }

  /** Counts the never events a link is told. */
  static final class Told implements MqttShared.Events {
    final AtomicInteger never = new AtomicInteger();

    @Override
    public void neverDropped(String words) {
      never.incrementAndGet();
    }
  }

  private MqttShared.Link open(Told told) {
    MqttShared.Link l =
        MqttShared.open(
            new MqttShared.Settings(broker.url(), "never-links", null, null), 0, told, new NeverLeases());
    links.add(l);
    return l;
  }

  private void start() throws Exception {
    broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED);
    byte[] never = MqttReadGateTest.publish("plant/a/x", 0, 100_000);
    broker.connackDelayMillis = 500; // both links are on the connection when the message comes
    broker.script = n -> n == 1 ? List.of(never) : List.of();
  }

  /** Only the link whose filter matches the dropped message's topic is told. */
  @Test
  void onlyTheLinkWhoseFilterMatchesIsTold() throws Exception {
    start();
    var a = new Told();
    var b = new Told();
    open(a).subscribe("plant/a/#", 0, in -> {});
    open(b).subscribe("plant/b/#", 0, in -> {});
    MqttNodesTest.awaitTrue("told", () -> a.never.get() > 0);
    Thread.sleep(300);
    assertThat(a.never.get()).as("the matching link, once").isEqualTo(1);
    assertThat(b.never.get()).as("the other link").isZero();
  }

  /** A link with two subscriptions that both match is told once. */
  @Test
  void aLinkWithTwoMatchingSubscriptionsIsToldOnce() throws Exception {
    start();
    var a = new Told();
    MqttShared.Link l = open(a);
    l.subscribe("plant/#", 0, in -> {});
    l.subscribe("plant/a/#", 0, in -> {});
    MqttNodesTest.awaitTrue("told", () -> a.never.get() > 0);
    Thread.sleep(300);
    assertThat(a.never.get()).as("once").isEqualTo(1);
  }
}
