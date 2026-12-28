// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Overloaded;
import com.modcron.nodes.standard.MqttConnectNotReadTest.AtOnceBroker;
import com.modcron.testing.ServerJvm;
import java.io.ByteArrayOutputStream;
import java.lang.management.ManagementFactory;
import java.util.List;

/**
 * Forked by MqttHeldCostSmallHeapTest: a broker sends one MQTT In many one-byte messages
 * at once and the flow takes none. Prints what each held message holds of the heap (used heap
 * after a collection, with them held, less the same before, by their number) and what each is
 * counted for in the connections share. Arguments: how many messages, their QoS.
 */
final class MqttHeldCostSmallHeapMain {
  private MqttHeldCostSmallHeapMain() {}

  static long usedAfterCollection() throws Exception {
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 4; i++) {
      System.gc();
      Thread.sleep(200);
      least = Math.min(least, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
    }
    return least;
  }

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    int count = Integer.parseInt(args[0]);
    int qos = Integer.parseInt(args[1]);
    var share = new MqttNotReadLossTest.CountedShare(Long.MAX_VALUE / 2);
    var release = new java.util.concurrent.CountDownLatch(1);
    try (var broker = new AtOnceBroker(8, AtOnceBroker.Order.SCRIPTED)) {
      broker.laterGate = release;
      broker.script =
          n -> {
            if (n > 1) {
              return List.of();
            }
            var all = new ByteArrayOutputStream();
            for (int id = 1; id <= count; id++) {
              byte[] p = messageOf(id, qos);
              all.writeBytes(p);
            }
            return List.of(new byte[0], all.toByteArray());
          };
      var host =
          new TestHost<>(new MqttIn.Config("b", "plant/#", qos, "text", 0)) {
            @Override
            public com.modcron.node.NodeConnections connections() {
              return share;
            }
          };
      host.emitRefusal = new Overloaded(MqttNotReadLossTest.REASON);
      host.services.put("b", new MqttBroker(broker.url(), "cost", null, null, null, null, true));
      var node = new MqttIn();
      node.start(host);
      MqttNodesTest.awaitTrue("connected", () -> broker.levels.size() == 1);
      Thread.sleep(500);
      long before = usedAfterCollection();
      release.countDown();
      long end = System.nanoTime() + 120_000_000_000L;
      long last = -1;
      while (System.nanoTime() < end && share.used.get() != last) {
        last = share.used.get();
        Thread.sleep(3_000);
      }
      long held = usedAfterCollection() - before;
      System.out.println("connects=" + broker.levels.size());
      System.out.println("alarm=" + host.alarm);
      System.out.println("heapEach=" + held / count);
      System.out.println("countedEach=" + share.used.get() / count);
      node.stop(host);
    }
    System.out.println("SURVIVED");
    System.exit(0);
  }

  private static byte[] messageOf(int id, int qos) {
    byte[] topic = "plant/a".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] p = new byte[2 + 2 + topic.length + 2 + 1];
    p[0] = (byte) (0x30 | qos << 1);
    p[1] = (byte) (p.length - 2);
    p[3] = (byte) topic.length;
    System.arraycopy(topic, 0, p, 4, topic.length);
    p[p.length - 3] = (byte) (id >> 8);
    p[p.length - 2] = (byte) id;
    p[p.length - 1] = 'x';
    return p;
  }
}
