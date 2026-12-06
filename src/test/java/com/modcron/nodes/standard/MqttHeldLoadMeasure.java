// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Measurement: one client shared by a QoS 1 MQTT In whose flow
 * refuses for a while, a QoS 0 MQTT In, and an MQTT Out publishing meanwhile. Prints connection
 * losses, the QoS 1 messages as they arrive (order, repeats), and the publish times. Not part of
 * the suite (it takes the refusal's length): {@code mvn test -Dtest=MqttHeldLoadMeasure
 * -Dmqtt.measure=90}.
 */
@EnabledIfSystemProperty(named = "mqtt.measure", matches = "\\d+")
class MqttHeldLoadMeasure {
  static final String ID = "measure";

  @Test
  void measure() throws Exception {
    int refuseSeconds = Integer.getInteger("mqtt.measure");
    try (var broker = new EmbeddedBroker()) {
      var publisher = new MqttClient(broker.url(), "publisher", new MemoryPersistence());
      publisher.connect();
      var svc = new MqttBroker(broker.url(), ID, null, null, false, false);

      var q1 = new TestHost<>(new MqttIn.Config("b", "load/#", 1, "text", 0));
      q1.services.put("b", svc);
      var q0 = new TestHost<>(new MqttIn.Config("b", "zero/#", 0, "text", 0));
      q0.services.put("b", svc);
      var in1 = new MqttIn();
      var in0 = new MqttIn();
      in1.start(q1);
      in0.start(q0);

      AtomicInteger losses = new AtomicInteger();
      List<String> lossWhy = new CopyOnWriteArrayList<>();
      var out =
          MqttShared.open(
              svc.settings(),
              0,
              new MqttShared.Events() {
                @Override
                public void lost(String why) {
                  losses.incrementAndGet();
                  lossWhy.add(why);
                }
              });
      MqttNodesTest.awaitTrue(
          "subscribed",
          () ->
              broker.subscriptions().contains(ID + ": load/#")
                  && broker.subscriptions().contains(ID + ": zero/#"));

      q1.emitRefusal = new Overloaded("measure: refusing");
      long start = System.nanoTime();
      for (int i = 1; i <= 50; i++) {
        publisher.publish("load/a", ("m" + i).getBytes(StandardCharsets.UTF_8), 1, false);
      }
      List<String> publishTimes = new ArrayList<>();
      int zeros = 0;
      long maxMs = 0;
      int failed = 0;
      while ((System.nanoTime() - start) / 1_000_000_000L < refuseSeconds) {
        for (int k = 0; k < 20; k++) {
          publisher.publish("zero/a", ("z" + zeros++).getBytes(StandardCharsets.UTF_8), 0, false);
        }
        long t0 = System.nanoTime();
        try {
          out.publish("outgoing/x", "p".getBytes(StandardCharsets.UTF_8), 1, false, 15_000);
          long ms = (System.nanoTime() - t0) / 1_000_000;
          maxMs = Math.max(maxMs, ms);
          publishTimes.add(ms + "ms");
        } catch (Exception e) {
          failed++;
          publishTimes.add("FAILED(" + e.getClass().getSimpleName() + ")");
        }
        Thread.sleep(1000);
      }
      q1.emitRefusal = null;
      long end = System.currentTimeMillis() + 60_000;
      while (q1.emitted.size() < 50 && System.currentTimeMillis() < end) Thread.sleep(100);
      Thread.sleep(2000);

      List<String> got = new ArrayList<>();
      for (Object[] e : q1.emitted) got.add(((Message) e[1]).payload().path("payload").asString());
      long distinct = got.stream().distinct().count();
      boolean inOrder = true;
      for (int i = 1; i < got.size(); i++) {
        if (Integer.parseInt(got.get(i).substring(1)) < Integer.parseInt(got.get(i - 1).substring(1)))
          inOrder = false;
      }
      System.out.println("MEASURE refusing " + refuseSeconds + " s");
      System.out.println("MEASURE connection losses: " + losses.get() + " " + lossWhy);
      System.out.println("MEASURE broker connects of " + ID + ": " + broker.connects(ID));
      System.out.println(
          "MEASURE QoS 1 arrived: "
              + got.size()
              + " (distinct "
              + distinct
              + ", repeats "
              + (got.size() - distinct)
              + ", in order "
              + inOrder
              + ", missing "
              + (50 - distinct)
              + ")");
      System.out.println("MEASURE QoS 1 sequence: " + got);
      System.out.println(
          "MEASURE QoS 0 published " + zeros + ", taken " + q0.emitted.size());
      System.out.println(
          "MEASURE MQTT Out publishes: "
              + publishTimes.size()
              + ", failed "
              + failed
              + ", max "
              + maxMs
              + " ms: "
              + publishTimes);
      System.out.println("MEASURE q1 alarms: " + q1.alarms);
      System.out.println("MEASURE q0 alarms: " + q0.alarms);
      out.close();
      in1.stop(q1);
      in0.stop(q0);
      publisher.disconnect();
      publisher.close();
    }
  }
}
