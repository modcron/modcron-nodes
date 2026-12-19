// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Limit test on the smallest server's heap and collector (-Xmx128m, Serial, the JVM exiting on
 * running out of memory): a broker sends MQTT In one message far larger than this server can hold
 * for it. The MQTT client must not read the body into memory: the node says so in words (the size,
 * the topic, what this server takes), the message is not acknowledged, and the server keeps
 * running. One node, and two at once on connections of their own.
 */
class MqttLargeMessageSmallHeapTest {

  static String run(int nodes, int mb, int qos) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx128m"));
    cmd.addAll(ServerJvm.collectorFor(128L << 20));
    // the image's options at this heap (they exit on running out of memory); the forked JVM checks
    // them itself (ServerJvm.requireImageCollector)
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "--add-opens",
            "java.base/java.lang=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            MqttLargeMessageSmallHeapMain.class.getName(),
            Integer.toString(nodes),
            Integer.toString(mb),
            Integer.toString(qos)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    return p.exitValue() + "\n" + out;
  }

  static long figure(String output, String name) {
    Matcher m = Pattern.compile(name + "=(\\d+)").matcher(output);
    assertThat(m.find()).as(name + " in:\n" + output).isTrue();
    return Long.parseLong(m.group(1));
  }

  static void assertRefusedInWords(String out, int nodes, int mb) {
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isZero();
    assertThat(figure(out, "pubacks")).as("not acknowledged:\n" + out).isZero();
    // the body was not read: the connection ended while the broker was still sending it
    assertThat(figure(out, "cutOffWhileSending")).as(out).isEqualTo(nodes);
    assertThat(figure(out, "mostWrittenBeforeCut")).as(out).isLessThan((long) mb << 20);
    assertThat(figure(out, "reconnects")).as("each connects again:\n" + out).isGreaterThanOrEqualTo(nodes);
    for (int i = 1; i <= nodes; i++) {
      String alarm = "ALARM in" + i + ": ";
      assertThat(out.lines().filter(l -> l.startsWith(alarm)).findFirst())
          .as("the node's alarm in words:\n" + out)
          .hasValueSatisfying(
              l -> assertThat(l).contains(mb + " MB").contains("plant/large").doesNotContain("OutOfMemory"));
      String log = "LOG WARN in" + i + ": ";
      assertThat(out.lines().filter(l -> l.startsWith(log) && l.contains(mb + " MB")).findFirst())
          .as("the node's log in words:\n" + out)
          .isPresent();
    }
  }

  @Test
  void limitTestAThirtyMegabyteMessageAtQos1IsNotReadAndTheNodeSaysSo() throws Exception {
    assertRefusedInWords(run(1, 30, 1), 1, 30);
  }

  @Test
  void limitTestTwoNodesEachSentAThirtyMegabyteMessageAtOnceBothSaySo() throws Exception {
    assertRefusedInWords(run(2, 30, 1), 2, 30);
  }

  @Test
  void limitTestAThirtyMegabyteMessageAtQos0IsNotReadAndTheNodeSaysSo() throws Exception {
    assertRefusedInWords(run(1, 30, 0), 1, 30);
  }

  /**
   * A QoS 0 message of 15 MB, which a 128 MB server took before (under its working memory): read
   * and taken as before, no needless refusal.
   */
  @Test
  void limitTestAFifteenMegabyteMessageAtQos0IsReadAndTakenAsBefore() throws Exception {
    String out = run(1, 15, 0);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(1);
    assertThat(out).as(out).doesNotContain("was not read");
  }

  /** Messages well within the bound, two at once: read, taken and acknowledged, no needless refusal. */
  @Test
  void limitTestTwoNodesEachSentATwoMegabyteMessageAtOnceTakeThemBoth() throws Exception {
    String out = run(2, 2, 1);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(2);
    assertThat(figure(out, "pubacks")).as(out).isEqualTo(2);
    assertThat(out).as(out).doesNotContain("ALARM");
  }
}
