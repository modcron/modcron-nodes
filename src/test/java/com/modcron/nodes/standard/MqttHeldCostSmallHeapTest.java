// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A held message counts for what it holds: a broker with no in-flight limit may have 65,535 very
 * small messages waiting on one connection, and counted by their length alone they would fill the
 * heap with the connections share still nearly empty. On the smallest proven heap (512 MB).
 */
class MqttHeldCostSmallHeapTest {
  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void aSmallHeldMessageCountsForWhatItHoldsOfTheHeap(int qos) throws Exception {
    List<String> cmd =
        new ArrayList<>(
            List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx512m"));
    cmd.addAll(ServerJvm.collectorFor(512L << 20));
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "--add-opens",
            "java.base/java.lang=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            MqttHeldCostSmallHeapMain.class.getName(),
            "20000",
            Integer.toString(qos)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String printed = Fork.output(p);
    String out = p.exitValue() + "\n" + printed;
    assertThat(out).startsWith("0\n").contains("SURVIVED").contains("connects=1\n");
    assertThat(MqttLargeMessageSmallHeapTest.figure(out, "countedEach"))
        .as(out)
        .isGreaterThanOrEqualTo(MqttLargeMessageSmallHeapTest.figure(out, "heapEach"));
  }
}
