// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * What JS Function asks for a returned message is never less than what reading it and the
 * engine's copies of it really hold, on records of longer texts, tiny records and nested numbers,
 * and not far over it: each shape measured in a JVM of its own ({@link JsReturnedEstimateMain}), so
 * that no earlier shape's tree is in the reading taken before it.
 */
class JsReturnedEstimateTest {
  @ParameterizedTest
  @ValueSource(strings = {"records", "tiny", "numbers"})
  void whatIsAskedForAReturnedMessageCoversWhatItHoldsWhateverItsShape(String shape)
      throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    Process p =
        new ProcessBuilder(
                java,
                "-Xmx768m",
                "-XX:+UseSerialGC",
                "--enable-native-access=ALL-UNNAMED",
                "-cp",
                System.getProperty("java.class.path"),
                JsReturnedEstimateMain.class.getName(),
                shape)
            .redirectErrorStream(true)
            .start();
    String out = Fork.output(p);
    assertThat(p.exitValue()).as(out).isZero();
    List<String> lines = out.lines().filter(l -> l.contains(" measured ")).toList();
    assertThat(lines).as(out).hasSize(1);
    for (String l : lines) {
      String[] w = l.split(" ");
      long measured = Long.parseLong(w[2]);
      long asked = Long.parseLong(w[4]);
      System.out.println("JS returned " + l + " (" + String.format("%.2f", asked / (double) measured) + "x)");
      assertThat(asked).as(l).isGreaterThanOrEqualTo(measured);
      assertThat(asked).as(l + ": far over what it holds").isLessThan(measured * 5 / 4);
    }
  }
}
