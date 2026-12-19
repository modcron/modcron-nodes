// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Ending a script loads no class of the script engine or of the plugin: the warm-up has gone through
 * the whole end once. A script is ended when the heap is nearly full; the classes its end needs
 * (stopping the script, its stack trace, the words) are loaded under one lock for the whole plugin,
 * and on a full heap short of CPU a class can take minutes to load. Seen on a 128 MB server with two
 * more servers starting on the same two cores: the memory watch ended all eight growing scripts, and
 * their ends waited for a class load until the heap ran out. In a JVM of its own, as the warm-up is
 * once per JVM.
 */
class JsEndPathTest {
  @Test
  void endingAScriptAfterTheWarmUpLoadsNoClassOfTheEngineOrThePlugin() throws Exception {
    endLoadsNothing("warm-up");
  }

  /**
   * A warm-up cut short (by its own bound, on a server short of CPU) warms nothing: the worker's
   * first new realm warms the end path then, before the script's time, and the end loads nothing.
   */
  @Test
  void aWarmUpCutShortLeavesTheEndPathToTheFirstNewRealm() throws Exception {
    String out = endLoadsNothing("cut");
    assertThat(out)
        .contains("warm-up warmed the end path: false")
        .contains("warmed by a new realm: 1");
  }

  private static String endLoadsNothing(String how) throws Exception {
    Process p =
        new ProcessBuilder(
                List.of(
                    System.getProperty("java.home") + File.separator + "bin" + File.separator + "java",
                    "-Xlog:class+load=info:stdout:uptime",
                    "--enable-native-access=ALL-UNNAMED",
                    "-cp",
                    System.getProperty("java.class.path"),
                    JsEndPathMain.class.getName(),
                    how))
            .redirectErrorStream(true)
            .start();
    String out = Fork.output(p);
    List<String> lines = out.lines().toList();
    int begins = lines.indexOf("end begins");
    int done = lines.indexOf("end done");
    assertThat(begins).as("the end ran; output:\n%s", tail(out)).isGreaterThanOrEqualTo(0);
    assertThat(done).as("the end finished; output:\n%s", tail(out)).isGreaterThan(begins);
    List<String> loaded =
        lines.subList(begins + 1, done).stream()
            .filter(l -> l.contains("source:"))
            .map(l -> l.replaceFirst("^(\\[[^]]*\\])+\\s*", "").replaceFirst(" source:.*", ""))
            // a lambda's hidden class is made without the class-loading lock; the words' string
            // concatenation is linked through the plugin's class loader, so it counts
            .filter(l -> !l.contains("$$Lambda"))
            .filter(
                l ->
                    l.startsWith("com.oracle.truffle.")
                        || l.startsWith("org.graalvm.")
                        || l.startsWith("com.modcron.")
                        || l.contains("$$StringConcat"))
            .toList();
    assertThat(loaded).as("classes loaded by the end of the script").isEmpty();
    // what an end loads only now and then (where in the script the end comes decides it) is loaded
    // by the warm-up, every time: before the end begins
    List<String> before =
        lines.subList(0, begins).stream()
            .filter(l -> l.contains("source:"))
            .map(l -> l.replaceFirst("^(\\[[^]]*\\])+\\s*", "").replaceFirst(" source:.*", ""))
            .toList();
    assertThat(before)
        .as("loaded before the end begins")
        .contains(
            // an end while the script is inside a call: the stack trace made as it leaves the call
            "com.oracle.truffle.api.TruffleStackTrace$TracebackElement",
            // an end while the script is inside a regular expression
            "com.oracle.truffle.regex.tregex.util.DebugUtil",
            // the words of a script that had room when it began
            "com.modcron.nodes.standard.Sizes");
    assertThat(lines.stream().filter(l -> l.startsWith("words: ")).findFirst().orElse(""))
        .startsWith("words: The script was stopped because the server ran short of memory while it ran (about ");
    return out;
  }

  private static String tail(String out) {
    return out.length() > 4000 ? out.substring(out.length() - 4000) : out;
  }
}
