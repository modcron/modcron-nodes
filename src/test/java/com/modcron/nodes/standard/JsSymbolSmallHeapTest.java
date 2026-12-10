// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Symbol.for with ever-new keys would fill the engine's symbol registry, which no new realm empties:
 * 3,000 keys of 100,000 characters ended a 128 MB JVM at about the 1,000th. Refused in words, every
 * message has its result and the JVM does not exit.
 */
class JsSymbolSmallHeapTest {
  @Test
  void newSymbolForKeysOnEveryMessageAreRefusedInWordsAndNeverAnExitAt128Mb() throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    Process p =
        new ProcessBuilder(
                List.of(
                    java,
                    "-Xmx128m",
                    "-XX:+UseSerialGC",
                    "-XX:TrimNativeHeapInterval=5000",
                    "-XX:+ExitOnOutOfMemoryError",
                    "-cp",
                    System.getProperty("java.class.path"),
                    JsSymbolSmallHeapMain.class.getName(),
                    "3000",
                    "100000"))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(300, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(out).isZero();
    assertThat(out.lines().filter(l -> l.startsWith("result ")).findFirst().orElse(out))
        .isEqualTo(
            "result 0 handled, 3000 errors: The script failed: TypeError: Symbol.for keeps every"
                + " key for the life of the server, so a JS Function cannot use it: use a local"
                + " Symbol() or a string key.");
  }
}
