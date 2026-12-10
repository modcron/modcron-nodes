// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Messages whose objects are keyed by ids each bring property names the engine has not met, and
 * the engine keeps every name it meets for as long as the server runs. A name must not keep the
 * whole message it came in: 60 messages of 1 MiB, each with a new id, read by the script, at 128
 * MB. Each kept its whole text before, and the JVM ran out of memory after about 40.
 */
class JsNewKeysSmallHeapTest {
  @Test
  void messagesKeyedByNewIdsDoNotStayOnTheHeapAt128Mb() throws Exception {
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
                    JsNewKeysSmallHeapMain.class.getName(),
                    "60",
                    String.valueOf(1 << 20),
                    "1"))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(300, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(out).isZero();
    assertThat(out).contains("finished");
    long kept =
        Long.parseLong(
            out.lines().filter(l -> l.startsWith("after 60: kept ")).findFirst().orElseThrow().substring(15));
    assertThat(kept).as("MiB still on the heap after 60 messages; " + out).isLessThan(8);
  }
}
