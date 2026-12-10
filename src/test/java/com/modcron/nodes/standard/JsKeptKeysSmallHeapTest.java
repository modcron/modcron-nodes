// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * A property name read from a message must not keep that whole message's text on the heap: the
 * engine remembers the property names its scripts have seen for as long as the server runs, and a
 * kept realm runs the same compiled script on every message. One message of 8 MiB, then 20 small
 * ones with the same property, at 128 MB: the large message is gone from the heap afterwards.
 */
class JsKeptKeysSmallHeapTest {
  @Test
  void aPropertyNameDoesNotKeepTheLargeMessageItCameInAt128Mb() throws Exception {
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
                    JsKeptKeysSmallHeapMain.class.getName(),
                    String.valueOf(8 << 20),
                    "20"))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(300, TimeUnit.SECONDS)).isTrue();
    assertThat(p.exitValue()).as(out).isZero();
    assertThat(out.lines().filter(l -> l.startsWith("result ")).findFirst().orElse(out))
        .isEqualTo("result 21 handled, 0 errors: ");
    long kept =
        Long.parseLong(
            out.lines().filter(l -> l.startsWith("kept ")).findFirst().orElseThrow().substring(5));
    assertThat(kept).as("MiB still on the heap after the 8 MiB message; " + out).isLessThan(4);
  }
}
