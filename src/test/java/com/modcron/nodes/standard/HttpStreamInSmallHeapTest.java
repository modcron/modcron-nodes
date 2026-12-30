// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * HTTP Stream In on the smallest heap (-Xmx128m, the JVM exiting on running out of memory) with
 * the smallest server's shares: two 2 GiB answers at once arrive byte-identical, and a crowd above
 * the default limits is answered or refused in words, and two 2 GiB uploads at once reach File
 * Write byte-identical; never an exit.
 */
class HttpStreamInSmallHeapTest {
  static List<String> run(String mode) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        List.of(
            java,
            "-Xmx128m",
            "-XX:+UseSerialGC",
            "-XX:TrimNativeHeapInterval=5000",
            "-XX:+ExitOnOutOfMemoryError",
            "-cp",
            System.getProperty("java.class.path"),
            HttpStreamInSmallHeapMain.class.getName(),
            mode);
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    List<String> lines =
        out.lines()
            .filter(
                l ->
                    l.startsWith("answered")
                        || l.startsWith("refused")
                        || l.startsWith("out of memory")
                        || l.startsWith("failed"))
            .toList();
    System.out.println(mode + " at -Xmx128m, exit " + p.exitValue() + ": " + lines);
    assertThat(p.exitValue()).as(mode + ": " + out).isZero();
    return lines;
  }

  @Test
  @Tag("below-floor")
  void twoAnswersOf2GiBAtOnceArriveByteIdentical() throws Exception {
    String whole = "answered 200 " + HttpStreamInSmallHeapMain.TWO_GIB + " same";
    assertThat(run("two-2g")).containsExactly(whole, whole);
  }

  @Test
  void twoUploadsOf2GiBAtOnceReachFileWriteByteIdentical() throws Exception {
    String whole = "answered 201 " + HttpStreamInSmallHeapMain.TWO_GIB + " same";
    assertThat(run("two-upload")).containsExactly(whole, whole);
  }

  @Test
  void twoProxiedUploadsOf2GiBAtOnceReachTheUpstreamByteIdentical() throws Exception {
    String whole = "answered 200 " + HttpStreamInSmallHeapMain.TWO_GIB + " same";
    assertThat(run("two-proxied-upload")).containsExactly(whole, whole);
  }

  @Test
  void aCrowdAboveTheDefaultLimitsIsAnsweredOrRefusedInWords() throws Exception {
    List<String> lines = run("crowd");
    assertThat(lines).hasSize(HttpStreamInSmallHeapMain.CROWD);
    assertThat(lines)
        .allMatch(
            l ->
                l.equals("answered 200 30720 same")
                    || l.startsWith("refused 503 ")
                        && l.contains("The server has no room for this request now; try again later.")
                        && !l.contains("modcron.connections"));
    // the smallest server holds about 25 such answers at once
    assertThat(lines.stream().filter(l -> l.startsWith("answered")).count()).isGreaterThanOrEqualTo(20);
  }
}
