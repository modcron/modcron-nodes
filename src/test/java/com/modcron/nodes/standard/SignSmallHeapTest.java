// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The Sign node at its defaults on the smallest heap (-Xmx128m, the JVM exiting on running out of
 * memory): a 16 MiB attachment signed and checked with Ed25519 (which holds a copy of the data),
 * once and twice at once: a result or a refusal in words about memory, never an exit.
 */
class SignSmallHeapTest {
  /** The whole output of the last forked run, for the words of a failed assertion. */
  static final ThreadLocal<String> LAST_OUTPUT = new ThreadLocal<>();

  /** A result, or words about memory. */
  static void resultOrWords(String line) {
    if (line.startsWith("done")) return;
    assertThat(line).as(LAST_OUTPUT.get()).startsWith("refused: ").containsIgnoringCase("memory");
  }

  static List<String> run(String mode) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        new ArrayList<>(
            List.of(java, "-Xmx128m", "-XX:+UseSerialGC", "-XX:TrimNativeHeapInterval=5000", "-XX:+ExitOnOutOfMemoryError", "--enable-native-access=ALL-UNNAMED", "-cp",
                System.getProperty("java.class.path"), SignSmallHeapMain.class.getName(), mode));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(10, TimeUnit.MINUTES)).isTrue();
    List<String> lines =
        out.lines().filter(l -> l.startsWith("done") || l.startsWith("refused") || l.startsWith("two") || l.startsWith("out of memory")).toList();
    String what = mode + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    assertThat(lines).as(what).isNotEmpty().noneMatch(l -> l.startsWith("out of memory"));
    LAST_OUTPUT.set(what);
    return lines;
  }

  @Test
  void signingA16MibAttachmentIsAResultOrWords() throws Exception {
    resultOrWords(run("sign").getFirst());
  }

  @Test
  void checkingA16MibAttachmentIsAResultOrWords() throws Exception {
    resultOrWords(run("verify").getFirst());
  }

  @Test
  void twoSignsAtOnceAreResultsOrWords() throws Exception {
    List<String> lines = run("sign-two");
    assertThat(lines.getFirst()).isEqualTo("two");
    assertThat(lines).hasSize(3);
    lines.stream().skip(1).forEach(SignSmallHeapTest::resultOrWords);
  }
}
