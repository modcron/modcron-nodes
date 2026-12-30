// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request and DNS never wait on the JVM's common pool: on a server of two CPUs that pool has a
 * single worker, and anything else in the JVM (another plugin, a library) may keep it busy. With
 * that worker kept busy, an answer as a stream, a body from the stream input and both together
 * still arrive within the Time limit, a peer that starts no answer still ends in the same words at
 * the limit, and a stop while a peer is slow to start its answer still ends at once; a DNS lookup
 * gets its answer, a name server that never answers ends in words at the limit, and the resolver is
 * given back when the node stops. Each case runs
 * in a JVM of its own ({@link ParkedPoolMain}) of 128 MB with the image's collector.
 */
class ParkedPoolTest {
  static String run(String mode) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        List.of(
            java,
            "-XX:ActiveProcessorCount=2",
            "-Xmx128m",
            "-XX:+UseSerialGC",
            "-XX:TrimNativeHeapInterval=5000",
            "-XX:+ExitOnOutOfMemoryError",
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            ParkedPoolMain.class.getName(),
            mode);
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p, 2, TimeUnit.MINUTES);
    List<String> lines =
        out.lines()
            .filter(
                l ->
                    l.startsWith("answered ")
                        || l.startsWith("error ")
                        || l.startsWith("stopped ")
                        || l.startsWith("failed"))
            .toList();
    assertThat(lines).as(mode + ", exit " + p.exitValue() + ": " + out).hasSize(1);
    return lines.getFirst();
  }

  /** The number in the line after the words given (a time in ms), failing when it has none. */
  static long after(String line, String words) {
    Matcher m = Pattern.compile(Pattern.quote(words) + " (\\d+) ms").matcher(line);
    assertThat(m.find()).as(line).isTrue();
    return Long.parseLong(m.group(1));
  }

  @Test
  void anAnswerAsAStreamArrives() throws Exception {
    String line = run("stream-answer");
    assertThat(line).as(line).startsWith("answered 200 " + (1 << 20) + " in ").doesNotContain("error:");
    assertThat(after(line, "in")).as(line).isLessThan(5_000); // the Time limit
  }

  @Test
  void aBodyFromTheStreamInputArrivesAndItsAnswerComesBack() throws Exception {
    String line = run("stream-body");
    assertThat(line).as(line).startsWith("answered 200 whole in ").doesNotContain("error:");
    assertThat(after(line, "in")).as(line).isLessThan(5_000);
  }

  @Test
  void aBodyFromTheStreamInputWithTheAnswerAsAStreamArrives() throws Exception {
    String line = run("stream-body-stream");
    assertThat(line).as(line).startsWith("answered 200 whole in ").doesNotContain("error:");
    assertThat(after(line, "in")).as(line).isLessThan(5_000);
  }

  @Test
  void aPeerThatStartsNoAnswerEndsInTheSameWordsAtTheTimeLimit() throws Exception {
    String line = run("no-start");
    // the words before the number only: how the number is said is to change
    assertThat(line).as(line).startsWith("error in ").contains(": The call took longer than ");
    assertThat(after(line, "error in")).as(line).isBetween(900L, 4_000L);
  }

  @Test
  void aDnsLookupGetsItsAnswerAndTheResolverIsGivenBack() throws Exception {
    String line = run("dns");
    assertThat(line).as(line).startsWith("answered in ").contains("192.0.2.1").endsWith("; resolver given back");
    assertThat(after(line, "answered in")).as(line).isLessThan(30_000); // past its Time limit it says so instead
  }

  @Test
  void aNameServerThatNeverAnswersEndsInWordsAtTheTimeLimit() throws Exception {
    String line = run("dns-silent");
    assertThat(line)
        .as(line)
        .startsWith("error in ")
        .contains("No name server answered: ")
        .contains(": no answer in time")
        .endsWith("; resolver given back");
    // dnsjava's own limit of 1 s, not the backstop 2 s after it
    assertThat(after(line, "error in")).as(line).isBetween(900L, 2_500L);
  }

  @Test
  void aStopWhileAPeerIsSlowToStartItsAnswerDoesNotWaitForIt() throws Exception {
    String line = run("stop");
    assertThat(line).as(line).startsWith("stopped in ");
    assertThat(after(line, "stopped in")).as(line).isLessThan(5_000);
  }
}
