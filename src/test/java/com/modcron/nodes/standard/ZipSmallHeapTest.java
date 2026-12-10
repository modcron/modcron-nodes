// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The node at its defaults on the smallest heap (-Xmx128m, the JVM exiting on running out of
 * memory): every case ends in a result or a refusal in words about memory, never an exit.
 */
class ZipSmallHeapTest {
  /** Lines the forked JVM printed; fails when it did not end well. */
  static List<String> run(int heapMib, String mode) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        List.of(
            java,
            "-Xmx" + heapMib + "m",
            "-XX:+UseSerialGC",
            "-XX:TrimNativeHeapInterval=5000",
            "-XX:+ExitOnOutOfMemoryError",
            "-cp",
            System.getProperty("java.class.path"),
            ZipSmallHeapMain.class.getName(),
            mode);
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).isTrue();
    List<String> lines = new ArrayList<>();
    out.lines().filter(l -> l.startsWith("unpacked") || l.startsWith("refused") || l.startsWith("two") || l.startsWith("out of memory")).forEach(lines::add);
    assertThat(lines).as(mode + " at -Xmx" + heapMib + "m, exit " + p.exitValue() + ": " + out).isNotEmpty();
    assertThat(lines).as(mode).noneMatch(l -> l.startsWith("out of memory"));
    return lines;
  }

  /** A result, or words about memory. */
  static void resultOrWords(String line) {
    if (line.startsWith("unpacked")) return;
    assertThat(line).startsWith("refused: ").containsIgnoringCase("memory");
  }

  @Test
  void oneUnzipAtTheDefaultsIsAResultOrWords() throws Exception {
    resultOrWords(run(128, "unzip").getFirst());
  }

  @Test
  void twoUnzipsAtOnceAtTheDefaultsAreResultsOrWords() throws Exception {
    List<String> lines = run(128, "unzip-two");
    assertThat(lines.getFirst()).startsWith("two ");
    lines.stream().skip(1).forEach(ZipSmallHeapTest::resultOrWords);
    assertThat(lines).hasSize(3);
  }

  /** The node alone on the server is never refused for memory it holds itself (the alone rule). */
  @Test
  void oneNodeAloneUnpacksA16MibEntryAndPacks8MibAt128m() throws Exception {
    assertThat(run(128, "unzip-16").getFirst()).isEqualTo("unpacked [big.bin]");
    assertThat(run(128, "zip-8").getFirst()).isEqualTo("unpacked [archive.zip]");
  }

  @Test
  void packingAnAttachmentThatDoesNotPackIsAResultOrWords() throws Exception {
    resultOrWords(run(128, "zip").getFirst());
    resultOrWords(run(128, "gzip").getFirst());
  }

  @Test
  void unpackingAGzipAtTheDefaultsIsAResultOrWords() throws Exception {
    resultOrWords(run(128, "gunzip").getFirst());
  }

  @Test
  void aHeapWithRoomReadsTheSameZip() throws Exception {
    assertThat(run(512, "unzip").getFirst()).isEqualTo("unpacked [big.bin]");
  }

  @Test
  void aNameInAnErrorIsCutAndItsControlCharactersEscaped() {
    String longName = "a".repeat(5000);
    assertThat(Unpacking.shown(longName)).isEqualTo("a".repeat(200) + "…");
    assertThat(Unpacking.shown("x\ny\u0001z\u007f")).isEqualTo("x\\u000ay\\u0001z\\u007f");
    assertThat(Unpacking.shown("plain/name.txt")).isEqualTo("plain/name.txt");
  }
}
