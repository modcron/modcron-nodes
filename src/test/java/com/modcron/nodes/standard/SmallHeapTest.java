// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The CSV, File Read, XML, YAML and HTML Extract nodes at the smallest heap a server is supported with (128 MB): two nodes of
 * the type at once, with their default settings, each given a valid document at (and below) the
 * size limit of 16 MiB. Each is read or refused in words; the JVM never runs out of memory.
 */
class SmallHeapTest {
  /** Runs two parses at once in a JVM with 128 MB; returns what each printed. */
  static List<String> run(String kind, long bytes) throws Exception {
    return run(kind, bytes, 128);
  }

  static List<String> run(String kind, long bytes, int heapMib) throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    Process p =
        new ProcessBuilder(
                List.of(
                    java,
                    "-Xmx" + heapMib + "m",
                    "-XX:+UseSerialGC",
                    "-XX:TrimNativeHeapInterval=5000",
                    "-XX:+ExitOnOutOfMemoryError",
                    "--enable-native-access=ALL-UNNAMED",
                    "-cp",
                    System.getProperty("java.class.path"),
                    SmallHeapMain.class.getName(),
                    kind,
                    String.valueOf(bytes),
                    String.valueOf(heapMib)))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).as("finished").isTrue();
    assertThat(p.exitValue())
        .as(kind + " " + bytes + " bytes, two at once, at " + heapMib + " MB: exit code; output:\n" + out)
        .isZero();
    assertThat(out).contains(kind.contains("alone") && !kind.endsWith("-twice") ? "answers: 1" : "answers: 2");
    List<String> lines =
        out.lines().filter(l -> l.equals("read") || l.startsWith("refused: ")).toList();
    assertThat(lines).as(out).hasSize(kind.contains("alone") && !kind.endsWith("-twice") ? 1 : 2);
    System.out.println("SMALLHEAP " + kind + " " + bytes + ": " + lines);
    return lines;
  }

  /** The default limit of HTML Extract, in bytes. */
  static final long HTML_DEFAULT = HtmlExtract.DEFAULT_MAX_MIB * Sizes.MIB;

  /** One HTML Extract alone at 128 MB: a page of the default limit is read, with all its text in one value and with its lists. */
  @Test
  void htmlExtractAloneAtTheDefaultLimitAt128MbReadsAPage() throws Exception {
    assertThat(run("html-alone-body", HTML_DEFAULT)).containsExactly("read");
    assertThat(run("html-alone", HTML_DEFAULT)).containsExactly("read");
    // an everyday page at the default limit: a few text and href values are read, not refused
    assertThat(run("html-alone-few", HTML_DEFAULT)).containsExactly("read");
    // 60 wrapper divs, each match of div a copy of nearly all of it: refused in words, never an exit
    assertThat(run("html-alone-nested", HTML_DEFAULT).getFirst()).startsWith("refused: ");
  }

  /**
   * A table of rows of about 100 bytes at the default limit, in a server of 128 MB (the page that
   * the old default of 8 MiB could never read): alone it is read; two at once are both read, in
   * turn (the one that cannot have the memory yet waits for the other to give it back), never both
   * refused, and the JVM never exits. The server's share is the real 16 MiB of a heap of 128 MB.
   */
  @Test
  void htmlExtractTablePagesAtTheDefaultLimitAt128MbAreReadAloneAndTwoAtOnceBothRead() throws Exception {
    assertThat(run("html-table-alone", HTML_DEFAULT)).containsExactly("read");
    assertThat(run("html-table", HTML_DEFAULT)).containsExactly("read", "read");
  }

  /**
   * Zip at its defaults: two archives arriving together that each unpack to 8 MiB (two of them
   * past the 16 MiB share, but both inside the inboxes' room at 128 MB) are both unpacked, the
   * second waiting for the first to give its memory back.
   */
  @Test
  void zipTwoAtOnceAtTheDefaultsAt128MbAreBothUnpackedOneWaiting() throws Exception {
    assertThat(run("zip-unzip", 8L << 20)).containsExactly("read", "read");
  }

  /** Two 18 MiB results one after the other, the sink taking the first away: both are unpacked. */
  @Test
  void zipOf18MibTwiceWithTheFirstTakenAwayBothUnpack() throws Exception {
    assertThat(run("zip-unzip-alone-twice", 18L << 20)).containsExactly("read", "read");
  }

  /**
   * An archive that unpacks to 18 MiB (past the share alone) is unpacked when nothing else holds
   * memory. Two of them at once do not fit the inboxes of a 128 MB server with their history: each is
   * unpacked or refused in words naming the inboxes (full, or one closed), never an exit, and at least one is unpacked.
   */
  @Test
  void zipOf18MibIsUnpackedAloneAndTwoAtOnceAreUnpackedOrRefusedInWords() throws Exception {
    assertThat(run("zip-unzip-alone", 18L << 20)).containsExactly("read");
    List<String> two = run("zip-unzip", 18L << 20);
    assertThat(two).contains("read");
    assertThat(two.stream().filter(l -> !l.equals("read")))
        .allSatisfy(
            l ->
                assertThat(l)
                    .startsWith("refused: the server is low on memory and the inbox")
                    .doesNotStartWith("refused: refused:")
                    .containsAnyOf("the inboxes hold all the messages", " is closed"));
  }

  /**
   * A page that no wait could ever give room for (8 MiB of table, about 114 MiB of working memory
   * at 128 MB, with the limit raised to take it) is refused at once, in words, by both: not after
   * the wait of 30 seconds.
   */
  @Test
  void aPageThatCanNeverBeGivenMemoryIsRefusedAtOnceNotAfterTheWait() throws Exception {
    long began = System.nanoTime();
    List<String> two = run("html-table-never", 8L << 20);
    assertThat(java.time.Duration.ofNanos(System.nanoTime() - began)).isLessThan(java.time.Duration.ofSeconds(25));
    assertThat(two).hasSize(2).allSatisfy(l -> assertThat(l).startsWith("refused: ").contains("can ever give"));
  }

  /** A page just past the default limit is refused in words (the size limit), alone and two at once, never an exit. */
  @Test
  void htmlExtractPageOverTheDefaultLimitIsRefusedInWordsAt128Mb() throws Exception {
    for (String kind : new String[] {"html-alone", "html-table-alone", "html", "html-table"})
      for (String line : run(kind, HTML_DEFAULT + (1L << 20)))
        assertThat(line)
            .as(kind)
            .startsWith("refused: ")
            .contains(
                "over the size limit of " + HtmlExtract.DEFAULT_MAX_MIB + " MiB ("
                    + Sizes.count(HTML_DEFAULT) + " bytes)");
  }

  /**
   * Valid input, and values that would each be a copy of nearly all of it (60 wrapper divs, text of
   * every div): the values are counted before they are built, so each is refused in words, never an
   * exit (two at once, one may be refused for the page's tree first). Alone, two at once, and as an attachment (File Read's way). What the server's memory is
   * (the core installed) does not change that.
   */
  @Test
  void htmlExtractNestedValuesAreRefusedInWordsAndNeverAnExitAt128Mb() throws Exception {
    for (String kind : new String[] {"html-alone-nested-text", "html-alone-nested-text-attach", "html-nested-text", "html-nested-text-attach"})
      for (String line : run(kind, HTML_DEFAULT))
        assertThat(line).as(kind).startsWith("refused: ").containsAnyOf("working memory", "values limit");
  }

  /** The one answer that matters: "read" if either of the two nodes read it. */
  static List<String> runAlone(String kind, long bytes) throws Exception {
    List<String> two = run(kind, bytes);
    return List.of(two.stream().filter(l -> l.equals("read")).findFirst().orElse(two.getFirst()));
  }

  static void check(String kind) throws Exception {
    long limit = (16L << 20);
    for (long bytes : new long[] {1 << 20, 4 << 20, limit}) {
      for (String line : run(kind, bytes)) {
        assertThat(line)
            .as(kind + " " + bytes)
            .satisfiesAnyOf(
                l -> assertThat(l).isEqualTo("read"),
                l -> assertThat(l).startsWith("refused: ").containsAnyOf("memory", "bytes"));
      }
    }
  }

  @Test
  void csvTwoAtOnceAtTheSizeLimitAt128MbReadsOrRefusesInWords() throws Exception {
    check("csv");
  }

  @Test
  void fileReadTextAtTheDefaultLimitIsReadByOneOfTwoAt128Mb() throws Exception {
    // a 16 MiB file as text was read at 128 MB before the lease: one of the two still gets it
    List<String> lines = runAlone("file-read-text", 16L << 20);
    assertThat(lines).containsExactly("read");
  }

  @Test
  void fileReadTwoAtOnceAtTheSizeLimitAt128MbReadsOrRefusesInWords() throws Exception {
    check("file-read");
    check("file-read-text");
  }

  @Test
  void xmlTwoAtOnceAtTheSizeLimitAt128MbReadsOrRefusesInWords() throws Exception {
    check("xml");
  }

  @Test
  void yamlTwoAtOnceAtTheSizeLimitAt128MbReadsOrRefusesInWords() throws Exception {
    check("yaml");
  }

  /** At the default size limit (and below it): read, or refused in words naming the working memory. */
  @Test
  void htmlExtractTwoAtOnceAtTheDefaultsAt128MbReadsOrRefusesInWords() throws Exception {
    for (String kind : new String[] {"html", "html-dense", "html-nested"})
    for (long bytes : new long[] {HTML_DEFAULT / 4, HTML_DEFAULT / 2, HTML_DEFAULT}) {
      for (String line : run(kind, bytes)) {
        assertThat(line)
            .as(kind + " " + bytes)
            .satisfiesAnyOf(
                l -> assertThat(l).isEqualTo("read"),
                l -> assertThat(l).startsWith("refused: ").containsAnyOf("working memory", "values limit"));
      }
    }
  }

  /** At 1 GB the same two nodes read 6 MiB: one of them, the other waits for the share and is refused. */
  @Test
  void aSixMiBDocumentIsReadAt1GbByOneOfTwo() throws Exception {
    for (String kind : new String[] {"xml", "yaml"}) {
      List<String> lines = run(kind, 6L << 20, 1024);
      assertThat(lines).as(kind).contains("read");
      assertThat(lines.stream().filter(l -> !l.equals("read"))).allSatisfy(l -> assertThat(l).startsWith("refused: ").contains("working memory"));
    }
  }
}
