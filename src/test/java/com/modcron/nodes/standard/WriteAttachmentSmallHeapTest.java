// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * XML and YAML writing a value out as an attachment at the smallest heap a server is supported
 * with (128 MB): the written bytes are counted in working memory before they are made and become
 * the attachment without a copy, so a large value is written or refused in words, never an exit.
 * Each runs in a JVM of its own with the heap, collector and options of the server image ({@link
 * SmallHeapMain} checks them with {@code ServerJvm.requireImageCollector()}).
 */
class WriteAttachmentSmallHeapTest {
  /**
   * Two nodes at once, each writing a value of 20 MiB of text: the written text, its bytes and the
   * copy made of them as an attachment ended the server here before they were counted.
   */
  @Test
  void twoXmlWritesOfTwentyMibAtOnceAt128MbAreWrittenOrRefusedInWords() throws Exception {
    assertThat(SmallHeapTest.run("xml-write", 20L << 20)).allMatch(WriteAttachmentSmallHeapTest::ok);
  }

  @Test
  void twoYamlWritesOfTwentyMibAtOnceAt128MbAreWrittenOrRefusedInWords() throws Exception {
    assertThat(SmallHeapTest.run("yaml-write", 20L << 20)).allMatch(WriteAttachmentSmallHeapTest::ok);
  }

  /** One node alone, a value of 4 MiB: written. */
  @Test
  void oneXmlWriteOfFourMibAt128MbIsWritten() throws Exception {
    assertThat(SmallHeapTest.run("xml-write-alone", 4L << 20)).containsExactly("read");
  }

  @Test
  void oneYamlWriteOfFourMibAt128MbIsWritten() throws Exception {
    assertThat(SmallHeapTest.run("yaml-write-alone", 4L << 20)).containsExactly("read");
  }

  static boolean ok(String line) {
    return line.equals("read") || line.startsWith("refused: ");
  }

}
