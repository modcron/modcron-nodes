// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * CSV parse, all rows in one message, on the smallest server (a JVM of 128 MB with the image's
 * collector, the smallest server's shares): an attachment of rows of ten four-letter fields, of
 * the size given in MB. A result or words, never an exit; 0.5 MB, the size the help states
 * for the smallest server once it has run a while, is a result even when its reservation grows.
 * Run by {@link TransformSmallHeapMain}.
 */
class CsvSmallHeapTest {
  @Test
  void allRowsOfHalfAMbIsAResultEvenWhenItsReservationGrows() throws Exception {
    TransformSmallHeapTest.allResults(TransformSmallHeapTest.run("csv-all", "0.5"));
    assertThat(TransformSmallHeapTest.lastOut).contains("result: list of ");
  }

  @Test
  void allRowsOfALargerFileIsAResultOrWords() throws Exception {
    // 1 MB: a result before the help followed a server that has run a while; refused there
    TransformSmallHeapTest.run("csv-all", "1");
    TransformSmallHeapTest.run("csv-all", "1.5");
    TransformSmallHeapTest.run("csv-all", "3");
    TransformSmallHeapTest.run("csv-all", "1", "2");
  }
}
