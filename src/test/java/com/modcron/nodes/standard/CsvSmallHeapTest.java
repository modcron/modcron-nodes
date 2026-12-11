// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * CSV parse, all rows in one message, on the smallest server (a JVM of 128 MB with the image's
 * collector, the smallest server's shares): an attachment of rows of ten four-letter fields, of
 * the size given in MiB. A result or words, never an exit; 1 MiB, a result before the server
 * counted what a growing reservation already holds, is a result again. Run by {@link
 * TransformSmallHeapMain}.
 */
class CsvSmallHeapTest {
  @Test
  void allRowsOfOneMibIsAResultEvenWhenItsReservationGrows() throws Exception {
    TransformSmallHeapTest.allResults(TransformSmallHeapTest.run("csv-all", "1"));
    assertThat(TransformSmallHeapTest.lastOut).contains("result: list of ");
  }

  @Test
  void allRowsOfALargerFileIsAResultOrWords() throws Exception {
    TransformSmallHeapTest.run("csv-all", "1.5");
    TransformSmallHeapTest.run("csv-all", "3");
    TransformSmallHeapTest.run("csv-all", "1", "2");
  }
}
