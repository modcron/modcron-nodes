// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * What a big array or buffer takes of the heap: under G1 a block of half a region or more is
 * humongous and takes whole regions, so it is asked for at whole regions; under other collectors,
 * and for smaller blocks, at its bytes.
 */
class G1FootprintTest {
  static final long MB = 1L << 20;

  @Test
  void aBlockOfHalfARegionOrMoreTakesWholeRegionsUnderG1() {
    assertThat(G1Footprint.of((long) (1.1 * MB), MB)).isEqualTo(2 * MB);
    assertThat(G1Footprint.of(30 * MB, MB)).isEqualTo(31 * MB);
    assertThat(G1Footprint.of(100 * MB, 2 * MB)).isEqualTo(102 * MB);
    assertThat(G1Footprint.of(MB / 2, MB)).isEqualTo(MB);
  }

  /** G1 judges the whole object, its header included: a block is humongous from half a region less the header. */
  @Test
  void aBlockIsHumongousFromHalfARegionWithItsHeader() {
    assertThat(G1Footprint.humongousFrom(MB)).isEqualTo(MB / 2 - G1Footprint.HEADER);
    assertThat(G1Footprint.of(MB / 2 - G1Footprint.HEADER, MB)).isEqualTo(MB);
    assertThat(G1Footprint.of(MB / 2 - G1Footprint.HEADER - 1, MB)).isEqualTo(MB / 2 - G1Footprint.HEADER - 1);
  }

  @Test
  void aSmallerBlockAndAnyBlockWithoutG1TakeTheirBytes() {
    assertThat(G1Footprint.of(MB / 2 - 1024, MB)).isEqualTo(MB / 2 - 1024);
    assertThat(G1Footprint.of((long) (1.1 * MB), 0)).isEqualTo((long) (1.1 * MB));
  }

  @Test
  void theRegionIsReadFromThisJvm() {
    long region = G1Footprint.REGION;
    if (G1Footprint.g1()) {
      assertThat(region).isPositive();
      assertThat(Long.bitCount(region)).isEqualTo(1);
    } else {
      assertThat(region).isZero();
    }
  }
}
