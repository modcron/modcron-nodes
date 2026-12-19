// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Sizes in a node's sentences read as the server's: KB, MB and GB, never KiB or MiB; under 1 KB the exact bytes. */
class SizesTest {
  @Test
  void wordsReadAsTheServersSizes() {
    assertThat(Sizes.words(0)).isEqualTo("0 bytes");
    assertThat(Sizes.words(1)).isEqualTo("1 byte");
    assertThat(Sizes.words(12)).isEqualTo("12 bytes");
    assertThat(Sizes.words(1023)).isEqualTo("1023 bytes");
    assertThat(Sizes.words(1024)).isEqualTo("1 KB");
    assertThat(Sizes.words(100 * 1024)).isEqualTo("100 KB");
    assertThat(Sizes.words(2 * Sizes.MIB)).isEqualTo("2.0 MB");
    assertThat(Sizes.words(3_250_000)).isEqualTo("3.1 MB");
    assertThat(Sizes.words(48 * Sizes.MIB)).isEqualTo("48 MB");
    assertThat(Sizes.words(Sizes.GIB + Sizes.GIB / 2)).isEqualTo("1.5 GB");
  }

  @Test
  void durationsAreSaidInTheRightNumber() {
    assertThat(Sizes.seconds(1)).isEqualTo("1 second");
    assertThat(Sizes.seconds(0)).isEqualTo("0 seconds");
    assertThat(Sizes.seconds(30)).isEqualTo("30 seconds");
    assertThat(Sizes.seconds(1500)).isEqualTo("1,500 seconds");
    assertThat(Sizes.minutes(1)).isEqualTo("1 minute");
    assertThat(Sizes.minutes(5)).isEqualTo("5 minutes");
  }
}
