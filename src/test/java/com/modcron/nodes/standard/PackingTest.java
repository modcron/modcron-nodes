// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;

/** {@link Packing}: the same bytes whichever way they are made, and one copy where it matters. */
class PackingTest {
  private static byte[] random(int n) {
    byte[] b = new byte[n];
    new Random(11).nextBytes(b);
    return b;
  }

  private static Packing.Writer gzip(byte[] data, AtomicInteger passes) {
    return out -> {
      passes.incrementAndGet();
      try (GZIPOutputStream z = new GZIPOutputStream(out)) {
        z.write(data);
      }
    };
  }

  @Test
  void aSmallResultIsMadeInOnePassAndAskedForTwiceOverAtTheLeast() throws Exception {
    byte[] data = random(100_000);
    AtomicInteger passes = new AtomicInteger();
    byte[] packed = Packing.pack(Zip.packedBound(data.length, 1), gzip(data, passes));
    assertThat(passes).hasValue(1);
    assertThat(Packing.copies(Zip.packedBound(data.length, 1))).isEqualTo(2);
    assertThat(new GZIPInputStream(new java.io.ByteArrayInputStream(packed)).readAllBytes()).isEqualTo(data);
  }

  @Test
  void aLargeResultIsMadeInTwoPassesIntoAnArrayOfExactlyItsSizeAndIsTheSameBytes() throws Exception {
    byte[] data = random((int) Packing.TWO_PASSES_FROM + 123_456);
    long bound = Zip.packedBound(data.length, 1);
    assertThat(Packing.copies(bound)).isEqualTo(1);
    AtomicInteger passes = new AtomicInteger();
    byte[] packed = Packing.pack(bound, gzip(data, passes));
    assertThat(passes).hasValue(2);
    assertThat(packed.length).isLessThanOrEqualTo((int) bound);
    java.io.ByteArrayOutputStream once = new java.io.ByteArrayOutputStream();
    gzip(data, new AtomicInteger()).write(once);
    assertThat(packed).isEqualTo(once.toByteArray());
  }

  @Test
  void packingThatGivesAnotherSizeTheSecondTimeIsAnErrorNotACorruptResult() {
    AtomicInteger pass = new AtomicInteger();
    Packing.Writer odd =
        (OutputStream out) -> out.write(new byte[pass.incrementAndGet() == 1 ? 10 : 11]);
    assertThatThrownBy(() -> Packing.pack(Packing.TWO_PASSES_FROM + 1, odd))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("different sizes");
    pass.set(0);
    Packing.Writer short2 =
        (OutputStream out) -> out.write(new byte[pass.incrementAndGet() == 1 ? 11 : 10]);
    assertThatThrownBy(() -> Packing.pack(Packing.TWO_PASSES_FROM + 1, short2))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("different sizes");
  }
}
