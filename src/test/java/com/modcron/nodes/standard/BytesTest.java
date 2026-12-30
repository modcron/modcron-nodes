// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class BytesTest {
  @Test
  void aKnownSizeIsReadIntoOneArray() throws IOException {
    Set<byte[]> filled = new HashSet<>();
    var in =
        new FilterInputStream(new ByteArrayInputStream(new byte[100_000])) {
          @Override
          public int read(byte[] b, int off, int len) throws IOException {
            filled.add(b);
            return super.read(b, off, len);
          }
        };
    byte[] got = Bytes.upTo(in, 100_000, 1 << 20);
    assertThat(filled).containsExactly(got);
  }

  @Test
  void aSourceThatDiffersFromItsSizeIsReadAsItIs() throws IOException {
    byte[] data = {1, 2, 3, 4, 5};
    for (long said : new long[] {-1, 0, 3, 5, 9, 99}) {
      assertThat(Bytes.upTo(new ByteArrayInputStream(data), said, 10)).as("said " + said).isEqualTo(data);
      assertThat(Bytes.upTo(new ByteArrayInputStream(data), said, 4))
          .as("said " + said + ", most 4")
          .isEqualTo(Arrays.copyOf(data, 4));
    }
  }
}
