// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/** scrypt against the test vectors of RFC 7914, section 12. */
class ScryptTest {
  static String scrypt(String p, String s, int n, int r, int par) {
    return HexFormat.of()
        .formatHex(
            Scrypt.derive(p.getBytes(StandardCharsets.UTF_8), s.getBytes(StandardCharsets.UTF_8), n, r, par, 64));
  }

  @Test
  void rfc7914Vector1() {
    assertThat(scrypt("", "", 16, 1, 1))
        .isEqualTo(
            "77d6576238657b203b19ca42c18a0497f16b4844e3074ae8dfdffa3fede21442"
                + "fcd0069ded0948f8326a753a0fc81f17e8d3e0fb2e0d3628cf35e20c38d18906");
  }

  @Test
  void rfc7914Vector2() {
    assertThat(scrypt("password", "NaCl", 1024, 8, 16))
        .isEqualTo(
            "fdbabe1c9d3472007856e7190d01e9fe7c6ad7cbc8237830e77376634b373162"
                + "2eaf30d92e22a3886ff109279d9830dac727afb94a83ee6d8360cbdfa2cc0640");
  }

  @Test
  void rfc7914Vector3() {
    assertThat(scrypt("pleaseletmein", "SodiumChloride", 16384, 8, 1))
        .isEqualTo(
            "7023bdcb3afd7348461c06cd81fd38ebfda8fbba904f8e3ea9b543f6545da1f2"
                + "d5432955613f0fcf62d49705242a9af9e61e85dc0d651e40dfcf017b45575887");
  }

  /** N = 2^20: a GiB of memory, as the RFC's last vector asks. */
  @Test
  void rfc7914Vector4() {
    assertThat(scrypt("pleaseletmein", "SodiumChloride", 1 << 20, 8, 1))
        .isEqualTo(
            "2101cb9b6a511aaeaddbbe09cf70f881ec568d574a2ffd4dabe5ee9820adaa47"
                + "8e56fd8f4ba5d09ffa1c6d927c40f4c337304049e8a952fbcbf45c6fa77a41a4");
  }

  @Test
  void theMemoryItHoldsIs128TimesRTimesN() {
    assertThat(Scrypt.memory(1 << 18, 8)).isBetween(256L << 20, (256L << 20) + 4096);
    assertThat(Scrypt.memory(1 << 15, 8)).isBetween(32L << 20, (32L << 20) + 4096);
  }

  @Test
  void anNThatIsNotAPowerOfTwoIsRefused() {
    assertThatThrownBy(() -> Scrypt.derive(new byte[0], new byte[0], 1000, 8, 1, 32))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
