// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * MQTT In's UTF-8 check, made without a copy, says exactly what the JDK's strict decoder says, and
 * the text it then makes is the decoder's.
 */
class MqttUtf8Test {
  static String strict(byte[] b) {
    try {
      return StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(b))
          .toString();
    } catch (CharacterCodingException e) {
      return null;
    }
  }

  static void same(byte[] b) {
    assertThat(MqttIn.utf8(b)).as(java.util.HexFormat.of().formatHex(b)).isEqualTo(strict(b));
  }

  @Test
  void edgeCasesAgreeWithTheStrictDecoder() {
    int[][] cases = {
      {}, {0x41}, {0x7F}, {0x80}, {0xC0, 0x80}, {0xC1, 0xBF}, {0xC2, 0x80}, {0xDF, 0xBF},
      {0xE0, 0x80, 0x80}, {0xE0, 0xA0, 0x80}, {0xED, 0x9F, 0xBF}, {0xED, 0xA0, 0x80},
      {0xEF, 0xBF, 0xBF}, {0xF0, 0x8F, 0xBF, 0xBF}, {0xF0, 0x90, 0x80, 0x80}, {0xF4, 0x8F, 0xBF, 0xBF},
      {0xF4, 0x90, 0x80, 0x80}, {0xF5, 0x80, 0x80, 0x80}, {0xFF}, {0xE2, 0x82}, {0xF0, 0x9F, 0x98},
      {0x41, 0xC3}, {0xC3, 0x41}, {0xE2, 0x28, 0xA1}, {0xEF, 0xBB, 0xBF, 0x41}
    };
    for (int[] c : cases) {
      byte[] b = new byte[c.length];
      for (int i = 0; i < c.length; i++) b[i] = (byte) c[i];
      same(b);
    }
  }

  @Test
  void randomBytesAndRandomTextAgreeWithTheStrictDecoder() {
    Random r = new Random(845);
    for (int round = 0; round < 20_000; round++) {
      byte[] b = new byte[r.nextInt(12)];
      r.nextBytes(b);
      same(b);
      StringBuilder t = new StringBuilder();
      for (int i = 0; i < 6; i++) t.appendCodePoint(r.nextInt(0x110000) & 0x10FFFF);
      byte[] u = t.toString().getBytes(StandardCharsets.UTF_8);
      same(u);
    }
  }
}
