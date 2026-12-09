// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.ByteArrayOutputStream;
import java.util.Locale;

/**
 * Bech32 (BIP 173), as age writes its keys: {@code age1…} public keys and {@code
 * AGE-SECRET-KEY-1…} secret keys. Without BIP 173's 90-character limit, as age has none.
 */
final class Bech32 {
  private Bech32() {}

  private static final String CHARSET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l";
  private static final int[] GEN = {0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3};

  /** What a Bech32 text holds. */
  record Decoded(String hrp, byte[] data) {}

  /** Thrown, with words, for a text that is not Bech32. */
  static final class Invalid extends Exception {
    private static final long serialVersionUID = 1L;

    Invalid(String words) {
      super(words);
    }
  }

  static String encode(String hrp, byte[] data) {
    byte[] values = convert(data, 8, 5, true);
    byte[] checksum = checksum(hrp, values);
    StringBuilder b = new StringBuilder(hrp).append('1');
    for (byte v : values) b.append(CHARSET.charAt(v));
    for (byte v : checksum) b.append(CHARSET.charAt(v));
    return b.toString();
  }

  static Decoded decode(String text) throws Invalid {
    boolean lower = false, upper = false;
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c < 33 || c > 126) throw new Invalid("it has a character a key cannot have");
      if (c >= 'a' && c <= 'z') lower = true;
      if (c >= 'A' && c <= 'Z') upper = true;
    }
    if (lower && upper) throw new Invalid("it mixes upper and lower case");
    String s = text.toLowerCase(Locale.ROOT);
    int sep = s.lastIndexOf('1');
    if (sep < 1 || sep + 7 > s.length()) throw new Invalid("it is not of the form name1data");
    String hrp = s.substring(0, sep);
    byte[] values = new byte[s.length() - sep - 1];
    for (int i = 0; i < values.length; i++) {
      int v = CHARSET.indexOf(s.charAt(sep + 1 + i));
      if (v < 0) throw new Invalid("it has a character a key cannot have");
      values[i] = (byte) v;
    }
    if (polymod(expand(hrp), values) != 1) throw new Invalid("its checksum does not match: a character is wrong or missing");
    byte[] data = java.util.Arrays.copyOf(values, values.length - 6);
    byte[] bytes = convert(data, 5, 8, false);
    if (bytes == null) throw new Invalid("its data is not whole bytes");
    return new Decoded(hrp, bytes);
  }

  private static byte[] checksum(String hrp, byte[] values) {
    byte[] e = expand(hrp);
    byte[] all = new byte[values.length + 6];
    System.arraycopy(values, 0, all, 0, values.length);
    int mod = polymod(e, all) ^ 1;
    byte[] out = new byte[6];
    for (int i = 0; i < 6; i++) out[i] = (byte) ((mod >>> (5 * (5 - i))) & 31);
    return out;
  }

  private static byte[] expand(String hrp) {
    byte[] out = new byte[hrp.length() * 2 + 1];
    for (int i = 0; i < hrp.length(); i++) {
      out[i] = (byte) (hrp.charAt(i) >> 5);
      out[i + hrp.length() + 1] = (byte) (hrp.charAt(i) & 31);
    }
    return out;
  }

  private static int polymod(byte[] a, byte[] b) {
    int chk = 1;
    for (byte[] part : new byte[][] {a, b})
      for (byte v : part) {
        int top = chk >>> 25;
        chk = ((chk & 0x1ffffff) << 5) ^ v;
        for (int i = 0; i < 5; i++) if (((top >>> i) & 1) != 0) chk ^= GEN[i];
      }
    return chk;
  }

  /** Regroups bits; null when the padding is not zero or too long (decoding). */
  private static byte[] convert(byte[] in, int from, int to, boolean pad) {
    int acc = 0, bits = 0, max = (1 << to) - 1;
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (byte b : in) {
      acc = (acc << from) | (b & 0xff);
      bits += from;
      while (bits >= to) {
        bits -= to;
        out.write((acc >>> bits) & max);
      }
    }
    if (pad) {
      if (bits > 0) out.write((acc << (to - bits)) & max);
    } else if (bits >= from || ((acc << (to - bits)) & max) != 0) {
      return null;
    }
    return out.toByteArray();
  }
}
