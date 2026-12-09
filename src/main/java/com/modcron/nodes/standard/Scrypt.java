// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.security.GeneralSecurityException;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * scrypt, as RFC 7914 defines it: PBKDF2-HMAC-SHA256 around ROMix with Salsa20/8 (the JDK has no
 * scrypt). Its memory is 128 · r · N bytes, held in one array while it runs: the caller asks the
 * server's working memory for {@link #memory} first.
 */
final class Scrypt {
  private Scrypt() {}

  /** The size of scrypt's array V, 128 · r · N bytes: what people know it by ("256 MiB"). */
  static long arrayBytes(long n, int r) {
    return 128L * r * n;
  }

  /** The bytes scrypt holds while it runs with these parameters (the array V, and a little). */
  static long memory(long n, int r) {
    return 128L * r * n + 256L * r + 1024;
  }

  /**
   * The derived key.
   *
   * @param n the CPU and memory cost, a power of two above 1
   * @param r the block size
   * @param p the parallelisation
   */
  static byte[] derive(byte[] passphrase, byte[] salt, int n, int r, int p, int length) {
    if (n < 2 || (n & (n - 1)) != 0) throw new IllegalArgumentException("N must be a power of two above 1");
    if (r < 1 || p < 1 || (long) r * p >= 1 << 30) throw new IllegalArgumentException("r and p are out of range");
    if ((long) 128 * r * n > Integer.MAX_VALUE - 64) throw new IllegalArgumentException("N and r are too large");
    Mac mac = hmac(passphrase);
    int blockBytes = 128 * r;
    byte[] b = pbkdf2(mac, salt, (long) p * blockBytes);
    int words = 32 * r;
    int[] x = new int[words];
    int[] v = new int[words * n];
    int[] t = new int[words];
    int[] scratch = new int[16];
    for (int i = 0; i < p; i++) {
      int off = i * blockBytes;
      for (int k = 0; k < words; k++) x[k] = le32(b, off + 4 * k);
      roMix(x, v, t, scratch, n, r);
      for (int k = 0; k < words; k++) put32(b, off + 4 * k, x[k]);
    }
    return pbkdf2(mac, b, length);
  }

  /** RFC 7914 section 5: ROMix, in place on {@code x}. */
  private static void roMix(int[] x, int[] v, int[] t, int[] scratch, int n, int r) {
    int words = 32 * r;
    for (int i = 0; i < n; i++) {
      System.arraycopy(x, 0, v, i * words, words);
      blockMix(x, t, scratch, r);
    }
    for (int i = 0; i < n; i++) {
      int j = x[(2 * r - 1) * 16] & (n - 1); // Integerify: the first word of the last block
      int base = j * words;
      for (int k = 0; k < words; k++) x[k] ^= v[base + k];
      blockMix(x, t, scratch, r);
    }
  }

  /** RFC 7914 section 4: BlockMix with Salsa20/8, in place on {@code b}. */
  private static void blockMix(int[] b, int[] y, int[] x, int r) {
    System.arraycopy(b, (2 * r - 1) * 16, x, 0, 16);
    for (int i = 0; i < 2 * r; i++) {
      for (int k = 0; k < 16; k++) x[k] ^= b[i * 16 + k];
      salsa8(x);
      // even blocks go to the first half, odd ones to the second
      int to = (i % 2 == 0 ? i / 2 : r + i / 2) * 16;
      System.arraycopy(x, 0, y, to, 16);
    }
    System.arraycopy(y, 0, b, 0, 32 * r);
  }

  /** Salsa20/8 core, in place. */
  private static void salsa8(int[] b) {
    int x0 = b[0], x1 = b[1], x2 = b[2], x3 = b[3], x4 = b[4], x5 = b[5], x6 = b[6], x7 = b[7];
    int x8 = b[8], x9 = b[9], x10 = b[10], x11 = b[11], x12 = b[12], x13 = b[13], x14 = b[14], x15 = b[15];
    for (int i = 0; i < 8; i += 2) {
      x4 ^= Integer.rotateLeft(x0 + x12, 7);
      x8 ^= Integer.rotateLeft(x4 + x0, 9);
      x12 ^= Integer.rotateLeft(x8 + x4, 13);
      x0 ^= Integer.rotateLeft(x12 + x8, 18);
      x9 ^= Integer.rotateLeft(x5 + x1, 7);
      x13 ^= Integer.rotateLeft(x9 + x5, 9);
      x1 ^= Integer.rotateLeft(x13 + x9, 13);
      x5 ^= Integer.rotateLeft(x1 + x13, 18);
      x14 ^= Integer.rotateLeft(x10 + x6, 7);
      x2 ^= Integer.rotateLeft(x14 + x10, 9);
      x6 ^= Integer.rotateLeft(x2 + x14, 13);
      x10 ^= Integer.rotateLeft(x6 + x2, 18);
      x3 ^= Integer.rotateLeft(x15 + x11, 7);
      x7 ^= Integer.rotateLeft(x3 + x15, 9);
      x11 ^= Integer.rotateLeft(x7 + x3, 13);
      x15 ^= Integer.rotateLeft(x11 + x7, 18);
      x1 ^= Integer.rotateLeft(x0 + x3, 7);
      x2 ^= Integer.rotateLeft(x1 + x0, 9);
      x3 ^= Integer.rotateLeft(x2 + x1, 13);
      x0 ^= Integer.rotateLeft(x3 + x2, 18);
      x6 ^= Integer.rotateLeft(x5 + x4, 7);
      x7 ^= Integer.rotateLeft(x6 + x5, 9);
      x4 ^= Integer.rotateLeft(x7 + x6, 13);
      x5 ^= Integer.rotateLeft(x4 + x7, 18);
      x11 ^= Integer.rotateLeft(x10 + x9, 7);
      x8 ^= Integer.rotateLeft(x11 + x10, 9);
      x9 ^= Integer.rotateLeft(x8 + x11, 13);
      x10 ^= Integer.rotateLeft(x9 + x8, 18);
      x12 ^= Integer.rotateLeft(x15 + x14, 7);
      x13 ^= Integer.rotateLeft(x12 + x15, 9);
      x14 ^= Integer.rotateLeft(x13 + x12, 13);
      x15 ^= Integer.rotateLeft(x14 + x13, 18);
    }
    b[0] += x0; b[1] += x1; b[2] += x2; b[3] += x3; b[4] += x4; b[5] += x5; b[6] += x6; b[7] += x7;
    b[8] += x8; b[9] += x9; b[10] += x10; b[11] += x11; b[12] += x12; b[13] += x13; b[14] += x14; b[15] += x15;
  }

  /** PBKDF2-HMAC-SHA256 with one iteration (all scrypt uses), RFC 8018 section 5.2. */
  static byte[] pbkdf2(Mac mac, byte[] salt, long length) {
    byte[] out = new byte[Math.toIntExact(length)];
    byte[] counter = new byte[4];
    for (int block = 1, at = 0; at < out.length; block++, at += 32) {
      put32be(counter, block);
      mac.update(salt);
      byte[] u = mac.doFinal(counter);
      System.arraycopy(u, 0, out, at, Math.min(32, out.length - at));
    }
    return out;
  }

  static Mac hmac(byte[] key) {
    try {
      Mac mac = Mac.getInstance("HmacSHA256");
      // an empty key is allowed by HMAC; the JDK's key spec is not, so it stands as one zero byte,
      // which HMAC pads to the same block
      mac.init(new SecretKeySpec(key.length == 0 ? new byte[1] : key, "HmacSHA256"));
      return mac;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("HMAC-SHA256 is missing from this Java", e);
    }
  }

  private static int le32(byte[] b, int i) {
    return (b[i] & 0xff) | (b[i + 1] & 0xff) << 8 | (b[i + 2] & 0xff) << 16 | (b[i + 3] & 0xff) << 24;
  }

  private static void put32(byte[] b, int i, int v) {
    b[i] = (byte) v;
    b[i + 1] = (byte) (v >>> 8);
    b[i + 2] = (byte) (v >>> 16);
    b[i + 3] = (byte) (v >>> 24);
  }

  private static void put32be(byte[] b, int v) {
    b[0] = (byte) (v >>> 24);
    b[1] = (byte) (v >>> 16);
    b[2] = (byte) (v >>> 8);
    b[3] = (byte) v;
  }
}
