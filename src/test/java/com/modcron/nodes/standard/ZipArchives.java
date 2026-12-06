// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.zip.Deflater;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/** Small archives for the Zip tests, made with the JDK's own writers. */
final class ZipArchives {
  private ZipArchives() {}

  /** A zip of the entries, in order, at the default level. */
  static byte[] zip(Map<String, byte[]> entries) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (ZipOutputStream z = new ZipOutputStream(out)) {
      for (var e : entries.entrySet()) {
        z.putNextEntry(new ZipEntry(e.getKey()));
        z.write(e.getValue());
        z.closeEntry();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out.toByteArray();
  }

  static byte[] zip(String name, byte[] content) {
    return zip(new LinkedHashMap<>(Map.of(name, content)));
  }

  static byte[] zipOfText(String... nameAndText) {
    Map<String, byte[]> m = new LinkedHashMap<>();
    for (int i = 0; i < nameAndText.length; i += 2)
      m.put(nameAndText[i], nameAndText[i + 1].getBytes(StandardCharsets.UTF_8));
    return zip(m);
  }

  static byte[] gzip(byte[]... members) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try {
      for (byte[] m : members) {
        try (GZIPOutputStream g = new GZIPOutputStream(out)) {
          g.write(m);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out.toByteArray();
  }

  /**
   * Plain data that packs to roughly a seventieth of its size: pieces of one random block, each
   * with one changed byte, so it is well under the 100:1 limit and an archive of it stays small
   * (about 1 MiB for 64 MiB).
   */
  static byte[] plain(long size) {
    final int step = 250;
    byte[] block = new byte[30_000];
    new Random(1).nextBytes(block);
    Random changed = new Random(2);
    byte[] out = new byte[Math.toIntExact(size)];
    int i = 0;
    for (int at = 0; at < out.length; at += step, i++) {
      int k = Math.min(step, out.length - at);
      System.arraycopy(block, (i * step) % (block.length - step), out, at, k);
      out[at + k - 1] = (byte) changed.nextInt();
    }
    return out;
  }

  /** The size a run of zero bytes packs to at the default level, as a zip entry stores it. */
  static int packedZeros(int size) {
    Deflater d = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
    d.setInput(new byte[size]);
    d.finish();
    byte[] buf = new byte[size + 64];
    int n = 0;
    while (!d.finished()) n += d.deflate(buf);
    d.end();
    return n;
  }
}
