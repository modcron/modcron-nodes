// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.NodeError;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileSystems;
import java.nio.file.InvalidPathException;
import java.nio.file.PathMatcher;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import java.util.zip.ZipInputStream;

/**
 * Reads zip and gzip data with the limits of the Zip node: entries, size of one entry, size of
 * everything unpacked, and how much one entry may grow against its packed size. A limit that is
 * passed refuses the whole archive, in words, before anything is handed on.
 */
final class Unpacking {
  static final int MAX_ENTRIES = 10_000;
  static final long MAX_ENTRY_BYTES = 64 * Sizes.MIB;
  static final int DEFAULT_TOTAL_MIB = 32;
  static final int MAX_TOTAL_MIB = 256;
  /** An entry may unpack to at most this many times its packed size. */
  static final int MAX_RATIO = 100;
  /** The setting that raises the total, as the error names it. */
  static final String TOTAL_SETTING = "Max unpacked size";

  /** What a packed entry gives, as an attachment made from the bytes unpacked, without a copy. */
  record Entry(String name, long size, Instant modified, com.modcron.node.Attachment attachment) {}

  /** Receives each kept entry as it is read, so only one entry's bytes are held besides the result. */
  interface Sink {
    void accept(Entry entry) throws NodeError;
  }

  private Unpacking() {}

  /** A name for the error output: control characters escaped, long ones cut. */
  static String shown(String name) {
    StringBuilder b = new StringBuilder();
    int i = 0;
    for (; i < name.length() && b.length() < 200; i++) {
      char ch = name.charAt(i);
      if (ch < 0x20 || ch == 0x7f) b.append(String.format("\\u%04x", (int) ch));
      else b.append(ch);
    }
    if (i < name.length()) b.append("…");
    return b.toString();
  }

  /** Counts what is read from the packed data. */
  private static final class Counting extends FilterInputStream {
    long count;

    Counting(InputStream in) {
      super(in);
    }

    @Override
    public int read() throws IOException {
      int b = super.read();
      if (b >= 0) count++;
      return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      int n = super.read(b, off, len);
      if (n > 0) count += n;
      return n;
    }
  }

  /** Why an entry name is not accepted, or null when it is. */
  static String badName(String name) {
    if (name.isEmpty()) return "it has no name";
    if (name.indexOf('\0') >= 0) return "it has a NUL character";
    String n = name.replace('\\', '/');
    if (n.startsWith("/")) return "it is an absolute path";
    if (n.length() >= 2 && n.charAt(1) == ':' && Character.isLetter(n.charAt(0)))
      return "it starts with a drive letter";
    for (String part : n.split("/", -1)) if (part.equals("..")) return "it contains '..'";
    return null;
  }

  private static long u16(byte[] b, int at) {
    return (b[at] & 0xFFL) | (b[at + 1] & 0xFFL) << 8;
  }

  private static long u32(byte[] b, int at) {
    return u16(b, at) | u16(b, at + 2) << 16;
  }

  /**
   * What the zip's central directory (at its end) says each entry unpacks to, as {unpacked, packed}
   * by name. A stream reader knows no size for an entry written with a data descriptor, which most
   * tools do; the server's memory is asked for from this size instead of by doubling. It is only a
   * hint: nothing is trusted (a wrong size is read as it comes, within every limit). Empty when the
   * directory is not found, is ZIP64, or does not make sense.
   */
  static java.util.Map<String, long[]> centralSizes(byte[] zip) {
    java.util.Map<String, long[]> sizes = new java.util.HashMap<>();
    int eocd = -1;
    for (int i = zip.length - 22; i >= 0 && i >= zip.length - 22 - 65535; i--)
      if (u32(zip, i) == 0x06054b50L) {
        eocd = i;
        break;
      }
    if (eocd < 0) return sizes;
    long count = u16(zip, eocd + 10);
    long at = u32(zip, eocd + 16);
    for (long n = 0; n < count && n < MAX_ENTRIES + 1; n++) {
      if (at < 0 || at + 46 > zip.length || u32(zip, (int) at) != 0x02014b50L) break;
      int p = (int) at;
      long packed = u32(zip, p + 20);
      long unpacked = u32(zip, p + 24);
      int nameLength = (int) u16(zip, p + 28);
      long next = at + 46 + nameLength + u16(zip, p + 30) + u16(zip, p + 32);
      if (p + 46 + nameLength > zip.length || next > zip.length) break;
      if (packed != 0xFFFFFFFFL && unpacked != 0xFFFFFFFFL)
        sizes.putIfAbsent(
            new String(zip, p + 46, nameLength, java.nio.charset.StandardCharsets.UTF_8),
            new long[] {unpacked, packed});
      at = next;
    }
    return sizes;
  }

  /** A glob on entry names; one with no '/' also matches the file name in any folder. */
  static PathMatcher glob(String glob) {
    return FileSystems.getDefault().getPathMatcher("glob:" + glob.strip());
  }

  private static boolean matches(PathMatcher m, boolean byFileName, String name) {
    if (m == null) return true;
    try {
      java.nio.file.Path p = java.nio.file.Path.of(name);
      if (m.matches(p)) return true;
      return byFileName && p.getFileName() != null && m.matches(p.getFileName());
    } catch (InvalidPathException e) {
      return false;
    }
  }

  /**
   * Unpacks a zip. Folders are not returned (their names only show in the names of what they hold).
   *
   * @param glob the entries to keep, or null for all; the others are still read through, within
   *     the limits, but not kept
   * @param totalLimit the most bytes all entries may unpack to together
   * @param share the server's working memory ({@code NodeMemory.share()}); 0: not counted
   */
  static List<Entry> unzip(
      byte[] zip, String glob, long totalLimit, MemoryLease lease, long share, Sink sink)
      throws NodeError {
    if (zip.length == 0) throw new NodeError("The attachment is empty: it is not a zip.");
    if (!(zip.length >= 4
        && zip[0] == 'P'
        && zip[1] == 'K'
        && ((zip[2] == 3 && zip[3] == 4) || (zip[2] == 5 && zip[3] == 6))))
      throw new NodeError("The attachment is not a zip: it does not start as a zip does.");
    PathMatcher matcher = glob == null || glob.isBlank() ? null : glob(glob);
    boolean byFileName = glob != null && !glob.contains("/");
    Counting counted = new Counting(new java.io.ByteArrayInputStream(zip));
    List<Entry> kept = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    java.util.Map<String, long[]> central = centralSizes(zip);
    String last = null;
    long total = 0;
    int entries = 0;
    byte[] buf = new byte[16 * 1024];
    try (ZipInputStream in = new ZipInputStream(counted, java.nio.charset.StandardCharsets.UTF_8)) {
      for (ZipEntry e; (e = in.getNextEntry()) != null; ) {
        String name = e.getName();
        last = name;
        if (++entries > MAX_ENTRIES)
          throw new NodeError(
              "The zip has more than "
                  + Sizes.count(MAX_ENTRIES)
                  + " entries, which is the limit; nothing was unpacked.");
        String bad = badName(name);
        if (bad != null)
          throw new NodeError(
              "The zip has an entry named '"
                  + shown(name)
                  + "', which is refused because "
                  + bad
                  + "; nothing was unpacked.");
        if (e.isDirectory()) continue;
        if (!seen.add(name))
          throw new NodeError(
              "The zip has two entries named '"
                  + shown(name)
                  + "': a message holds one attachment of a name; nothing was unpacked.");
        if (e.getSize() > MAX_ENTRY_BYTES) throw tooBigEntry(name);
        boolean keep = matches(matcher, byFileName, name);
        // working memory is asked for before the bytes are built, from the size the entry declares
        long declared = e.getSize();
        long[] said = central.get(name);
        if (declared < 0 && said != null)
          declared =
              Math.min(
                  said[0],
                  Math.min(
                      (long) MAX_RATIO * Math.max(said[1], 1), Math.max(totalLimit - total, 0)));
        Bytes out = keep ? new Bytes(declared, lease) : null;
        long start = counted.count;
        long size = 0;
        for (int r; (r = in.read(buf)) > 0; ) {
          size += r;
          total += r;
          if (size > MAX_ENTRY_BYTES) throw tooBigEntry(name);
          if (total > totalLimit) throw tooBigTotal(name, totalLimit);
          // what was read of the packed data is never less than what has been used of it
          if (size > (long) MAX_RATIO * (counted.count - start + 1024)) throw tooMuchRatio(name);
          if (out != null) out.write(buf, 0, r);
        }
        long packed = e.getCompressedSize();
        if (packed >= 0 && size > (long) MAX_RATIO * Math.max(packed, 1)) throw tooMuchRatio(name);
        if (keep) {
          Instant modified = e.getLastModifiedTime() == null ? null : e.getLastModifiedTime().toInstant();
          byte[] bytes = out.take();
          com.modcron.node.Attachment att =
              lease.attachment(name, FileNodes.contentType(name), bytes);
          // the lease let go of these bytes; the message that carries them is counted only once it
          // is returned, so they stay counted here until then
          // (when the lease holds almost nothing else and the share has no room for the bytes
          // again, they were given to this node alone a moment ago: they are built, so go on.
          // This happens for an entry larger than the share, given alone: that one copy is then
          // not counted until the engine sends the result, bounded by the 32 MiB default total
          // (256 MiB at most) and by the heap bound of the limits)
          // An entry larger than the share (share 0: not counted, so every entry is asked for)
          // can only ever be given alone, so asking again would only be refused and counted as a
          // refusal: it is not asked.
          if (share <= 0 || bytes.length <= share) {
            try {
              lease.grow(bytes.length);
            } catch (com.modcron.node.Overloaded refused) {
              if (lease.bytes() > 4096) throw refused;
            }
          }
          Entry entry = new Entry(name, size, modified, att);
          sink.accept(entry);
          kept.add(entry);
        }
      }
    } catch (GrowRefused e) {
      throw e.error;
    } catch (ZipException e) {
      String m = e.getMessage() == null ? "" : e.getMessage();
      if (m.contains("encrypted"))
        throw new NodeError(
            "The zip has an encrypted entry"
                + (last == null ? "" : " after '" + shown(last) + "'")
                + ". Encrypted entries are not supported (there is no password setting);"
                + " nothing was unpacked.",
            e);
      throw new NodeError("The zip cannot be read" + after(last) + ": " + m + ".", e);
    } catch (EOFException e) {
      throw new NodeError("The zip ends too soon" + after(last) + ": it is cut short or damaged.", e);
    } catch (IOException e) {
      throw new NodeError("The zip cannot be read" + after(last) + ": " + FileNodes.words(e), e);
    }
    return kept;
  }

  private static String after(String last) {
    return last == null ? "" : " (after '" + shown(last) + "')";
  }

  private static NodeError tooBigEntry(String name) {
    return new NodeError(
        "Entry '"
            + shown(name)
            + "' unpacks to more than "
            + Sizes.words(MAX_ENTRY_BYTES)
            + ", which is the limit for one entry; nothing was unpacked.");
  }

  private static NodeError tooBigTotal(String name, long limit) {
    return new NodeError(
        "The zip unpacks to more than "
            + Sizes.words(limit)
            + " (reached at entry '"
            + shown(name)
            + "'), which is the limit set by "
            + TOTAL_SETTING
            + (limit < MAX_TOTAL_MIB * Sizes.MIB
                ? ": raise it (up to " + Sizes.words(MAX_TOTAL_MIB * Sizes.MIB) + ") if you expect this"
                : " at its largest")
            + "; nothing was unpacked.");
  }

  private static NodeError tooMuchRatio(String name) {
    return new NodeError(
        "Entry '"
            + shown(name)
            + "' unpacks to more than "
            + MAX_RATIO
            + " times its packed size (the limit is "
            + MAX_RATIO
            + ":1 for one entry); nothing was unpacked.");
  }

  /** Unpacks gzip data (members one after another are read as one stream). */
  static byte[] gunzip(byte[] gz, long totalLimit, MemoryLease lease) throws NodeError {
    if (gz.length < 2 || (gz[0] & 0xFF) != 0x1f || (gz[1] & 0xFF) != 0x8b)
      throw new NodeError("The data is not gzip: it does not start as gzip does.");
    long ratioLimit = (long) MAX_RATIO * Math.max(gz.length, 1);
    // the size gzip says it unpacks to (its last four bytes), when believable, is reserved at once
    long said = ((gz[gz.length - 4] & 0xFFL) | (gz[gz.length - 3] & 0xFFL) << 8
        | (gz[gz.length - 2] & 0xFFL) << 16 | (gz[gz.length - 1] & 0xFFL) << 24);
    boolean believable = gz.length >= 18 && said > 0 && said <= Math.min(MAX_ENTRY_BYTES, Math.min(totalLimit, ratioLimit));
    Bytes out = new Bytes(believable ? said : -1, lease);
    byte[] buf = new byte[16 * 1024];
    long size = 0;
    try (InputStream in = new GZIPInputStream(new java.io.ByteArrayInputStream(gz))) {
      for (int r; (r = in.read(buf)) > 0; ) {
        size += r;
        if (size > MAX_ENTRY_BYTES)
          throw new NodeError(
              "The gzip data unpacks to more than "
                  + Sizes.words(MAX_ENTRY_BYTES)
                  + ", which is the limit for one unpacked piece; nothing was unpacked.");
        if (size > totalLimit)
          throw new NodeError(
              "The gzip data unpacks to more than "
                  + Sizes.words(totalLimit)
                  + ", which is the limit set by "
                  + TOTAL_SETTING
                  + "; nothing was unpacked.");
        if (size > ratioLimit)
          throw new NodeError(
              "The gzip data unpacks to more than "
                  + MAX_RATIO
                  + " times its packed size (the limit is "
                  + MAX_RATIO
                  + ":1); nothing was unpacked.");
        out.write(buf, 0, r);
      }
    } catch (GrowRefused e) {
      throw e.error;
    } catch (EOFException e) {
      throw new NodeError("The gzip data ends too soon: it is cut short or damaged.", e);
    } catch (IOException e) {
      throw new NodeError("The gzip data cannot be read: " + FileNodes.words(e), e);
    }
    return out.take();
  }

  /**
   * Collects bytes within working memory: sized from what is declared when it is known, otherwise
   * growing by doubling, each time asking first. Hands them over without a copy when they fill the
   * array exactly.
   */
  static final class Bytes extends ByteArrayOutputStream {
    private final MemoryLease lease;
    private long reserved;

    Bytes(long declared, MemoryLease lease) throws NodeError {
      this(declared, MAX_ENTRY_BYTES, lease);
    }

    /** Sized from {@code declared} when it is known and at most {@code cap}. */
    Bytes(long declared, long cap, MemoryLease lease) throws NodeError {
      super(0);
      this.lease = lease;
      int size = declared >= 0 && declared <= cap ? (int) declared : 8 * 1024;
      reserve(MemoryEstimate.bytes(size));
      buf = new byte[size];
    }

    private void reserve(long bytes) throws NodeError {
      lease.grow(bytes);
      reserved += bytes;
    }

    @Override
    public synchronized void write(byte[] b, int off, int len) {
      if (count + len > buf.length) {
        long wanted = Math.max((long) buf.length * 2, (long) count + len);
        try {
          reserve(MemoryEstimate.bytes(wanted)); // the old array and the new one are both live
        } catch (NodeError e) {
          throw new GrowRefused(e);
        }
      }
      super.write(b, off, len);
    }

    /** What was written, read from the array as it is. */
    synchronized java.io.InputStream read() {
      return new java.io.ByteArrayInputStream(buf, 0, count);
    }

    /** The bytes, copied only if the array is larger than what was written. */
    byte[] take() throws NodeError {
      if (count == buf.length) return buf;
      reserve(MemoryEstimate.bytes(count));
      return java.util.Arrays.copyOf(buf, count);
    }
  }

  /** A refusal of working memory while the bytes were being written. */
  static final class GrowRefused extends RuntimeException {
    private static final long serialVersionUID = 1L;
    final NodeError error;

    GrowRefused(NodeError error) {
      super(error);
      this.error = error;
    }
  }
}
