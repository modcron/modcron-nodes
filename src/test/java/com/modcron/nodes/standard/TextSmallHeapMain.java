// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.ServerJvm;
import com.modcron.testing.TestServices;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;

/**
 * Run in a JVM of its own with the smallest server's heap and collector by {@link
 * TextSmallHeapTest}: a flow as a server runs it, File Read → the node (→ a second node), with the
 * smallest server's shares, one file read once; says what happened in one line: {@code done} (a
 * result) or {@code refused: <words>}.
 *
 * <p>Arguments: {@code <case> <content> <MiB>}. Content {@code wide} is lines of text with one
 * character outside Latin-1 each (so Java holds two bytes a character), {@code ascii} the same
 * lines in plain ASCII, {@code random} random bytes. Cases: {@code encrypt-text}, {@code
 * encrypt-attachment}, {@code encrypt-decrypt-attachment}, {@code sign-text}, {@code hash-text},
 * {@code compress-text}, {@code decompress-to-text} (the file is a gzip of the text), {@code
 * file-read-text} (Size limit 128 MiB, nothing after it) and {@code file-write-text}.
 */
public final class TextSmallHeapMain {
  private TextSmallHeapMain() {}

  /**
   * What an empty server holds once started, measured on the server (26.4 to 27.0 MiB, Serial and
   * G1, the standard plugin): the engine alone holds less, so the rest is held here.
   */
  static final long SERVER_BASE = 26L << 20;

  /** Kept for the JVM's life: the server's own base, which the engine alone does not have. */
  static final List<byte[]> BALLAST = new ArrayList<>();

  static final String AGE_SECRET = Age.newSecretKey();

  public static void main(String[] args) throws Exception {
    ForkedWait.shorten();
    ServerJvm.requireImageCollector();
    try {
      System.out.println(run(args[0], args[1], (long) (Double.parseDouble(args[2]) * (1 << 20))));
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /** One line of the text: 35 characters, 37 bytes of UTF-8 when wide. */
  static String line(int k, boolean wide) {
    return String.format("line %06d %s some text 0123456789\n", k % 1_000_000, wide ? "\u20ac" : "E");
  }

  /** The text's lines, at most {@code bytes} of UTF-8, written to {@code out} a line at a time. */
  static void writeText(OutputStream out, long bytes, boolean wide) throws java.io.IOException {
    int perLine = line(0, wide).getBytes(StandardCharsets.UTF_8).length;
    for (int k = 0, lines = (int) (bytes / perLine); k < lines; k++)
      out.write(line(k, wide).getBytes(StandardCharsets.UTF_8));
  }

  static void writeFile(Path f, String content, long bytes) throws java.io.IOException {
    try (OutputStream o = new java.io.BufferedOutputStream(Files.newOutputStream(f), 64 * 1024)) {
      switch (content) {
        case "random" -> {
          java.util.Random r = new java.util.Random(7);
          byte[] b = new byte[64 * 1024];
          for (long at = 0; at < bytes; at += b.length) {
            r.nextBytes(b);
            o.write(b, 0, (int) Math.min(b.length, bytes - at));
          }
        }
        case "gzip-wide", "gzip-ascii" -> {
          try (OutputStream z = new GZIPOutputStream(o, 64 * 1024)) {
            writeText(z, bytes, content.equals("gzip-wide"));
          }
        }
        default -> writeText(o, bytes, content.equals("wide"));
      }
    }
  }

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static final Map<String, Object> PASSPHRASE = config("keyFrom", "passphrase", "passphrase", "pw");

  /** The nodes after File Read, by type and config, and what File Read reads the file as. */
  record Case(String readAs, int sizeLimitMib, String fileKind, List<Map.Entry<String, Map<String, Object>>> nodes) {}

  static Case kase(String name, String content) {
    boolean text = !content.equals("random");
    return switch (name) {
      case "encrypt-text" ->
          new Case("text", 64, content, List.of(Map.entry("encrypt", with(PASSPHRASE, "operation", "encrypt", "input", "text", "property", "payload.text", "resultPath", "payload.text", "armor", "armor"))));
      case "encrypt-attachment" ->
          new Case("attachment", 64, content, List.of(Map.entry("encrypt", with(PASSPHRASE, "operation", "encrypt", "input", "attachment", "armor", "binary"))));
      case "encrypt-decrypt-attachment" ->
          new Case(
              "attachment",
              64,
              content,
              List.of(
                  Map.entry("encrypt", with(PASSPHRASE, "operation", "encrypt", "input", "attachment", "armor", "binary")),
                  Map.entry("encrypt", with(PASSPHRASE, "operation", "decrypt", "input", "attachment"))));
      case "sign-text" ->
          new Case("text", 64, content, List.of(Map.entry("sign", config("operation", "sign", "signingKey", "sk", "input", "text", "property", "payload.text", "resultPath", "payload.signature"))));
      case "hash-text" ->
          new Case("text", 64, content, List.of(Map.entry("hash", config("operation", "hash", "property", "payload.text", "resultPath", "payload.h"))));
      case "compress-text" ->
          new Case("text", 64, content, List.of(Map.entry("compress", config("operation", "compress", "input", "text", "property", "payload.text", "output", "text", "resultPath", "payload.text"))));
      case "decompress-to-text" ->
          new Case("attachment", 64, "gzip-" + content, List.of(Map.entry("compress", config("operation", "decompress", "input", "attachment", "output", "text", "resultPath", "payload.text"))));
      case "file-read-text" -> new Case("text", 128, content, List.of());
      case "file-write-text" ->
          new Case("text", 64, content, List.of(Map.entry("file-write", config("file", "files:out.txt", "write", "replace", "contentFrom", "payload-text", "textPath", "payload.text"))));
      default -> throw new IllegalArgumentException(name + (text ? "" : " (random)"));
    };
  }

  static Map<String, Object> with(Map<String, Object> base, Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>(base);
    m.putAll(config(kv));
    return m;
  }

  static String run(String name, String content, long bytes) throws Exception {
    Case c = kase(name, content);
    Path area = Files.createTempDirectory("text-small-heap");
    SigningKeys.Pair key = SigningKeys.generate(SigningKeys.ED25519);
    TestServices services =
        new TestServices()
            .service("pw", new SecretKey("text", "correct horse battery staple"))
            .service("sk", new SigningKey("ed25519", SigningKeys.privatePem(key.privateKey())))
            .service("mine", new AgeKeyPair(AGE_SECRET));
    try {
      writeFile(area.resolve("in.dat"), c.fileKind(), bytes);
      try (StreamFlows f =
          new StreamFlows(
              area,
              b ->
                  b.inboxBytes(35_441_868L)
                      .workBytes(16L << 20, 16L << 20)
                      .contextBytes(4L << 20)
                      // the smallest server's attachments share: a server keeps the data of
                      // attachments that passed in a window of this size, not in a copy each
                      .attachmentRepository(new com.modcron.engine.spi.InMemoryAttachmentRepository(2L << 20))
                      .serviceCredentials(services.credentials())
                      .nodeTypes(Encrypt.class, Sign.class, Hash.class, Compress.class, AgeKeyPair.class, SecretKey.class, SigningKey.class))) {
        services.putInto(f.engine);
        f.node("out", "streams-test-sink", Map.of("key", "out", "countOnly", true)).sink("error");
        f.node("read", "file-read", config("file", "files:in.dat", "readAs", c.readAs(), "sizeLimitMib", c.sizeLimitMib()));
        f.wire("start", "out", "read").wire("read", "error", "error");
        String last = "read";
        int i = 0;
        for (var n : c.nodes()) {
          String id = "n" + ++i;
          f.node(id, n.getKey(), n.getValue()).wire(last, "out", id).wire(id, "error", "error");
          last = id;
        }
        f.wire(last, "out", "out");
        f.deploy();
        holdServerBase();
        f.fire(Map.of());
        System.out.println("sent");
        for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos(); System.nanoTime() < end; ) {
          if (StreamFlows.Sink.count("out").get() > 0) return "done";
          Message err = StreamFlows.Sink.of("error").poll(100, TimeUnit.MILLISECONDS);
          if (err != null) return "refused: " + err.error().what();
        }
        return "refused: nothing came out within 120 s";
      }
    } finally {
      try (var s = Files.walk(area)) {
        s.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
      }
    }
  }

  static void holdServerBase() {
    System.gc();
    Runtime rt = Runtime.getRuntime();
    for (long live = rt.totalMemory() - rt.freeMemory(); live < SERVER_BASE; live += 256 << 10)
      BALLAST.add(new byte[256 << 10]);
    // collected again, so the server's reading of its live heap (taken after a collection)
    // includes it, as a server's includes its own base
    System.gc();
  }
}
