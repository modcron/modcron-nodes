// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Connections;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestServices;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own with a small heap by {@link EncryptSmallHeapTest}, at the node's default
 * settings and the smallest server's shares, and says what happened, one line each: {@code done}
 * (a result) or {@code refused: <words>}. Modes: {@code encrypt} and {@code decrypt} (a 16 MiB
 * attachment, to and from a key pair), {@code passphrase} (encrypt with a passphrase at the default
 * work factor), {@code passphrase-18} (at age -p's), {@code passphrase-two} (two nodes on one
 * server at once, at the default), {@code encrypt-two <MiB>} and {@code decrypt-two <MiB>} (two
 * nodes on one server at once, the first result still in the next inbox), {@code stream <bytes> <folder>} (two flows at once, each File
 * Read (stream) → Encrypt → Encrypt (decrypt) → File Write, then the copy compared byte for byte).
 */
public final class EncryptSmallHeapMain {
  private EncryptSmallHeapMain() {}

  static final String SECRET = Age.newSecretKey();

  public static void main(String[] args) throws Exception {
    ForkedWait.shorten();
    try {
      switch (args[0]) {
        case "encrypt" -> System.out.println(one(Map.of("keyPair", "mine"), "in.bin", random(16 << 20)));
        case "decrypt" -> {
          // made a piece at a time into an array of its size, so this JVM holds the file once
          var sized = new java.io.ByteArrayOutputStream((int) Encrypt.sealedSize(16 << 20, false));
          try (OutputStream s = Age.encrypt(sized, List.of(new Age.X25519Recipient(Age.publicKey(Age.parseSecretKey(SECRET, "k")))), false)) {
            plain(s, 16 << 20);
          }
          byte[] file = sized.toByteArray();
          sized = null;
          System.out.println(one(Map.of("operation", "decrypt", "keyPair", "mine"), "in.bin.age", file));
        }
        case "passphrase" -> System.out.println(one(Map.of("keyFrom", "passphrase", "passphrase", "words"), "in.bin", new byte[1000]));
        case "passphrase-18" ->
            System.out.println(one(Map.of("keyFrom", "passphrase", "passphrase", "words", "workFactor", 18), "in.bin", new byte[1000]));
        case "passphrase-two" -> two();
        case "encrypt-two" -> twoLarge(Integer.parseInt(args[1]) << 20, false);
        case "decrypt-two" -> twoLarge(Integer.parseInt(args[1]) << 20, true);
        case "stream" -> streams(Long.parseLong(args[1]), Path.of(args[2]));
        default -> throw new IllegalArgumentException(args[0]);
      }
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  /** {@code n} random bytes, the same every run. */
  static byte[] random(int n) {
    byte[] b = new byte[n];
    new java.util.Random(7).nextBytes(b);
    return b;
  }

  /** Writes {@code size} bytes that compress as real data does (not zeros), a piece at a time. */
  static void plain(OutputStream out, long size) throws java.io.IOException {
    final int step = 250;
    byte[] block = new byte[30_000];
    new java.util.Random(1).nextBytes(block);
    java.util.Random changed = new java.util.Random(2);
    byte[] piece = new byte[step];
    long i = 0;
    for (long at = 0; at < size; at += step, i++) {
      int k = (int) Math.min(step, size - at);
      System.arraycopy(block, (int) ((i * step) % (block.length - step)), piece, 0, k);
      piece[k - 1] = (byte) changed.nextInt();
      out.write(piece, 0, k);
    }
  }

  /** Sends one message and says how it left: {@code done <name> <size>} or {@code refused: <words>}. */
  static String answer(NodeHarness h, String name, byte[] data) {
    h.send(h.message("{}").withAttachment(name, "application/octet-stream", data));
    for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
      Message out = h.poll("out", Duration.ofMillis(100));
      if (out != null) {
        var a = out.attachments().values().iterator().next();
        return "done " + a.name() + " " + a.size();
      }
      Message err = h.poll("error", Duration.ofMillis(100));
      if (err != null) return "refused: " + err.error().what();
    }
    StringBuilder why = new StringBuilder("refused: nothing came out within 90 s; the node log: ").append(h.log());
    Thread.getAllStackTraces().forEach((t, st) -> {
      why.append("\n--- ").append(t.getName()).append(' ').append(t.getState());
      for (StackTraceElement e : st) why.append("\n    at ").append(e);
    });
    return why.toString();
  }

  static TestServices services() {
    return new TestServices()
        .service("mine", new AgeKeyPair(SECRET))
        .service("words", new SecretKey("text", "correct horse battery staple"));
  }

  static String one(Map<String, Object> config, String name, byte[] data) {
    try (NodeHarness h =
        NodeHarness.of(Encrypt.class)
            .smallestServer()
            .service("mine", new AgeKeyPair(SECRET))
            .service("words", new SecretKey("text", "correct horse battery staple"))
            .config(config)
            .start()) {
      return answer(h, name, data);
    }
  }

  /** Two nodes on one server with the smallest server's shares, each encrypting with a passphrase at once. */
  static void two() throws Exception {
    TestServices services = services();
    StreamFlows f =
        new StreamFlows(
            Files.createTempDirectory("encrypt-two"),
            b ->
                b.inboxBytes(35_441_868L)
                    .workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .serviceCredentials(services.credentials())
                    .nodeTypes(Encrypt.class, AgeKeyPair.class, SecretKey.class));
    services.putInto(f.engine);
    f.sink("out").sink("error");
    for (String x : new String[] {"a", "b"})
      f.node(x, "encrypt", Map.of("keyFrom", "passphrase", "passphrase", "words"))
          .wire("start", "out", x)
          .wire(x, "out", "out")
          .wire(x, "error", "error");
    f.deploy();
    var start = StreamFlows.Start.HOST.get();
    start.emit(
        "out", start.newMessage(StreamFlows.JSON.createObjectNode()).withAttachment("in.bin", "application/octet-stream", new byte[1000]));
    List<String> said = new ArrayList<>();
    for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos(); said.size() < 2 && System.nanoTime() < end; ) {
      Message out = StreamFlows.Sink.of("out").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (out != null) {
        var a = out.attachments().values().iterator().next();
        said.add("done " + a.name() + " " + a.size());
      }
      Message err = StreamFlows.Sink.of("error").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (err != null) said.add("refused: " + err.error().what());
    }
    System.out.println("two");
    said.forEach(System.out::println);
    f.close();
  }

  /**
   * Two nodes on one server with the smallest server's shares, each given an attachment of this
   * size at once, to and from a key pair: the first result may still be held downstream (in the
   * sink's inbox) while the second is made.
   */
  static void twoLarge(int size, boolean decrypt) throws Exception {
    TestServices services = services();
    StreamFlows f =
        new StreamFlows(
            Files.createTempDirectory("encrypt-two-large"),
            b ->
                b.inboxBytes(35_441_868L)
                    .workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .serviceCredentials(services.credentials())
                    .nodeTypes(Encrypt.class, AgeKeyPair.class, SecretKey.class));
    services.putInto(f.engine);
    f.sink("out").sink("error");
    Map<String, Object> cfg = decrypt ? Map.of("operation", "decrypt", "keyPair", "mine") : Map.of("keyPair", "mine");
    for (String x : new String[] {"a", "b"})
      f.node(x, "encrypt", cfg).wire("start", "out", x).wire(x, "out", "out").wire(x, "error", "error");
    f.deploy();
    byte[] data;
    if (decrypt) {
      var sized = new java.io.ByteArrayOutputStream((int) Encrypt.sealedSize(size, false));
      try (OutputStream s = Age.encrypt(sized, List.of(new Age.X25519Recipient(Age.publicKey(Age.parseSecretKey(SECRET, "k")))), false)) {
        plain(s, size);
      }
      data = sized.toByteArray();
    } else data = random(size);
    var start = StreamFlows.Start.HOST.get();
    start.emit("out", start.newMessage(StreamFlows.JSON.createObjectNode()).withAttachment("in.bin.age", "application/octet-stream", data));
    data = null;
    List<String> said = new ArrayList<>();
    for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos(); said.size() < 2 && System.nanoTime() < end; ) {
      Message out = StreamFlows.Sink.of("out").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (out != null) said.add("done " + out.attachments().values().iterator().next().size());
      Message err = StreamFlows.Sink.of("error").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (err != null) said.add("refused: " + err.error().what());
    }
    System.out.println("two");
    said.forEach(System.out::println);
    f.close();
  }

  /** Two flows at once, each encrypting then decrypting a file of this size as a stream. */
  static void streams(long bytes, Path area) throws Exception {
    for (String n : new String[] {"a.bin", "b.bin"}) {
      Path p = area.resolve(n);
      if (Files.exists(p) && Files.size(p) == bytes) continue;
      try (OutputStream out = new java.io.BufferedOutputStream(Files.newOutputStream(p), 1 << 16)) {
        plain(out, bytes);
      }
    }
    long heap = 128L << 20;
    long a = heap - (20L << 20) - Math.max(32L << 20, heap / 4);
    long log = Math.max(8L << 20, (long) (a * 0.10));
    long connections = Math.max(4L << 20, (long) ((a - log) * 0.09 / 0.90));
    long inboxes = Math.max(10L << 20, (long) (a * 0.55) - log);
    long work = Math.max(32L << 20, heap / 4) / 2;
    TestServices services = services();
    StreamFlows f =
        new StreamFlows(
            area,
            b ->
                b.inboxBytes(inboxes)
                    .connections(new Connections(connections, Connections.DEFAULT_THREADS))
                    .workBytes(work, work)
                    .limits(StreamFlows.limits(Duration.ofSeconds(30), 5_000))
                    .serviceCredentials(services.credentials())
                    .nodeTypes(Encrypt.class, AgeKeyPair.class, SecretKey.class));
    services.putInto(f.engine);
    f.sink("error").sink("ended").sink("out");
    for (String x : new String[] {"a", "b"}) {
      f.node("read-" + x, "file-read", Map.of("file", "files:" + x + ".bin", "readAs", "stream"))
          .node("seal-" + x, "encrypt", Map.of("keyPair", "mine"))
          .node("open-" + x, "encrypt", Map.of("operation", "decrypt", "keyPair", "mine"))
          .node("write-" + x, "file-write", Map.of("file", "files:" + x + "-copy.bin"))
          .wire("start", "out", "read-" + x)
          .pipe("read-" + x, "stream", "seal-" + x, "in")
          .pipe("seal-" + x, "stream", "open-" + x, "in")
          .pipe("open-" + x, "stream", "write-" + x, "stream")
          .wire("write-" + x, "out", "out");
      for (String n : new String[] {"read-", "seal-", "open-", "write-"})
        f.wire(n + x, "error", "error").wire(n + x, "ended", "ended");
    }
    f.deploy();
    long t0 = System.nanoTime();
    f.fire(Map.of());
    long until = System.nanoTime() + Duration.ofHours(3).toNanos();
    while (System.nanoTime() < until) {
      if (StreamFlows.Sink.count("out").get() >= 2 && StreamFlows.Sink.count("ended").get() >= 8) break;
      if (StreamFlows.Sink.count("error").get() > 0) break;
      Thread.sleep(100);
    }
    for (Message m : StreamFlows.all("error")) System.out.println("refused: " + m.error().what());
    for (String x : new String[] {"a", "b"}) {
      Path copy = area.resolve(x + "-copy.bin");
      boolean same = Files.exists(copy) && Files.mismatch(area.resolve(x + ".bin"), copy) == -1;
      System.out.println("identical " + x + ": " + same);
      Files.deleteIfExists(copy);
    }
    System.out.printf("%.1f s%n", (System.nanoTime() - t0) / 1e9);
    f.close();
    System.out.println("finished");
  }
}
