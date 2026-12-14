// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.modcron.testing.TestServices;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own with a small heap by {@link SignSmallHeapTest}, at the node's defaults
 * and the smallest server's shares: one line each, {@code done} or {@code refused: <words>}. Modes:
 * {@code sign} and {@code verify} (a 16 MiB attachment, Ed25519 raw, which holds a copy of it),
 * {@code sign-two} (two nodes on one server at once).
 */
public final class SignSmallHeapMain {
  private SignSmallHeapMain() {}

  static final SigningKeys.Pair KEY = SigningKeys.generate(SigningKeys.ED25519);
  static final Map<String, Object> SIGN = Map.of("signingKey", "ed", "input", "attachment");

  public static void main(String[] args) throws Exception {
    ForkedWait.shorten();
    try {
      byte[] data = random(16 << 20);
      switch (args[0]) {
        case "sign" -> System.out.println(one(SIGN, h -> h.message("{}").withAttachment("in.bin", "application/octet-stream", data)));
        case "verify" -> {
          String sig = Signatures.signRaw(KEY, data);
          System.out.println(
              one(
                  Map.of("signingKey", "ed", "input", "attachment", "operation", "verify"),
                  h -> h.message("{\"signature\":\"" + sig + "\"}").withAttachment("in.bin", "application/octet-stream", data)));
        }
        case "sign-two" -> two(data);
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

  static String one(Map<String, Object> config, java.util.function.Function<NodeHarness, Message> message) {
    try (NodeHarness h =
        NodeHarness.of(Sign.class)
            .smallestServer()
            .service("ed", new SigningKey("ed25519", SigningKeys.privatePem(KEY.privateKey())))
            .config(config)
            .start()) {
      h.send(message.apply(h));
      for (long end = System.nanoTime() + Duration.ofSeconds(90).toNanos(); System.nanoTime() < end; ) {
        Message out = h.poll("out", Duration.ofMillis(100));
        if (out != null) return "done " + out.payload().toString().length();
        Message err = h.poll("error", Duration.ofMillis(100));
        if (err != null) return "refused: " + err.error().what();
      }
      return "refused: nothing came out within 90 s; the node log: " + h.log();
    }
  }

  static void two(byte[] data) throws Exception {
    TestServices services = new TestServices().service("ed", new SigningKey("ed25519", SigningKeys.privatePem(KEY.privateKey())));
    StreamFlows f =
        new StreamFlows(
            Files.createTempDirectory("sign-two"),
            b ->
                b.inboxBytes(35_441_868L)
                    .workBytes(16L << 20, 16L << 20)
                    .contextBytes(4L << 20)
                    .serviceCredentials(services.credentials())
                    .nodeTypes(Sign.class, SigningKey.class));
    services.putInto(f.engine);
    f.sink("out").sink("error");
    for (String x : new String[] {"a", "b"})
      f.node(x, "sign", SIGN).wire("start", "out", x).wire(x, "out", "out").wire(x, "error", "error");
    f.deploy();
    var start = StreamFlows.Start.HOST.get();
    start.emit("out", start.newMessage(StreamFlows.JSON.createObjectNode()).withAttachment("in.bin", "application/octet-stream", data));
    List<String> said = new ArrayList<>();
    for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos(); said.size() < 2 && System.nanoTime() < end; ) {
      Message out = StreamFlows.Sink.of("out").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (out != null) said.add("done " + out.payload().toString().length());
      Message err = StreamFlows.Sink.of("error").poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (err != null) said.add("refused: " + err.error().what());
    }
    System.out.println("two");
    said.forEach(System.out::println);
    f.close();
  }
}
