// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.ServerJvm;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * HTTP Request and DNS on a real engine in a JVM of its own, run by {@link ParkedPoolTest}: started with
 * two CPUs, so the JVM's common pool has a single worker, and that worker is kept busy (as a
 * library of another plugin may keep it) before the flow is deployed. Prints one line: {@code
 * answered …}, {@code error …}, {@code stopped …} or {@code failed …}. Modes: {@code
 * stream-answer} (Answer as stream), {@code stream-body} (the body from the stream input, the
 * answer as a message), {@code stream-body-stream} (both), {@code no-start} (a peer that starts
 * no answer within the Time limit), {@code stop} (the node stopped while a peer is slow to start
 * its answer), {@code dns} (a lookup at a name server of this test, then the node stopped: the
 * resolver is given back) and {@code dns-silent} (a name server that never answers). A second
 * argument {@code free} leaves the common pool alone.
 */
public final class ParkedPoolMain {
  private ParkedPoolMain() {}

  /** How long the caller of the flow waits for its answer: well past every Time limit used. */
  static final Duration CALLER_WAIT = Duration.ofSeconds(20);

  private static volatile boolean released;

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    boolean park = !(args.length > 1 && args[1].equals("free"));
    int cpus = Runtime.getRuntime().availableProcessors();
    int workers = ForkJoinPool.getCommonPoolParallelism();
    if (cpus != 2 || workers != 1) {
      System.out.println("failed: needs 2 CPUs and 1 common-pool worker, has " + cpus + " and " + workers);
      System.exit(0);
    }
    ServerJvm.requireImageCollector();
    if (park && !park()) {
      System.out.println("failed: the common pool's worker could not be kept busy");
      System.exit(0);
    }
    if (mode.startsWith("dns")) {
      try {
        System.out.println(dns(mode.equals("dns-silent")));
      } catch (Exception e) {
        System.out.println("failed: " + e);
      } finally {
        released = true;
      }
      System.exit(0);
    }
    try (StreamInRig rig = new StreamInRig(null, null)) {
      System.out.println(
          switch (mode) {
            case "stream-answer" -> streamAnswer(rig);
            case "stream-body" -> streamBody(rig, false);
            case "stream-body-stream" -> streamBody(rig, true);
            case "no-start" -> noStart(rig);
            case "stop" -> stop(rig);
            default -> "failed: no mode " + mode;
          });
    } catch (Exception e) {
      System.out.println("failed: " + e);
    } finally {
      released = true;
    }
    System.exit(0);
  }

  /** Keeps every worker of the common pool busy, waiting without telling the pool it waits. */
  static boolean park() throws InterruptedException {
    int workers = ForkJoinPool.getCommonPoolParallelism();
    CountDownLatch parked = new CountDownLatch(workers);
    for (int i = 0; i < workers; i++) {
      ForkJoinPool.commonPool()
          .execute(
              () -> {
                parked.countDown();
                while (!released) LockSupport.parkNanos(100_000_000L);
              });
    }
    return parked.await(5, TimeUnit.SECONDS);
  }

  static String streamAnswer(StreamInRig rig) throws Exception {
    rig.proxy(Map.of(), Map.of("timeoutSeconds", 5)).deploy();
    long t0 = System.nanoTime();
    HttpResponse<InputStream> r = get(rig, "/sized");
    String[] got = StreamInRig.readAll(r.body());
    return outcome("answered " + r.statusCode() + " " + got[0], t0);
  }

  static String streamBody(StreamInRig rig, boolean asStream) throws Exception {
    rig.proxiedUpload("/sink", Map.of(), asStream, Map.of("timeoutSeconds", 5)).deploy();
    long n = 1 << 20;
    long t0 = System.nanoTime();
    var r =
        rig.client.send(
            HttpRequest.newBuilder(URI.create(rig.listener.base() + "/up"))
                .POST(
                    HttpRequest.BodyPublishers.fromPublisher(
                        HttpRequest.BodyPublishers.ofInputStream(() -> StreamInRig.randomBytes(n)), n))
                .header("Content-Type", "application/octet-stream")
                .timeout(CALLER_WAIT)
                .build(),
            HttpResponse.BodyHandlers.ofString());
    boolean whole = r.body().equals("{\"bytes\":" + n + ",\"sha\":\"" + StreamInRig.randomSha(n) + "\"}");
    return outcome("answered " + r.statusCode() + " " + (whole ? "whole" : r.body()), t0);
  }

  static String noStart(StreamInRig rig) throws Exception {
    rig.proxy(Map.of(), Map.of("timeoutSeconds", 1)).deploy();
    long t0 = System.nanoTime();
    Thread.ofPlatform()
        .daemon()
        .start(
            () -> {
              try {
                get(rig, "/late?ms=10000").body().close();
              } catch (Exception e) {
                // the flow gives up its answer: the error output says why
              }
            });
    Message error = FilePagesFlowTest.Sink.of("error").poll(CALLER_WAIT.toSeconds(), TimeUnit.SECONDS);
    long took = (System.nanoTime() - t0) / 1_000_000;
    if (error == null) return "failed: nothing on the error output in " + took + " ms";
    return "error in " + took + " ms: " + error.error().what();
  }

  static String stop(StreamInRig rig) throws Exception {
    rig.proxy(Map.of(), Map.of("timeoutSeconds", 30)).deploy();
    Thread caller =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  try {
                    get(rig, "/late?ms=60000").body().close();
                  } catch (Exception e) {
                    // the flow was stopped
                  }
                });
    if (!rig.lateAsked.await(10, TimeUnit.SECONDS)) return "failed: the request never reached the peer";
    Thread.sleep(200);
    long t0 = System.nanoTime();
    rig.engine.operate().perform("test", "get", "disable", null);
    long stopped = (System.nanoTime() - t0) / 1_000_000;
    caller.join(CALLER_WAIT.toMillis());
    long took = (System.nanoTime() - t0) / 1_000_000;
    return caller.isAlive()
        ? "failed: stopped in " + stopped + " ms, but the caller still waited " + took + " ms after it"
        : "stopped in " + stopped + " ms, the caller answered in " + took + " ms";
  }

  /**
   * A lookup of host.test (A) at a name server on this machine that answers each query with one
   * address, or reads them and never answers ({@code silent}); the Time limit is 1 s. Then the node
   * is stopped, and the resolver must be given back within a second.
   */
  static String dns(boolean silent) throws Exception {
    try (java.net.DatagramSocket server =
        new java.net.DatagramSocket(0, java.net.InetAddress.getLoopbackAddress())) {
      Thread.ofPlatform()
          .daemon()
          .start(
              () -> {
                byte[] buf = new byte[512];
                while (!server.isClosed()) {
                  try {
                    java.net.DatagramPacket p = new java.net.DatagramPacket(buf, buf.length);
                    server.receive(p);
                    if (silent) continue;
                    var q = new org.xbill.DNS.Message(java.util.Arrays.copyOf(p.getData(), p.getLength()));
                    var r = new org.xbill.DNS.Message(q.getHeader().getID());
                    r.getHeader().setFlag(org.xbill.DNS.Flags.QR);
                    r.addRecord(q.getQuestion(), org.xbill.DNS.Section.QUESTION);
                    r.addRecord(
                        new org.xbill.DNS.ARecord(
                            q.getQuestion().getName(),
                            org.xbill.DNS.DClass.IN,
                            60,
                            java.net.InetAddress.getByName("192.0.2.1")),
                        org.xbill.DNS.Section.ANSWER);
                    byte[] out = r.toWire();
                    server.send(new java.net.DatagramPacket(out, out.length, p.getSocketAddress()));
                  } catch (Exception e) {
                    // closed, or a query this server does not read
                  }
                }
              });
      Map<String, Object> config =
          Map.of(
              "name", "host.test",
              "type", "A",
              "servers", java.util.List.of("127.0.0.1"),
              "port", server.getLocalPort(),
              "timeoutSeconds", 1);
      String line;
      try (com.modcron.testing.NodeHarness h =
          com.modcron.testing.NodeHarness.of(Dns.class).config(config).smallestServer().start()) {
        long t0 = System.nanoTime();
        h.send("{}");
        // both outputs watched together, so the time taken is the node's, not a wait on the other
        long end = t0 + CALLER_WAIT.toNanos();
        Message out = null;
        Message error = null;
        while (out == null && error == null && System.nanoTime() < end) {
          out = h.poll("out", Duration.ofMillis(20));
          if (out == null) error = h.poll("error", Duration.ofMillis(20));
        }
        long took = (System.nanoTime() - t0) / 1_000_000;
        line =
            out != null
                ? "answered in " + took + " ms: " + out.payload().path("answers")
                : error != null
                    ? "error in " + took + " ms: " + error.error().what()
                    : "failed: no result in " + took + " ms";
      }
      long end = System.nanoTime() + 1_000_000_000L;
      while (Dns.RESOLVER.current() != null && System.nanoTime() < end) Thread.sleep(10);
      return line + (Dns.RESOLVER.current() == null ? "; resolver given back" : "; resolver still held");
    }
  }

  /** GET /p with the peer's path, the caller waiting at most {@link #CALLER_WAIT}. */
  static HttpResponse<InputStream> get(StreamInRig rig, String upPath) throws Exception {
    return rig.client.send(
        HttpRequest.newBuilder(URI.create(rig.listener.base() + "/p"))
            .header("x-up", upPath)
            .timeout(CALLER_WAIT)
            .build(),
        HttpResponse.BodyHandlers.ofInputStream());
  }

  /** The line, with the time taken; or what the error output said, if it said something. */
  static String outcome(String line, long t0) {
    long took = (System.nanoTime() - t0) / 1_000_000;
    Message error = FilePagesFlowTest.Sink.of("error").poll();
    return line + " in " + took + " ms" + (error == null ? "" : "; error: " + error.error().what());
  }
}
