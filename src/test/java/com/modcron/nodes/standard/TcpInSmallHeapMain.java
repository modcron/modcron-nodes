// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Run in a JVM of its own by {@link TcpInSmallHeapTest}: TCP In in a real engine, the flow behind
 * it, many connections each sending a frame of the largest size. It prints what it saw and exits 0
 * if it is still running at the end; an out-of-memory error ends the JVM (the test sets {@code
 * -XX:+ExitOnOutOfMemoryError}), so the exit code is the outcome.
 *
 * <p>Everything is at its default: the operator's socket (100 connections, frames of 64 KiB) and
 * the node's own settings (Max frame size 64 KiB, Max connections 16, Idle close 5 minutes).
 * Arguments: the number of connections, then "relieve" to also let the flow catch up and count what
 * reaches it, or "max=N" to set the node's Max connections.
 */
public final class TcpInSmallHeapMain {
  /** The default largest frame, 64 KiB: what every connection sends. */
  static final int LIMIT = 64 * 1024;

  public static void main(String[] args) throws Exception {
    int connections = Integer.parseInt(args[0]);
    boolean relieve = false;
    String config = "{\"socket\":\"feed\"}";
    for (int i = 1; i < args.length; i++) {
      if (args[i].equals("relieve")) relieve = true;
      else if (args[i].startsWith("max="))
        config = "{\"socket\":\"feed\",\"maxConnections\":" + args[i].substring(4) + "}";
    }
    // the operator's own default for a socket is 100 connections
    try (BehindFlow flow = new BehindFlow(TcpIn.class, "feed", "tcp", 100, config, 8L << 20)) {
      String pad = "x".repeat(60_000);
      try (Socket first = new Socket(InetAddress.getByName("127.0.0.1"), flow.port())) {
        var out = first.getOutputStream();
        for (String n : new String[] {"p1", "p2", "p3", "p4", "p5"}) {
          out.write((n + pad + "\n").getBytes(StandardCharsets.UTF_8));
        }
        out.flush();
        BehindFlow.await(() -> flow.figures().open() == 1, Duration.ofSeconds(10));
        Thread.sleep(500);
        flow.behind();

        // every connection sends one frame of exactly the largest size (64 KiB, then LF)
        byte[] frame = new byte[LIMIT + 1];
        java.util.Arrays.fill(frame, (byte) 'y');
        frame[LIMIT] = '\n';
        List<Socket> held = new ArrayList<>();
        List<Thread> writers = new ArrayList<>();
        for (int i = 0; i < connections - 1; i++) {
          Socket s = new Socket(InetAddress.getByName("127.0.0.1"), flow.port());
          held.add(s);
          writers.add(
              Thread.ofVirtual()
                  .start(() -> {
                    try {
                      s.getOutputStream().write(frame);
                      s.getOutputStream().flush();
                    } catch (Exception e) {
                      System.out.println("write failed: " + e);
                    }
                  }));
        }
        for (Thread t : writers) t.join(30_000);
        Thread.sleep(5_000); // the flow stays behind: every frame is offered again and again
        System.out.println(
            "BEHIND open="
                + flow.figures().open()
                + " accepted="
                + flow.figures().accepted()
                + " refusedConnections="
                + flow.figures().refused()
                + " refusedEmits="
                + flow.refused()
                + " heapUsedMiB="
                + (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory())
                    / (1024 * 1024)
                + " maxMiB="
                + Runtime.getRuntime().maxMemory() / (1024 * 1024));
        if (relieve) {
          // every frame of every connection still open, and the five of the first
          long expected = 5 + flow.figures().open() - 1;
          flow.relieve();
          long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
          while (BehindFlow.Gate.TAKEN.size() < expected && System.nanoTime() < end) {
            Thread.sleep(50);
          }
          System.out.println("RELIEVED taken=" + BehindFlow.Gate.TAKEN.size() + " of " + expected);
        }
        for (Socket s : held) s.close();
      }
    }
    System.out.println("SURVIVED");
  }
}
