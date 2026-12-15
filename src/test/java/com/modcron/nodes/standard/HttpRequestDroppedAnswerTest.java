// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * HTTP Request's stream output when the far end ends the connection before the answer's end while
 * the node behind it reads nothing: once that node reads, every line the far end sent is passed on,
 * then the error, which counts them all.
 */
class HttpRequestDroppedAnswerTest {
  @TempDir Path area;
  StreamFlows f;

  /** Lines of 1 KB, more of them than the stream between the two nodes holds. */
  static final int LINE = 1024;

  static final int LINES = 192;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  /** Reads nothing until the test opens it; then reads its stream to the end, counting bytes. */
  @NodeType(id = "dropped-test-held", name = "Held", outputs = {}, streamInputs = {"in"})
  public static class Held implements ProcessNode<NoConfig>, StreamNode<NoConfig> {
    static volatile CountDownLatch reached = new CountDownLatch(1);
    static volatile CountDownLatch open = new CountDownLatch(1);
    static volatile CountDownLatch done = new CountDownLatch(1);
    static final AtomicLong read = new AtomicLong();

    static void reset() {
      reached = new CountDownLatch(1);
      open = new CountDownLatch(1);
      done = new CountDownLatch(1);
      read.set(0);
    }

    @Override
    public Outputs onMessage(Message in, NodeHost<NoConfig> host) {
      return Outputs.none();
    }

    @Override
    public void onStream(StreamIn in, StreamOuts outs, StreamHost<NoConfig> host) throws Exception {
      reached.countDown();
      open.await();
      byte[] b = new byte[8192];
      try {
        for (int r; (r = in.body().read(b)) >= 0; ) read.addAndGet(r);
      } finally {
        done.countDown();
      }
    }
  }

  @Test
  void everyLineThatArrivedBeforeTheFarEndDroppedTheConnectionIsPassedOnThenTheError()
      throws Exception {
    Held.reset();
    ServerSocket ss = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
    CountDownLatch dropNow = new CountDownLatch(1);
    CountDownLatch dropped = new CountDownLatch(1);
    Thread far =
        Thread.ofVirtual()
            .start(
                () -> {
                  try (ss;
                      Socket s = ss.accept()) {
                    var in =
                        new java.io.BufferedReader(new java.io.InputStreamReader(s.getInputStream()));
                    for (String l; (l = in.readLine()) != null && !l.isEmpty(); ) {}
                    OutputStream o = s.getOutputStream();
                    o.write(("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n"
                            + "Transfer-Encoding: chunked\r\n\r\n").getBytes());
                    byte[] line = new byte[LINE];
                    Arrays.fill(line, (byte) 'x');
                    line[LINE - 1] = '\n';
                    for (int i = 0; i < LINES; i++) {
                      o.write((Integer.toHexString(LINE) + "\r\n").getBytes());
                      o.write(line);
                      o.write("\r\n".getBytes());
                    }
                    o.flush();
                    dropNow.await(30, TimeUnit.SECONDS);
                    s.shutdownOutput(); // the connection ends with the answer's last chunk unsent
                  } catch (Exception e) {
                    // the test sees what the node says
                  } finally {
                    dropped.countDown();
                  }
                });
    f =
        new StreamFlows(area, b -> b.nodeTypes(HttpRequestNode.class, Held.class))
            .node(
                "get",
                "http-request",
                Map.of("url", "http://127.0.0.1:" + ss.getLocalPort() + "/s", "answerAs", "stream"))
            .node("held", "dropped-test-held", Map.of())
            .sink("error")
            .wire("start", "out", "get")
            .pipe("get", "stream", "held", "in")
            .wire("get", "error", "error");
    f.deploy();
    f.fire(Map.of());
    assertThat(Held.reached.await(30, TimeUnit.SECONDS)).isTrue();
    // the far end ends the connection while the node behind has read nothing: the stream between
    // the nodes is full and the rest waits in HTTP Request and on the connection
    dropNow.countDown();
    assertThat(dropped.await(30, TimeUnit.SECONDS)).isTrue();
    far.join(Duration.ofSeconds(10));
    Held.open.countDown();
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what())
        .contains("The answer broke off after ")
        .contains("closed the connection before the answer ended");
    long all = (long) LINE * LINES;
    assertThat(err.error().details().get("bytes").asLong()).isEqualTo(all);
    assertThat(Held.done.await(30, TimeUnit.SECONDS)).isTrue();
    assertThat(Held.read.get()).isEqualTo(all);
  }
}
