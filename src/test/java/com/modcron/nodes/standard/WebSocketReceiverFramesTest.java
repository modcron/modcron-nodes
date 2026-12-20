// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PipedInputStream;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.eclipse.paho.client.mqttv3.internal.websocket.WebSocketReceiver;
import org.junit.jupiter.api.Test;

/**
 * The patched Paho WebSocketReceiver over piped streams: what a broker sends in WebSocket frames
 * reaches the MQTT reader whole and in order, whatever the frame's length form (7-bit, 16-bit,
 * 64-bit), masked or not; a close frame ends the stream; anything else (another opcode, a length
 * past 2^63, the connection ending inside a frame) ends it without passing that frame on.
 */
class WebSocketReceiverFramesTest {

  /** A frame: FIN set, this opcode, the length in its shortest form, masked with {@code mask}. */
  static byte[] frame(int opcode, byte[] payload, byte[] mask) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(0x80 | opcode);
    int m = mask == null ? 0 : 0x80;
    int n = payload.length;
    if (n <= 125) {
      out.write(m | n);
    } else if (n <= 0xFFFF) {
      out.write(m | 126);
      out.write(n >> 8);
      out.write(n & 0xFF);
    } else {
      out.write(m | 127);
      for (int i = 7; i >= 0; i--) out.write((int) (((long) n >> (8 * i)) & 0xFF));
    }
    if (mask != null) {
      out.writeBytes(mask);
      byte[] masked = payload.clone();
      for (int i = 0; i < n; i++) masked[i] ^= mask[i & 3];
      out.writeBytes(masked);
    } else {
      out.writeBytes(payload);
    }
    return out.toByteArray();
  }

  static byte[] binary(byte[] payload) {
    return frame(2, payload, null);
  }

  /** Bytes 0, 1, 2 … of this length, so a shift or a lost byte shows. */
  static byte[] counting(int n, int start) {
    byte[] b = new byte[n];
    for (int i = 0; i < n; i++) b[i] = (byte) (start + i * 7);
    return b;
  }

  static byte[] concat(byte[]... parts) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (byte[] p : parts) out.writeBytes(p);
    return out.toByteArray();
  }

  /** What the receiver passed on, how its stream ended, whether it stopped, and reads past the end. */
  record Run(byte[] passed, boolean endedCleanly, boolean stillRunning, int readsPastEnd) {}

  /** The socket's stream: counts the reads made after it has said it ended. */
  static final class Socket extends ByteArrayInputStream {
    volatile boolean ended;
    volatile int readsPastEnd;

    Socket(byte[] b) {
      super(b);
    }

    private int seen(int r) {
      if (ended) readsPastEnd++;
      if (r < 0) ended = true;
      return r;
    }

    @Override
    public synchronized int read() {
      return seen(super.read());
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) {
      return seen(super.read(b, off, len));
    }
  }

  static Run receive(byte[] wire) throws Exception {
    PipedInputStream mqtt = new PipedInputStream(1 << 20);
    Socket socket = new Socket(wire);
    WebSocketReceiver r = new WebSocketReceiver(socket, mqtt);
    r.start("ws-receiver-test");
    CompletableFuture<Run> read =
        CompletableFuture.supplyAsync(
            () -> {
              ByteArrayOutputStream got = new ByteArrayOutputStream();
              byte[] buf = new byte[4096];
              boolean clean;
              try {
                for (int n; (n = mqtt.read(buf)) >= 0; ) got.write(buf, 0, n);
                clean = true; // the receiver closed its end
              } catch (IOException e) {
                clean = false; // its thread died without closing it
              }
              return new Run(got.toByteArray(), clean, false, 0);
            });
    Run run = read.get(20, TimeUnit.SECONDS);
    for (int i = 0; i < 200 && r.isRunning(); i++) Thread.sleep(10);
    return new Run(run.passed(), run.endedCleanly(), r.isRunning(), socket.readsPastEnd);
  }

  @Test
  void framesOfEveryLengthFormArriveWholeAndInOrder() throws Exception {
    byte[] a = counting(125, 1); // the 7-bit form, at its largest
    byte[] b = counting(126, 2); // the 16-bit form, at its smallest
    byte[] c = counting(65_535, 3); // the 16-bit form, at its largest
    byte[] d = counting(65_536, 4); // the 64-bit form, at its smallest
    byte[] e = counting(0, 5);
    Run run = receive(concat(binary(a), binary(b), binary(c), binary(d), binary(e)));
    assertThat(run.passed()).isEqualTo(concat(a, b, c, d, e));
    assertThat(run.endedCleanly()).isTrue();
  }

  @Test
  void aMaskedFrameIsUnmasked() throws Exception {
    byte[] p = counting(70_000, 9);
    byte[] q = counting(300, 11);
    Run run =
        receive(
            concat(
                frame(2, p, new byte[] {0x12, 0x34, 0x56, 0x78}),
                frame(2, q, new byte[] {(byte) 0xA1, 0x00, (byte) 0xFF, 0x5E})));
    assertThat(run.passed()).isEqualTo(concat(p, q));
  }

  @Test
  void aCloseFrameEndsTheStreamAndWhatFollowsIsNotPassedOn() throws Exception {
    byte[] before = counting(200, 1);
    Run run = receive(concat(binary(before), frame(8, new byte[0], null), binary(counting(50, 2))));
    assertThat(run.passed()).isEqualTo(before);
    assertThat(run.endedCleanly()).isTrue();
    assertThat(run.stillRunning()).isFalse();
  }

  @Test
  void anotherOpcodeIsRefusedAndItsPayloadNotPassedOn() throws Exception {
    for (int opcode : new int[] {1, 9, 10, 0}) {
      byte[] before = counting(10, opcode);
      Run run =
          receive(concat(binary(before), frame(opcode, "abc".getBytes(), null), binary(counting(20, 3))));
      assertThat(run.passed()).as("opcode " + opcode).isEqualTo(before);
      assertThat(run.endedCleanly()).as("opcode " + opcode).isTrue();
      assertThat(run.stillRunning()).as("opcode " + opcode).isFalse();
    }
  }

  @Test
  void aLengthPastTwoToTheSixtyThirdIsRefused() throws Exception {
    byte[] before = counting(10, 1);
    byte[] huge = {(byte) 0x82, 127, (byte) 0x80, 0, 0, 0, 0, 0, 0, 1};
    Run run = receive(concat(binary(before), huge, binary(counting(20, 2))));
    assertThat(run.passed()).isEqualTo(before);
    assertThat(run.endedCleanly()).isTrue();
    assertThat(run.stillRunning()).isFalse();
  }

  @Test
  void theConnectionEndingInsideAFrameHeaderEndsTheStream() throws Exception {
    byte[] before = counting(10, 1);
    for (byte[] cut :
        new byte[][] {{(byte) 0x82}, {(byte) 0x82, 126, 1}, {(byte) 0x82, 127, 0, 0, 0}, {(byte) 0x82, (byte) 0x85, 1, 2}}) {
      Run run = receive(concat(binary(before), cut));
      assertThat(run.passed()).isEqualTo(before);
      assertThat(run.endedCleanly()).isTrue();
      assertThat(run.stillRunning()).isFalse();
      assertThat(run.readsPastEnd()).as("refused at the end, not read on").isZero();
    }
  }

  @Test
  void theConnectionEndingInsideAPayloadEndsTheStream() throws Exception {
    byte[] whole = binary(counting(10_000, 1));
    byte[] cut = java.util.Arrays.copyOf(whole, 4 + 5_000);
    Run run = receive(cut);
    assertThat(run.passed().length).isLessThanOrEqualTo(5_000);
    assertThat(run.endedCleanly()).isTrue();
    assertThat(run.stillRunning()).isFalse();
    assertThat(run.readsPastEnd()).as("refused at the end, not read on").isZero();
  }
}
