// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Small QoS 2 messages of a kept session read without room of their own, at the read gate: only
 * while no message waits for the flow, together at most what the client itself holds, and with
 * nothing to give back.
 */
class MqttReadGateUncountedTest {
  /** What each message here counts for: eight of them are {@link MqttShared#CLIENT_BYTES}. */
  private static final int EACH = 8 * 1024;

  private final MqttReadGateTest.Place place = new MqttReadGateTest.Place(EACH);
  private final AtomicBoolean idle = new AtomicBoolean(true);
  private final AtomicInteger waits = new AtomicInteger();
  private MqttReadGate gate;
  private long savedWait;
  private int savedKeepAlive;

  @BeforeEach
  void start() {
    savedWait = MqttReadGate.ownRoomWaitMillis;
    savedKeepAlive = MqttShared.keepAliveSeconds;
    MqttReadGate.ownRoomWaitMillis = 200;
    MqttShared.keepAliveSeconds = 60;
    gate = new MqttReadGate(() -> place);
    gate.countsSmallHeld = true;
    gate.nothingWaitsForFlow = idle::get;
    gate.ownHeld = () -> 0;
    gate.waitsForOwnRoom = (bytes, wait) -> waits.incrementAndGet();
  }

  @AfterEach
  void restore() {
    MqttReadGate.ownRoomWaitMillis = savedWait;
    MqttShared.keepAliveSeconds = savedKeepAlive;
  }

  /** Reads one QoS 2 message that counts for this many bytes; the message, as the client has it. */
  private Object read(int counted) throws IOException {
    int length = counted - (int) MqttReadGate.HELD_EXTRA_BYTES;
    byte[] wire = MqttReadGateTest.publish("plant/a", 2, length - "plant/a".length() - 4);
    byte[] body = MqttReadGateTest.readPacket(gate.watch(new ByteArrayInputStream(wire)));
    assertThat(body).hasSize(length);
    Object message = new Object();
    gate.decoded(message);
    return message;
  }

  private void assertNotRead(int counted) {
    assertThatThrownBy(() -> read(counted)).isInstanceOf(MqttReadGate.NotRead.class);
  }

  @Test
  void upToExactlyWhatTheClientHoldsIsReadWithoutRoom() throws Exception {
    read(EACH); // takes all the room there is
    for (int i = 0; i < MqttShared.CLIENT_BYTES / EACH; i++) read(EACH);
    assertThat(place.held.get()).as("only the first took room").isEqualTo(EACH);
    assertThat(waits.get()).as("none waited").isZero();
    assertNotRead(EACH);
  }

  @Test
  void oneByteMoreThanTheClientHoldsIsNotRead() throws Exception {
    read(EACH);
    for (int i = 1; i < MqttShared.CLIENT_BYTES / EACH; i++) read(EACH);
    assertNotRead(EACH + 1);
    read(EACH);
  }

  @Test
  void whileAMessageWaitsForTheFlowNoneIsReadWithoutRoom() throws Exception {
    read(EACH);
    idle.set(false);
    assertNotRead(EACH);
    assertThat(waits.get()).as("it waited for its connection's own room").isEqualTo(1);
  }

  /** The room that was taken has gone to others; what is left on this connection took none. */
  @Test
  void withOnlyMessagesWithoutRoomHeldTheNextIsReadAtOnce() throws Exception {
    Object counted = read(EACH);
    read(EACH);
    gate.handedOver(counted);
    place.held.set(place.room);
    read(EACH);
    assertThat(waits.get()).as("read at once").isZero();
    assertThat(gate.refusals()).isZero();
  }

  @Test
  void aMessageWaitingForRoomIsReadOnceNoneWaitsForTheFlow() throws Exception {
    MqttReadGate.ownRoomWaitMillis = 10_000;
    read(EACH);
    idle.set(false);
    gate.waitsForOwnRoom = (bytes, wait) -> idle.set(true); // the flow takes the last one now
    long began = System.nanoTime();
    read(EACH);
    assertThat((System.nanoTime() - began) / 1_000_000).as("not the whole wait").isLessThan(5_000);
    assertThat(place.held.get()).as("without room of its own").isEqualTo(EACH);
  }

  @Test
  void aMessageReadWithoutRoomBringsNoneAndGivesNoneBack() throws Exception {
    Object counted = read(EACH);
    Object uncounted = read(EACH);
    assertThat(gate.heldRoom(uncounted)).as("it brings no room").isNull();
    gate.handedOver(uncounted);
    assertThat(place.held.get()).as("the room of the other one stays").isEqualTo(EACH);
    assertThat(gate.heldRoom(counted)).isEqualTo(new MqttReadGate.HeldRoom(place, EACH));
  }

  /** The node stops: a small message still arriving is no message "not read", a large one is. */
  @Test
  void atAnOrdinaryEndASmallMessageIsReadWithoutAWord() throws Exception {
    gate = new MqttReadGate(() -> MqttReadGate.GIVEN_BACK);
    gate.countsSmallHeld = true;
    var closing = new AtomicInteger();
    gate.beforeNotRead = closing::incrementAndGet;
    read(EACH);
    assertThat(gate.refusals()).isZero();
    assertThat(gate.lastRefusal()).isNull();
    assertThat(closing.get()).isZero();
    assertNotRead(100_000);
  }
}
