// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The files of QoS 2 messages, and who may use them, without a broker: {@link MqttQos2Store},
 * {@link MqttQos2Persistence} and {@link MqttQos2Restore}. {@link MqttQos2StoreTest} has the same
 * through a session.
 */
class MqttQos2FilesTest {
  @TempDir Path serverFolder;

  private MqttQos2Store store;

  /** What the broker said of the session at the current connect. */
  private boolean sessionPresent;

  private MqttQos2Persistence persistence;

  @BeforeEach
  void start() throws Exception {
    store = new MqttQos2Store(serverFolder, "tcp://broker:1883", "client");
    persistence = persistence();
    persistence.open("client", "tcp://broker:1883"); // as the client does before it uses it
  }

  private MqttQos2Persistence persistence() {
    return new MqttQos2Persistence(
        store,
        new MqttQos2Persistence.Events() {
          @Override
          public void notWritten(String topic, long bytes, Exception why) {
            throw new AssertionError(why);
          }

          @Override
          public void writtenAgain() {}

          @Override
          public boolean sessionPresent() {
            return sessionPresent;
          }
        });
  }

  private static MqttPublish message(int id, byte[] payload) {
    MqttMessage m = new MqttMessage(payload);
    m.setQos(2);
    MqttPublish p = new MqttPublish("plant/1", m);
    p.setMessageId(id);
    return p;
  }

  private void write(int id, byte[] payload) throws Exception {
    MqttPublish p = message(id, payload);
    store.write(id, p.getHeaderBytes(), p.getPayloadBytes());
  }

  /** The client received a message. */
  private void receive(int id, String text) throws Exception {
    persistence.put("r-" + id, message(id, text.getBytes()));
  }

  private String text(String name) throws Exception {
    return new String(store.read(name, store.head(name)).getMessage().getPayload());
  }

  private static byte[] random(int length) {
    byte[] b = new byte[length];
    new Random(length).nextBytes(b);
    return b;
  }

  // The files

  /** From 2,097,152 bytes on, the packet's length takes four bytes. */
  @Test
  void aMessageOfThreeMegabytesIsReadAsItWasWritten() throws Exception {
    byte[] payload = random(3_000_000);
    write(7, payload);

    MqttQos2Store.Head head = store.head("7.publish");

    assertThat(head.payloadLength()).isEqualTo(payload.length);
    assertThat(head.id()).isEqualTo(7);
    assertThat(Arrays.equals(store.read("7.publish", head).getMessage().getPayload(), payload))
        .isTrue();
  }

  @Test
  void aFileCutShortAfterItsHeadWasReadIsNotHandedOver() throws Exception {
    write(7, random(100_000));
    MqttQos2Store.Head head = store.head("7.publish");
    try (var file =
        Files.newByteChannel(store.folder().resolve("7.publish"), StandardOpenOption.WRITE)) {
      file.truncate(90_000);
    }

    assertThatThrownBy(() -> store.read("7.publish", head))
        .isInstanceOf(MqttQos2Store.NotWhole.class)
        .hasMessage("cut short");
  }

  @Test
  void aFileWithMoreThanItsMessageIsNotHandedOver() throws Exception {
    write(7, random(100));
    Files.write(store.folder().resolve("7.publish"), new byte[1], StandardOpenOption.APPEND);

    assertThatThrownBy(() -> store.head("7.publish")).isInstanceOf(MqttQos2Store.NotWhole.class);
  }

  @Test
  void clearDeletesEveryFileAndCountsTheMessagesOnly() throws Exception {
    write(1, random(10));
    write(2, random(10));
    store.setAside(2);
    Files.write(store.folder().resolve("3.part"), new byte[10]);

    assertThat(store.clear()).isEqualTo(2);
    assertThat(store.folder()).doesNotExist();
  }

  /** One that is not whole comes too: left behind, nobody would hear of it. */
  @Test
  void anotherSessionsMessagesAreSetAsideHereAndItsFolderIsGone() throws Exception {
    write(1, random(10));
    write(2, random(10));
    write(3, random(10));
    Files.write(store.folder().resolve("2.publish"), new byte[] {0x34, 100, 0});
    Files.write(store.folder().resolve("4.part"), new byte[10]);
    var other = new MqttQos2Store(serverFolder, "tcp://broker:1883", "other");
    String from = store.folder().getFileName().toString();

    assertThat(other.takeOver(serverFolder, from, "elsewhere"::equals))
        .as("only the one that is not whole: nobody wants the others")
        .isEqualTo(1);
    assertThat(store.ids()).containsExactly(1, 3);
    assertThat(other.takeOver(serverFolder, from, "plant/1"::equals)).isEqualTo(2);

    assertThat(other.aside()).hasSize(3);
    assertThat(store.folder()).doesNotExist();
  }

  /** Packet ids start again at 1, so they do not say which message came first. */
  @Test
  void messagesSetAsideAreInTheOrderTheyWereWritten() throws Exception {
    int[] written = {65_535, 2, 1, 10, 9};
    for (int i = 0; i < written.length; i++) {
      write(written[i], ("m" + i).getBytes());
      Files.setLastModifiedTime(
          store.folder().resolve(written[i] + ".publish"),
          java.nio.file.attribute.FileTime.fromMillis(1_000_000L * (i + 1)));
    }
    store.setAside(1); // the third one, of a session that is gone
    var other = new MqttQos2Store(serverFolder, "tcp://broker:1883", "other");

    other.takeOver(serverFolder, store.folder().getFileName().toString(), t -> true);

    var texts = new java.util.ArrayList<String>();
    for (String name : other.aside()) {
      texts.add(new String(other.read(name, other.head(name)).getMessage().getPayload()));
    }
    assertThat(texts).containsExactly("m0", "m1", "m2", "m3", "m4");
  }

  @Test
  void messagesWrittenInTheSameMillisecondAreInTheOrderOfTheirPacketIds() throws Exception {
    for (int id : new int[] {10, 9, 100, 1, 11, 2}) {
      write(id, ("m" + id).getBytes());
      Files.setLastModifiedTime(
          store.folder().resolve(id + ".publish"),
          java.nio.file.attribute.FileTime.fromMillis(1_000_000L));
    }
    var other = new MqttQos2Store(serverFolder, "tcp://broker:1883", "other");

    other.takeOver(serverFolder, store.folder().getFileName().toString(), t -> true);

    var ids = new java.util.ArrayList<Integer>();
    for (String name : other.aside()) {
      ids.add(other.head(name).id());
    }
    assertThat(ids).containsExactly(1, 2, 9, 10, 11, 100);
  }

  /** The name comes from the node's context, which a flow may write. */
  @Test
  void onlyAFolderNamedAsASessionsIsTakenOver() throws Exception {
    write(1, random(10));
    java.nio.file.Path elsewhere = Files.createDirectory(serverFolder.resolve("elsewhere"));
    Files.copy(store.folder().resolve("1.publish"), elsewhere.resolve("1.publish"));

    assertThat(store.takeOver(serverFolder, "../elsewhere", t -> true)).isZero();

    assertThat(elsewhere.resolve("1.publish")).exists();
    assertThat(store.aside()).isEmpty();
  }

  @Test
  void anAddressAndAClientIdThatReadTheSameTogetherHaveTheirOwnFolders() {
    assertThat(new MqttQos2Store(serverFolder, "ab", "c").folder())
        .isNotEqualTo(new MqttQos2Store(serverFolder, "a", "bc").folder());
  }

  // What the client keeps

  @Test
  void aNewMessageWithTheIdOfOneFromASessionThatIsGoneSetsThatOneAside() throws Exception {
    write(7, "earlier".getBytes());
    persistence.connecting();

    receive(7, "new");

    assertThat(store.aside()).hasSize(1);
    assertThat(text(store.aside().getFirst())).isEqualTo("earlier");
    assertThat(text("7.publish")).isEqualTo("new");
  }

  @Test
  void inASessionTheBrokerStillHasAMessageSentAgainReplacesItsFile() throws Exception {
    sessionPresent = true;
    write(7, "earlier".getBytes());
    persistence.connecting();

    receive(7, "again");

    assertThat(store.aside()).isEmpty();
    assertThat(text("7.publish")).isEqualTo("again");
  }

  @Test
  void aMessageSentTwiceInOneConnectionIsNotSetAside() throws Exception {
    persistence.connecting();

    receive(7, "first");
    receive(7, "again");

    assertThat(store.aside()).isEmpty();
  }

  @Test
  void aMessageOfTheConnectionBeforeIsSetAsideOnceItsSessionIsGone() throws Exception {
    persistence.connecting();
    receive(7, "earlier");
    persistence.connecting();

    receive(7, "new");

    assertThat(store.aside()).hasSize(1);
    assertThat(text(store.aside().getFirst())).isEqualTo("earlier");
  }

  @Test
  void aSessionThatIsGoneLeavesTheMessagesOfThisConnectionUnderTheirIds() throws Exception {
    write(3, "earlier".getBytes());
    persistence.connecting();
    receive(4, "new");

    persistence.sessionGone();

    assertThat(store.ids()).containsExactly(4);
    assertThat(store.aside()).hasSize(1);
    assertThat(text(store.aside().getFirst())).isEqualTo("earlier");
  }

  @Test
  void theClientHasOnlyWhatItReceivedAndHasNotFinished() throws Exception {
    write(6, "of an earlier client".getBytes());
    sessionPresent = true;
    persistence.connecting();
    receive(7, "a");
    receive(8, "b");

    assertThat(persistence.inClient(6)).isFalse();
    assertThat(persistence.inClient(7)).isTrue();

    persistence.remove("r-7");
    assertThat(persistence.inClient(7)).isFalse();
    assertThat(persistence.inClient(8)).isTrue();
    assertThat(store.ids()).containsExactly(6, 8);

    persistence.clear();
    assertThat(persistence.inClient(8)).isFalse();
    assertThat(store.folder()).doesNotExist();
  }

  // What waits on disk

  /** Room for every message, up to {@code capacity} each; -1: not known. */
  private static MqttQos2Restore.Room room(long capacity) {
    return new MqttQos2Restore.Room() {
      @Override
      public MqttQos2Restore.Held take(long bytes) {
        return new MqttQos2Restore.Held(null, bytes);
      }

      @Override
      public long capacity() {
        return capacity;
      }
    };
  }

  @Test
  void aPubrelSentAgainOnANewConnectionReplacesTheOneBefore() throws Exception {
    write(7, "a".getBytes());
    var restore = new MqttQos2Restore(store);
    restore.released(7, 1);

    restore.released(7, 2);

    MqttQos2Restore.Loaded loaded = restore.next(2, topic -> true, false, room(-1)).loaded();
    assertThat(loaded).isNotNull();
    assertThat(loaded.entry().generation).isEqualTo(2);
  }

  @Test
  void aPubrelSentTwiceOnOneConnectionWaitsOnce() throws Exception {
    write(7, "a".getBytes());
    var restore = new MqttQos2Restore(store);

    restore.released(7, 1);
    restore.released(7, 1);

    restore.remove(restore.next(1, topic -> true, false, room(-1)).loaded().entry());
    assertThat(restore.isEmpty()).isTrue();
  }

  @Test
  void onlyAMessageLargerThanTheMostRoomThereCouldBeCanNeverFit() throws Exception {
    write(7, new byte[1000]);
    var restore = new MqttQos2Restore(store);
    restore.released(7, 1);
    long needs = MqttShared.frameBytes(1000, "plant/1");

    MqttQos2Restore.Found tooSmall = restore.next(1, topic -> true, false, room(needs - 1));
    MqttQos2Restore.Found exact = restore.next(1, topic -> true, false, room(needs));

    assertThat(tooSmall.never()).hasSize(1);
    assertThat(tooSmall.loaded()).isNull();
    assertThat(exact.never()).isEmpty();
    assertThat(exact.loaded()).isNotNull();
  }

  /** Kept, it would be missing from the server's connections memory until the connection ends. */
  @ParameterizedTest
  @ValueSource(strings = {"cut short", "deleted", "unreadable"})
  void aFileThatFailsAfterItsRoomWasTakenGivesTheRoomBack(String failure) throws Exception {
    write(7, new byte[1000]);
    Path file = store.folder().resolve("7.publish");
    var restore = new MqttQos2Restore(store);
    restore.released(7, 1);
    var share = new MqttNotReadLossTest.CountedShare(10_000);
    var lease = share.open(null);
    var taken = new AtomicLong();
    var room =
        new MqttQos2Restore.Room() {
          @Override
          public MqttQos2Restore.Held take(long bytes) {
            assertThat(lease.take(bytes)).isTrue();
            taken.set(share.used.get());
            try {
              if (failure.equals("cut short")) {
                Files.write(file, Arrays.copyOf(Files.readAllBytes(file), 500));
              } else {
                Files.delete(file);
                if (failure.equals("unreadable")) {
                  Files.createDirectory(file); // opens, and cannot be read
                }
              }
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            }
            return new MqttQos2Restore.Held(lease, bytes);
          }

          @Override
          public long capacity() {
            return -1;
          }
        };

    MqttQos2Restore.Found found = restore.next(1, topic -> true, false, room);

    assertThat(found.loaded()).isNull();
    assertThat(found.broken()).hasSize(failure.equals("cut short") ? 1 : 0);
    assertThat(found.unreadable() != null).isEqualTo(failure.equals("unreadable"));
    assertThat(taken.get()).as("room was taken").isPositive();
    assertThat(share.used.get()).as("and given back").isZero();
  }

  /** Waiting on, it would be looked for about once a second for as long as the connection lasts. */
  @Test
  void aMessageWhoseFileIsGoneNoLongerWaits() throws Exception {
    write(7, "a".getBytes());
    write(8, "b".getBytes());
    var restore = new MqttQos2Restore(store);
    restore.released(7, 1);
    restore.released(8, 1);
    Files.delete(store.folder().resolve("7.publish"));

    MqttQos2Restore.Found found = restore.next(1, topic -> true, false, room(-1));

    assertThat(found.loaded().entry().id).as("the next one is found").isEqualTo(8);
    assertThat(found.broken()).isEmpty();
    restore.remove(found.loaded().entry());
    assertThat(restore.isEmpty()).isTrue();
  }

  /** A thread of the client can outlive its close; by then the file may be another connection's. */
  @Test
  void afterItsEndAConnectionWritesNoMessage() throws Exception {
    receive(1, "first");

    persistence.end();

    assertThatThrownBy(() -> receive(2, "late"))
        .as("not confirmed to the broker")
        .isInstanceOf(org.eclipse.paho.client.mqttv3.MqttPersistenceException.class);
    assertThat(store.ids()).containsExactly(1);
  }
}
