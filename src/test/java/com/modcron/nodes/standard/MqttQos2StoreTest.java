// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ConnectionLease;
import com.modcron.node.Message;
import com.modcron.node.NodeConnections;
import com.modcron.node.Overloaded;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.DoubleSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The QoS 2 messages MQTT In keeps on disk with 'Keep messages while away': when they are written
 * and deleted, and how the ones an earlier client left are handed over.
 */
class MqttQos2StoreTest {

  /** A broker stand-in with one kept session of QoS 2 messages, sent without a window. */
  static final class SessionBroker implements AutoCloseable {
    private record Sent(String topic, byte[] payload, boolean released) {}

    final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    /** Each PUBCOMP received, as "connect number:packet id". */
    final List<String> pubcomps = new CopyOnWriteArrayList<>();
    /** The packet id of each PUBACK received. */
    final List<Integer> pubacks = new CopyOnWriteArrayList<>();

    /** Each PUBREC received, as "connect number:packet id". */
    final List<String> pubrecs = new CopyOnWriteArrayList<>();
    private final Map<Integer, Sent> session = new LinkedHashMap<>();
    private boolean hasSession;
    private int connects;
    private Socket current;

    SessionBroker() throws IOException {
      Thread.ofVirtual().start(this::acceptLoop);
    }

    String url() {
      return "tcp://127.0.0.1:" + server.getLocalPort();
    }

    synchronized int connects() {
      return connects;
    }

    synchronized void publish(int id, String topic, byte[] payload) throws IOException {
      session.put(id, new Sent(topic, payload, false));
      send(publishPacket(id, topic, payload));
    }

    /** Messages the broker has had the PUBREC for: it sends only their PUBREL from now on. */
    synchronized long released() {
      return session.values().stream().filter(Sent::released).count();
    }

    synchronized void forgetSession() {
      session.clear();
      hasSession = false;
    }

    /** A new session with this message in it, sent right after the CONNACK of the next connect. */
    synchronized void newSessionWith(int id, String topic, byte[] payload) {
      forgetSession();
      session.put(id, new Sent(topic, payload, false));
    }

    /** As if the PUBREC of this message had not reached the broker: it sends the message again. */
    synchronized void pubrecLost(int id) {
      session.computeIfPresent(id, (i, m) -> new Sent(m.topic(), m.payload(), false));
    }

    /** As if an earlier client had sent the PUBREC of this message. */
    synchronized void alreadyReleased(int id) {
      hasSession = true;
      session.put(id, new Sent("old", new byte[0], true));
    }

    /** Ends each new connection before it answers. */
    volatile boolean away;

    final AtomicInteger triesWhileAway = new AtomicInteger();

    /** Refuses each sign-in, as one with the wrong password. */
    volatile boolean refusesSignIn;

    final AtomicInteger refused = new AtomicInteger();

    /** Answers no PUBREC: a message stays received and not released. */
    volatile boolean withholdsPubrel;

    /** Sends nothing of the session at a connect: {@link #sendPubrel} does. */
    volatile boolean silentAtConnect;

    synchronized void sendAtQos1(int id, String topic) throws IOException {
      byte[] p = publishPacket(id, topic, new byte[10]);
      p[0] = 0x32;
      send(p);
    }

    synchronized void sendPubrel(int id) throws IOException {
      send(ack(0x62, id));
    }

    synchronized void cut() throws IOException {
      current.close();
    }

    private void acceptLoop() {
      try {
        while (true) {
          Socket s = server.accept();
          if (away) {
            s.close();
            triesWhileAway.incrementAndGet();
            continue;
          }
          Thread.ofVirtual().start(() -> serve(s));
        }
      } catch (IOException e) {
        // closed
      }
    }

    private synchronized void send(byte[]... packets) throws IOException {
      OutputStream out = current.getOutputStream();
      for (byte[] p : packets) {
        out.write(p);
      }
      out.flush();
    }

    private void serve(Socket s) {
      try (s) {
        var in = new DataInputStream(s.getInputStream());
        int number = 0;
        while (true) {
          int first = in.read();
          if (first < 0) {
            return;
          }
          int length = 0;
          int shift = 0;
          int b;
          do {
            b = in.readUnsignedByte();
            length |= (b & 0x7f) << shift;
            shift += 7;
          } while ((b & 0x80) != 0);
          byte[] body = in.readNBytes(length);
          synchronized (this) {
            switch (first >> 4) {
              case 1 -> {
                if (refusesSignIn) {
                  s.getOutputStream().write(new byte[] {0x20, 2, 0, 4});
                  refused.incrementAndGet();
                  return;
                }
                number = ++connects;
                current = s;
                boolean clean = (body[7] & 2) != 0;
                if (clean) {
                  forgetSession();
                }
                send(new byte[] {0x20, 2, (byte) (hasSession ? 1 : 0), 0});
                hasSession = !clean;
                List<Map.Entry<Integer, Sent>> again =
                    silentAtConnect ? List.of() : List.copyOf(session.entrySet());
                for (var e : again) {
                  Sent m = e.getValue();
                  send(
                      m.released()
                          ? ack(0x62, e.getKey())
                          : publishPacket(e.getKey(), m.topic(), m.payload()));
                }
              }
              case 4 -> pubacks.add(id(body));
              case 5 -> {
                pubrecs.add(number + ":" + id(body));
                session.computeIfPresent(
                    id(body), (id, m) -> new Sent(m.topic(), m.payload(), true));
                if (!withholdsPubrel) {
                  send(ack(0x62, id(body)));
                }
              }
              case 7 -> {
                session.remove(id(body));
                pubcomps.add(number + ":" + id(body));
              }
              case 8 ->
                  send(new byte[] {(byte) 0x90, 3, body[0], body[1], body[body.length - 1]});
              case 12 -> send(new byte[] {(byte) 0xd0, 0});
              default -> {}
            }
          }
        }
      } catch (IOException e) {
        // the connection ended
      }
    }

    private static byte[] ack(int first, int id) {
      return new byte[] {(byte) first, 2, (byte) (id >> 8), (byte) id};
    }

    private static int id(byte[] b) {
      return (b[0] & 0xff) << 8 | b[1] & 0xff;
    }

    private static byte[] publishPacket(int id, String topic, byte[] payload) {
      byte[] t = topic.getBytes(StandardCharsets.UTF_8);
      var p = new ByteArrayOutputStream();
      p.write(0x34);
      int left = 2 + t.length + 2 + payload.length;
      do {
        p.write(left > 127 ? left & 0x7f | 0x80 : left);
        left >>= 7;
      } while (left > 0);
      p.write(t.length >> 8);
      p.write(t.length);
      p.writeBytes(t);
      p.write(id >> 8);
      p.write(id);
      p.writeBytes(payload);
      return p.toByteArray();
    }

    @Override
    public void close() throws IOException {
      server.close();
    }
  }

  @TempDir Path serverFolder;

  DoubleSupplier savedJitter;
  long savedStable;
  private long savedOwnRoomWait;
  private int savedKeepAlive;
  SessionBroker broker;
  MqttIn node;
  TestHost<MqttIn.Config> host;

  /** The server's connections memory, or null: a server that does not count it. */
  MqttNotReadLossTest.CountedShare share;

  /** What the share says it could ever give one connection; -1: not known. */
  long capacity = -1;

  /** A share that gives a place and cannot count bytes. */
  boolean cannotCount;

  /** Runs while a node hands a message to its flow. */
  volatile Runnable duringEmit;

  private ConnectionLease withCapacity(ConnectionLease lease) {
    return new ConnectionLease() {
      @Override
      public boolean take(long bytes) {
        if (cannotCount) {
          throw new UnsupportedOperationException();
        }
        return lease.take(bytes);
      }

      @Override
      public void give(long bytes) {
        lease.give(bytes);
      }

      @Override
      public long capacity() {
        return capacity;
      }

      @Override
      public void close() {
        lease.close();
      }
    };
  }

  @BeforeEach
  void start() throws Exception {
    savedJitter = MqttShared.jitter;
    savedStable = MqttShared.stableMillis;
    savedOwnRoomWait = MqttReadGate.ownRoomWaitMillis;
    savedKeepAlive = MqttShared.keepAliveSeconds;
    MqttShared.unitMillis = 50;
    MqttShared.jitter = () -> 1.0;
    broker = new SessionBroker();
  }

  @AfterEach
  void stop() throws Exception {
    MqttQos2Store.beforeWrite = null;
    MqttShared.beforeAck = null;
    MqttShared.betweenStopSteps = null;
    MqttShared.beforeSessionForget = null;
    MqttShared.diskFirstRestMillis = 60_000;
    if (node != null) {
      node.stop(host);
    }
    MqttShared.unitMillis = 1000;
    MqttShared.stableMillis = savedStable;
    usualPauses();
    MqttShared.jitter = savedJitter;
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    broker.close();
  }

  private MqttBroker service(boolean keep) {
    return new MqttBroker(broker.url(), "qos2-store", "anna", "s3cret", null, null, keep);
  }

  private <C extends Record> TestHost<C> host(C config, boolean keep) {
    TestHost<C> h =
        new TestHost<>(config) {
          @Override
          public NodeConnections connections() {
            return share != null ? need -> withCapacity(share.open(need)) : super.connections();
          }

          @Override
          public void emit(String output, Message message) {
            Runnable hook = duringEmit;
            if (hook != null) {
              hook.run();
            }
            super.emit(output, message);
          }
        };
    h.serverPluginData = serverFolder;
    h.services.put("b", service(keep));
    h.secrets.put("s3cret", "s3cret");
    return h;
  }

  private void startNode(boolean busy, boolean keep) throws Exception {
    host = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), keep);
    if (busy) {
      host.emitRefusal = new Overloaded(MqttWithoutLossTest.REASON);
    }
    node = new MqttIn();
    node.start(host);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
  }

  private void stopNode() throws Exception {
    node.stop(host);
    node = null;
    MqttNodesTest.awaitTrue("the client gone", () -> MqttShared.openConnections() == 0);
  }

  private boolean said(String words) {
    return host.logLines.stream().anyMatch(l -> l.contains(words));
  }

  private List<Path> files() throws IOException {
    try (Stream<Path> all = Files.walk(serverFolder)) {
      return all.filter(Files::isRegularFile)
          .filter(f -> !f.endsWith(MqttStoreLock.FILE) && !f.endsWith(MqttStoreLock.MARK))
          .sorted()
          .toList();
    }
  }

  /** The folders of sessions, empty ones included. */
  private List<Path> folders() throws IOException {
    Path mqtt = serverFolder.resolve("mqtt");
    if (!Files.isDirectory(mqtt)) {
      return List.of();
    }
    try (Stream<Path> all = Files.list(mqtt)) {
      return all.filter(Files::isDirectory).toList();
    }
  }

  private boolean noFolder() {
    try {
      return folders().isEmpty();
    } catch (IOException e) {
      return false; // deleted while it was listed
    }
  }

  private static List<String> topics(TestHost<?> h) {
    return h.emitted.stream()
        .map(e -> ((Message) e[1]).payload().path("topic").asString())
        .toList();
  }

  private static List<String> plant(int from, int to) {
    return IntStream.rangeClosed(from, to).mapToObj(i -> "plant/" + i).toList();
  }

  /** Leaves messages 1 to {@code count} on disk, their PUBREC sent, the node stopped. */
  private void leaveOnDisk(int count, int payload) throws Exception {
    startNode(true, true);
    for (int i = 1; i <= count; i++) {
      broker.publish(i, "plant/" + i, new byte[payload]);
    }
    MqttNodesTest.awaitTrue("every PUBREC", () -> broker.released() == count);
    stopNode();
    assertThat(files()).as("on disk after the stop").hasSize(count);
    assertThat(broker.pubcomps).as("none completed").isEmpty();
  }

  @Test
  void aMessageIsOnDiskUntilTheFlowTakesItAndTheFolderGoesWithTheLastOne() throws Exception {
    startNode(true, true);
    assertThat(folders()).as("no folder before the first message").isEmpty();
    broker.publish(1, "plant/1", "a".getBytes());
    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue("both received", () -> broker.released() == 2);
    assertThat(files()).hasSize(2);

    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("both completed", () -> broker.pubcomps.size() == 2);

    assertThat(topics(host)).containsExactly("plant/1", "plant/2");
    assertThat(folders()).as("the folder is gone while the node runs").isEmpty();
  }

  @Test
  void eachMessageHasItsOwnContentAfterARestart() throws Exception {
    // more than one piece of the file each
    List<String> sent =
        IntStream.rangeClosed(1, 3).mapToObj(i -> ("m" + i + ";").repeat(30_000)).toList();
    startNode(true, true);
    for (int i = 1; i <= 3; i++) {
      broker.publish(i, "plant/" + i, sent.get(i - 1).getBytes(StandardCharsets.UTF_8));
    }
    MqttNodesTest.awaitTrue("every PUBREC", () -> broker.released() == 3);
    stopNode();

    startNode(false, true);

    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 3);
    assertThat(
            host.emitted.stream()
                .map(e -> ((Message) e[1]).payload().path("payload").asString()))
        .containsExactlyElementsOf(sent);
  }

  @Test
  void aFileAnInterruptedWriteLeftIsDeletedAtTheNextConnect() throws Exception {
    Path folder = new MqttQos2Store(serverFolder, broker.url(), "qos2-store").folder();
    Files.createDirectories(folder);
    Files.write(folder.resolve("7.part"), new byte[100]);

    startNode(false, true);

    MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);
  }

  @Test
  void neitherUserNameNorPasswordIsInTheFolderAndTheFilesAreTheServersOwn() throws Exception {
    leaveOnDisk(1, 10);
    Path file = files().getFirst();
    assertThat(file.getParent().getFileName().toString())
        .as("named after the broker and the client id only")
        .isEqualTo(
            new MqttQos2Store(serverFolder, broker.url(), "qos2-store")
                .folder()
                .getFileName()
                .toString());
    String text = Files.readString(file, StandardCharsets.ISO_8859_1);
    assertThat(text).contains("plant/1").doesNotContain("anna").doesNotContain("s3cret");
    assertThat(Files.getPosixFilePermissions(file)).hasSize(2);
    assertThat(Files.getPosixFilePermissions(file.getParent())).hasSize(3);
  }

  /**
   * Anyone who may write a flow chooses the broker address and the client id, and the folder is the
   * whole server's: as text in a path they could name a place outside it, or another flow's folder.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {"../../../elsewhere", "/etc/elsewhere", "a/b", "..", "", "nul\0", "C:\\elsewhere"})
  void neitherClientIdNorAddressIsTextInThePath(String text) {
    for (Path folder :
        List.of(
            new MqttQos2Store(serverFolder, "tcp://broker:1883", text).folder(),
            new MqttQos2Store(serverFolder, text, "client").folder())) {
      assertThat(folder.getParent()).isEqualTo(serverFolder.resolve("mqtt"));
      assertThat(folder.getFileName().toString()).matches("[0-9a-f]{64}");
    }
  }

  /** They were confirmed to the broker and deleted: neither side had them any more. */
  @Test
  void aCleanConnectHandsOverWhatWasKept() throws Exception {
    leaveOnDisk(2, 10);

    startNode(false, false);

    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 2);
    MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);
    assertThat(topics(host)).as("in order").containsExactlyElementsOf(plant(1, 2));
    assertThat(host.logLines)
        .contains(
            "info: 2 QoS 2 messages kept on disk from an earlier session: handed over now. Any the"
                + " flow took before may arrive twice.");
    stopNode();

    MqttNodesTest.awaitTrue("the lock is let go", this::isFree);
    startNode(false, false);
    Thread.sleep(300);
    assertThat(host.emitted).as("not again").isEmpty();
  }

  @Test
  void aCleanConnectDropsWhatNoNodeWantsInWords() throws Exception {
    leaveOnDisk(1, 10);
    MqttShared.stableMillis = 300;
    host = host(new MqttIn.Config("b", "elsewhere/#", 2, "text", 0), false);
    node = new MqttIn();

    node.start(host);

    MqttNodesTest.awaitTrue("said", () -> host.alarm != null);
    assertThat(host.alarm).startsWith("A QoS 2 message kept on disk (plant/1) was acknowledged and dropped");
    assertThat(folders()).isEmpty();
  }

  @Test
  void aFullDiskIsSaidOnceAndTheMessagesStillArriveOverTheSameConnection() throws Exception {
    MqttQos2Store.beforeWrite =
        file -> {
          throw new FileSystemException(file.toString(), null, "No space left on device");
        };
    startNode(true, true);
    broker.publish(1, "plant/1", "a".getBytes());
    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue("both received", () -> broker.released() == 2);
    assertThat(host.alarms).anyMatch(a -> a.startsWith("QoS 2 messages cannot be written to disk"));
    assertThat(host.logLines.stream().filter(l -> l.contains("could not be written to disk")))
        .singleElement()
        .asString()
        .startsWith("warn: ")
        .contains("plant/1", "No space left on device");
    assertThat(folders()).as("no empty folder left").isEmpty();

    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("both completed", () -> broker.pubcomps.size() == 2);
    assertThat(topics(host)).containsExactly("plant/1", "plant/2");
    assertThat(broker.connects()).as("the connection stayed").isEqualTo(1);
    assertThat(host.alarm).as("stands").startsWith("QoS 2 messages cannot be written to disk");

    MqttQos2Store.beforeWrite = null;
    broker.publish(3, "plant/3", "c".getBytes());
    MqttNodesTest.awaitTrue("the alarm ends", () -> host.alarm == null);
    assertThat(said("QoS 2 messages are written to disk again")).isTrue();
  }

  /** The older message left there would be handed over after a restart in place of the new one. */
  @Test
  void aWriteThatFailsLeavesNoOlderMessageUnderItsId() throws Exception {
    var store = new MqttQos2Store(serverFolder, "tcp://b:1883", "c");
    store.write(7, new byte[] {1}, new byte[] {2});
    MqttQos2Store.beforeWrite =
        file -> {
          throw new FileSystemException(file.toString(), null, "No space left on device");
        };
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> store.write(7, new byte[] {1}, new byte[] {3}))
        .isInstanceOf(FileSystemException.class);
    assertThat(store.has(7)).isFalse();
    assertThat(files()).isEmpty();
  }

  /** The bounds for new messages (10, and 1 MB) would acknowledge and drop the rest. */
  @Test
  void moreMessagesThanAConnectionHoldsAreAllHandedOverAfterARestart() throws Exception {
    leaveOnDisk(25, 100_000);

    startNode(false, true);

    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 25);
    assertThat(topics(host)).as("each once, in order").isEqualTo(plant(1, 25));
    assertThat(folders()).isEmpty();
  }

  /** Paho reads its whole store into the heap when a client is made. */
  @Test
  void messagesOnDiskTakeRoomOneAtATimeBeforeTheyAreRead() throws Exception {
    leaveOnDisk(6, 100_000);
    share = new MqttNotReadLossTest.CountedShare(150_000);
    startNode(true, true);
    MqttNodesTest.awaitTrue("one is offered", () -> share.used.get() > 0);
    Thread.sleep(300); // time for a second to be read, were it to be
    assertThat(share.used.get()).as("one message's room").isBetween(100_000L, 101_000L);
    assertThat(broker.pubcomps).isEmpty();

    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 6);
    assertThat(topics(host)).isEqualTo(plant(1, 6));
    MqttNodesTest.awaitTrue("all room given back", () -> share.used.get() == 0);
  }

  /** Counted with the new ones, it would have them dropped although the bounds hold them. */
  @Test
  void theAlarmOfMessagesNotWrittenWaitsBehindOneOfMessagesDropped() throws Exception {
    startNode(false, true);
    broker.withholdsPubrel = true;
    node.overflowed(host, "plant/a");
    String drop = host.alarm;
    assertThat(drop).startsWith("1 message on plant/# dropped since");
    MqttQos2Store.beforeWrite =
        file -> {
          throw new FileSystemException("x", null, "No space left on device");
        };

    broker.publish(1, "plant/1", new byte[10]);

    MqttNodesTest.awaitTrue("said", () -> said("No space left on device"));
    MqttNodesTest.awaitTrue("received", () -> broker.pubrecs.contains("1:1"));
    assertThat(host.alarms).noneMatch(a -> a.startsWith("QoS 2 messages cannot be written"));
    host.advance(MqttIn.OVERFLOW_ALARM_STANDS);
    node.overflowTick(host);
    assertThat(host.alarm).as("then").startsWith("QoS 2 messages cannot be written to disk");
  }

  /** Small new messages at QoS 1, {@code flight} of them unacknowledged at any time. */
  private final class NewMessages {
    final int flight;
    int sent;

    NewMessages(int flight) {
      this.flight = flight;
    }

    long done() {
      return broker.pubacks.size();
    }

    /** Sends on until {@code until} says so; false: it did not within {@code seconds}. */
    boolean sendUntil(int seconds, java.util.function.BooleanSupplier until) throws Exception {
      long end = System.nanoTime() + seconds * 1_000_000_000L;
      while (!until.getAsBoolean()) {
        if (System.nanoTime() > end) {
          return false;
        }
        if (sent - done() < flight) {
          byte[] p = SessionBroker.publishPacket(100 + sent, "plant/new", new byte[1000]);
          p[0] = 0x32;
          broker.send(p);
          sent++;
        } else {
          Thread.sleep(1);
        }
      }
      return true;
    }
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private List<String> handedOverOf(String prefix) {
    return topics(host).stream().filter(t -> t.matches(prefix)).toList();
  }

  private long saidOften(String words) {
    return host.logLines.stream().filter(l -> l.contains(words)).count();
  }

  static final String PAUSED = "New QoS 1 and 2 messages were not read for";

  /** Each of the new ones took the room the one before it gave back, for good. */
  @Test
  void largeMessagesOnDiskGetRoomWhileSmallNewOnesKeepComing() throws Exception {
    leaveOnDisk(4, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    duringEmit = () -> sleep(10);
    broker.silentAtConnect = true;
    startNode(false, true);
    var fresh = new NewMessages(4);
    assertThat(fresh.sendUntil(20, () -> fresh.done() >= 20)).isTrue();
    int before = host.emitted.size();
    for (int i = 1; i <= 4; i++) {
      broker.sendPubrel(i);
    }

    boolean all = fresh.sendUntil(40, () -> broker.pubcomps.size() == 4);

    assertThat(all).as("all from disk handed over, not only %s", broker.pubcomps).isTrue();
    assertThat(handedOverOf("plant/[1-4]")).isEqualTo(plant(1, 4));
    int last = topics(host).lastIndexOf("plant/4");
    assertThat(last - before - 3).as("new ones before the last from disk").isLessThan(30);
    long soFar = fresh.done();
    assertThat(fresh.sendUntil(20, () -> fresh.done() >= soFar + 50))
        .as("and the new ones go on")
        .isTrue();
    assertThat(broker.connects()).as("one connection throughout").isEqualTo(2);
    // where the new ones come slowly, those on disk find room without a pause, and none is said
    assertThat(saidOften(PAUSED)).as("once at most, start and end in one line").isLessThanOrEqualTo(1);
    assertThat(host.logLines.stream().filter(l -> l.contains(PAUSED)).toList())
        .allSatisfy(
            l ->
                assertThat(l)
                    .startsWith("info")
                    .endsWith("could get room in this server's connections memory. It has the room now."));
  }

  /** Waiting for the line to empty again and again would not bring that room back. */
  @Test
  void roomHeldByOtherConnectionsDoesNotKeepNewMessagesFromBeingRead() throws Exception {
    MqttShared.diskFirstRestMillis = 2_000;
    leaveOnDisk(1, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    share.used.set(4_000); // held by others: never enough for the one on disk
    startNode(false, true);
    MqttNodesTest.awaitTrue("waits on disk", () -> said("waits there until"));
    var fresh = new NewMessages(2);
    duringEmit = () -> sleep(5);
    longPauses(); // one that did not end once the others' room is seen would outlast the 30 s

    assertThat(fresh.sendUntil(30, () -> fresh.done() >= 100)).isTrue();
    usualPauses();

    assertThat(broker.connects()).isEqualTo(2);
    assertThat(files()).as("still on disk").hasSize(1);
    assertThat(host.logLines.stream().filter(l -> l.contains(PAUSED)).toList())
        .singleElement()
        .asString()
        .endsWith("It did not get the room and stays on disk; new messages are read again.");

    duringEmit = () -> sleep(50);
    var more = new NewMessages(4);
    more.sent = fresh.sent;
    long soFar = fresh.done();
    assertThat(more.sendUntil(20, () -> more.done() >= soFar + 6)).isTrue();
    share.used.addAndGet(-4_000); // which the new ones fill at once: without a pause none is left
    assertThat(more.sendUntil(20, () -> broker.pubcomps.size() == 1))
        .as("handed over once the others give room back")
        .isTrue();
  }

  /** A pause for each message would hold up the answers to pings and to what MQTT Out sends. */
  @Test
  void aFlowThatTakesNothingCostsOnePauseNotOneForEachMessage() throws Exception {
    long saved = MqttReadGate.ownRoomWaitMillis;
    MqttReadGate.ownRoomWaitMillis = 1_000;
    try {
      leaveOnDisk(1, 50_000);
      share = new MqttNotReadLossTest.CountedShare(60_000);
      share.used.set(20_000); // held by others
      var first = new CountDownLatch(1);
      var offered = new AtomicInteger();
      duringEmit =
          () -> {
            if (offered.incrementAndGet() > 1) {
              throw new Overloaded(MqttWithoutLossTest.REASON);
            }
            await(first);
          };
      startNode(false, true);
      MqttNodesTest.awaitTrue("waits on disk", () -> said("waits there until"));
      broker.withholdsPubrel = true;
      broker.sendAtQos1(50, "plant/line");
      broker.sendAtQos1(51, "plant/line");
      MqttNodesTest.awaitTrue("both in line", () -> share.used.get() > 21_500);
      first.countDown();
      MqttNodesTest.awaitTrue("the second refused", () -> offered.get() > 1);
      long began = System.nanoTime();
      for (int i = 60; i < 70; i++) {
        broker.publish(i, "plant/new", new byte[100]);
      }

      MqttNodesTest.awaitTrue(
          "all ten read", () -> broker.pubrecs.stream().filter(p -> p.startsWith("2:6")).count() == 10);

      long millis = (System.nanoTime() - began) / 1_000_000;
      assertThat(millis).as("one pause of half a second").isBetween(400L, 2_000L);
      assertThat(host.logLines.stream().filter(l -> l.contains(PAUSED)).findFirst().orElseThrow())
          .endsWith("It did not get the room and stays on disk; new messages are read again.");
      assertThat(broker.connects()).as("not closed for it").isEqualTo(2);
    } finally {
      MqttReadGate.ownRoomWaitMillis = saved;
    }
  }

  /**
   * One message in line that the flow is held up with, once the deliverer has looked at the disk
   * with that message in line. Let {@code end} go to have it taken.
   */
  private void holdUpTheFlow(CountDownLatch end) throws Exception {
    var bothInLine = new CountDownLatch(1);
    var offered = new AtomicInteger();
    duringEmit = () -> await(offered.incrementAndGet() == 1 ? bothInLine : end);
    long before = share.used.get();
    broker.sendAtQos1(50, "plant/line");
    broker.sendAtQos1(51, "plant/line");
    MqttNodesTest.awaitTrue("both in line", () -> share.used.get() > before + 1_500);
    bothInLine.countDown();
    MqttNodesTest.awaitTrue("the second offered", () -> offered.get() > 1);
  }

  /** Room held by others: a pause for each new message would help nobody. */
  @Test
  void afterPausesInVainNewMessagesAreReadAtOnceForAMinute() throws Exception {
    leaveOnDisk(1, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    share.used.set(4_000); // held by others
    startNode(false, true);
    MqttNodesTest.awaitTrue("waits on disk", () -> said("waits there until"));
    var fresh = new NewMessages(2);
    duringEmit = () -> sleep(5);
    assertThat(fresh.sendUntil(20, () -> said("It did not get the room"))).isTrue();
    MqttNodesTest.awaitTrue("line empty", () -> fresh.done() == fresh.sent);
    broker.withholdsPubrel = true;
    var end = new CountDownLatch(1);
    holdUpTheFlow(end);
    longPauses();
    long began = System.nanoTime();

    broker.publish(11, "plant/11", new byte[100]);

    MqttNodesTest.awaitTrue("read", () -> broker.pubrecs.contains("2:11"));
    assertThat((System.nanoTime() - began) / 1_000_000).isLessThan(30_000);
    end.countDown();
  }

  @Test
  void aStopDuringAPauseEndsThePause() throws Exception {
    leaveOnDisk(1, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    share.used.set(3_000); // held by others
    startNode(false, true);
    MqttNodesTest.awaitTrue("waits on disk", () -> said("waits there until"));
    longPauses();
    var end = new CountDownLatch(1);
    holdUpTheFlow(end);
    broker.sendAtQos1(52, "plant/paused");
    MqttNodesTest.awaitTrue("a pause", () -> pausedThreads() == 1);
    Thread stopping = Thread.ofVirtual().start(() -> node.stop(host));

    long began = System.nanoTime();
    MqttNodesTest.awaitTrue("the pause over", () -> pausedThreads() == 0);

    assertThat((System.nanoTime() - began) / 1_000_000).isLessThan(30_000);
    end.countDown();
    stopping.join();
    node = null;
  }

  /** The time of the pauses of an earlier connection is not in it. */
  @Test
  void theLineOnAPauseIsSaidOncePerConnectionWithTheTimeOfThatOne() throws Exception {
    leaveOnDisk(3, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    broker.silentAtConnect = true;
    startNode(false, true);

    pauseFor(1, 1_500);
    MqttNodesTest.awaitTrue("said", () -> saidOften(PAUSED) == 1);
    assertThat(host.logLines.stream().filter(l -> l.contains(PAUSED)).findFirst().orElseThrow())
        .startsWith("info")
        .endsWith("could get room in this server's connections memory. It has the room now.");
    pauseFor(2, 1_500);
    assertThat(saidOften(PAUSED)).as("not again for the next one").isEqualTo(1);
    broker.cut();
    MqttNodesTest.awaitTrue("connected again", () -> said("Connected again"));
    pauseFor(3, 200);
    MqttNodesTest.awaitTrue("said again", () -> saidOften(PAUSED) == 2);

    List<Long> millis =
        host.logLines.stream()
            .filter(l -> l.contains(PAUSED))
            .map(l -> Long.parseLong(l.replaceAll(".* for (\\d+) milliseconds.*", "$1")))
            .toList();
    assertThat(millis.get(0)).isGreaterThanOrEqualTo(1_500);
    assertThat(millis.get(1)).isBetween(200L, 1_400L);
  }

  /** The reading is paused so long for this message on disk, which then gets its room. */
  private void pauseFor(int onDisk, long millis) throws Exception {
    share.used.addAndGet(3_000); // held by others
    broker.sendPubrel(onDisk);
    var end = new CountDownLatch(1);
    holdUpTheFlow(end);
    broker.sendAtQos1(52, "plant/paused");
    MqttNodesTest.awaitTrue("a pause", () -> pausedThreads() == 1);
    Thread.sleep(millis);
    share.used.addAndGet(-3_000);
    end.countDown();
    MqttNodesTest.awaitTrue(
        "handed over", () -> broker.pubcomps.stream().anyMatch(p -> p.endsWith(":" + onDisk)));
  }

  /** It holds no room that the flow could give back. */
  @Test
  void aMessageInLineWithoutRoomOfItsOwnIsNoReasonForAPause() throws Exception {
    leaveOnDisk(1, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    share.used.set(6_000); // held by others
    startNode(false, true);
    MqttNodesTest.awaitTrue("waits on disk", () -> said("waits there until"));
    broker.withholdsPubrel = true;
    broker.publish(11, "plant/11", new byte[1000]);
    MqttNodesTest.awaitTrue("with room", () -> broker.pubrecs.contains("2:11"));
    broker.publish(12, "plant/12", new byte[100]);
    broker.publish(13, "plant/13", new byte[100]);
    MqttNodesTest.awaitTrue("without", () -> broker.pubrecs.contains("2:13"));
    long before = share.used.get();
    var both = new CountDownLatch(1);
    var end = new CountDownLatch(1);
    var offered = new AtomicInteger();
    duringEmit = () -> await(offered.incrementAndGet() == 1 ? both : end);
    broker.sendPubrel(12);
    broker.sendPubrel(13);
    Thread.sleep(300); // both in line
    both.countDown();
    MqttNodesTest.awaitTrue("the second offered", () -> offered.get() > 1);
    assertThat(share.used.get()).as("no room taken for them").isEqualTo(before);
    share.used.addAndGet(-1_000); // for the next one, not enough for the one on disk
    longPauses();
    long began = System.nanoTime();

    broker.publish(14, "plant/14", new byte[100]);

    MqttNodesTest.awaitTrue("read", () -> broker.pubrecs.contains("2:14"));
    assertThat((System.nanoTime() - began) / 1_000_000).isLessThan(30_000);
    end.countDown();
  }

  /** A pause from here on lasts two minutes, far past what a read or a stop may take on a slow machine. */
  private static void longPauses() {
    MqttReadGate.ownRoomWaitMillis = 240_000;
    MqttShared.keepAliveSeconds = 480; // the pause is at most a quarter of it
  }

  private void usualPauses() {
    MqttReadGate.ownRoomWaitMillis = savedOwnRoomWait;
    MqttShared.keepAliveSeconds = savedKeepAlive;
  }

  /** The reading threads that wait for a message on disk. */
  private static long pausedThreads() {
    return Thread.getAllStackTraces().values().stream()
        .filter(
            t ->
                java.util.Arrays.stream(t)
                    .anyMatch(f -> f.getMethodName().equals("letDiskFirst")))
        .count();
  }

  /** Their PUBRELs come behind them: a pause that waited for these would stop them itself. */
  @Test
  void tenNewQos2MessagesAtOnceWhileOneOnDiskWaitsForRoomAreAllHandedOverOnce() throws Exception {
    leaveOnDisk(1, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    duringEmit = () -> sleep(5);
    broker.silentAtConnect = true;
    startNode(false, true);
    long began = System.nanoTime();
    for (int i = 11; i <= 20; i++) {
      broker.publish(i, "plant/" + i, new byte[1000]);
      if (i == 13) {
        broker.sendPubrel(1);
      }
    }

    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 11);

    assertThat((System.nanoTime() - began) / 1_000_000).as("no wait to its end").isLessThan(4_000);
    assertThat(broker.connects()).isEqualTo(2);
    var expected = new ArrayList<>(plant(11, 20));
    expected.add("plant/1");
    assertThat(topics(host)).containsExactlyInAnyOrderElementsOf(expected);
  }

  /** Its PUBREL comes behind the next message, which must be read for it. */
  @Test
  void roomHeldByAMessageWaitingForItsPubrelDoesNotStopTheReading() throws Exception {
    leaveOnDisk(1, 5000);
    share = new MqttNotReadLossTest.CountedShare(8_000);
    share.used.set(4_000); // held by others
    startNode(false, true);
    MqttNodesTest.awaitTrue("waits on disk", () -> said("waits there until"));
    longPauses();
    broker.withholdsPubrel = true;
    broker.publish(11, "plant/11", new byte[1000]);
    MqttNodesTest.awaitTrue("the first read", () -> broker.pubrecs.contains("2:11"));
    Thread.sleep(300); // some looks at the disk with that room held
    long began = System.nanoTime();

    broker.publish(12, "plant/12", new byte[100]);

    MqttNodesTest.awaitTrue("the second read", () -> broker.pubrecs.contains("2:12"));
    assertThat((System.nanoTime() - began) / 1_000_000).isLessThan(30_000);
  }

  /** A pause that ended by the clock, but in which the flow took something, was not in vain. */
  @Test
  void aSlowFlowLetsAMessageOnDiskGetItsRoomOverSeveralPauses() throws Exception {
    long saved = MqttReadGate.ownRoomWaitMillis;
    MqttReadGate.ownRoomWaitMillis = 1_000; // a pause of 500 ms
    try {
      leaveOnDisk(1, 5000);
      share = new MqttNotReadLossTest.CountedShare(8_000);
      duringEmit = () -> sleep(300);
      broker.silentAtConnect = true;
      startNode(false, true);
      var fresh = new NewMessages(4);
      assertThat(fresh.sendUntil(20, () -> fresh.done() >= 2)).isTrue();
      broker.sendPubrel(1);

      assertThat(fresh.sendUntil(15, () -> broker.pubcomps.size() == 1)).isTrue();

      assertThat(broker.connects()).as("not closed for it").isEqualTo(2);
    } finally {
      MqttReadGate.ownRoomWaitMillis = saved;
    }
  }

  /** Dropped, or left until the next connection, it would be lost or late. */
  @Test
  void withoutRoomAMessageStaysOnDiskUnansweredUntilThereIsRoomOnTheSameConnection()
      throws Exception {
    leaveOnDisk(3, 100_000);
    share = new MqttNotReadLossTest.CountedShare(150_000);
    share.used.set(140_000); // held by others
    startNode(false, true);
    MqttNodesTest.awaitTrue("said", () -> said("waits there until"));
    Thread.sleep(300); // tried again several times
    assertThat(host.logLines.stream().filter(l -> l.contains("waits there until")))
        .as("said once for a connection")
        .hasSize(1);
    assertThat(host.emitted).isEmpty();
    assertThat(broker.pubcomps).isEmpty();
    assertThat(files()).hasSize(3);

    share.used.addAndGet(-140_000);

    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 3);
    assertThat(broker.pubcomps).containsExactly("2:1", "2:2", "2:3");
    assertThat(topics(host)).isEqualTo(plant(1, 3));
    assertThat(host.logLines.stream().filter(l -> l.contains("waits there until"))).hasSize(1);
  }

  /** Left on disk unanswered, it would take a place in the broker's window for good. */
  @Test
  void aMessageLargerThanTheShareCanEverGiveIsDroppedAsOneThatCanNeverBeTaken() throws Exception {
    leaveOneTooLarge();
    capacity = 150_000;

    startNode(false, true);

    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 3);
    assertThat(topics(host)).containsExactly("plant/1", "plant/3");
    assertThat(host.logLines.stream().filter(l -> l.startsWith("error: ")))
        .singleElement()
        .asString()
        .contains(
            " on plant/2 can never fit and was dropped: ",
            "at most " + Sizes.words(150_000),
            "modcron.connections.memory");
    assertThat(host.alarm).startsWith("See the node log for what to change: 1 message on plant/# can never fit and was dropped");
    assertThat(folders()).isEmpty();
  }

  /** Where the share does not say what it could ever give, the message may still fit later. */
  @Test
  void aLargeMessageStaysOnDiskWhenItIsNotKnownWhetherItCanEverFit() throws Exception {
    leaveOneTooLarge();

    startNode(false, true);

    MqttNodesTest.awaitTrue("the others completed", () -> broker.pubcomps.size() == 2);
    MqttNodesTest.awaitTrue("said", () -> said("waits there until"));
    assertThat(topics(host)).containsExactly("plant/1", "plant/3");
    assertThat(files()).hasSize(1);
    assertThat(host.logLines).noneMatch(l -> l.startsWith("error: "));
  }

  /** Messages 1 to 3 on disk, the second larger than the share (150,000 bytes) of the next start. */
  private void leaveOneTooLarge() throws Exception {
    startNode(true, true);
    broker.publish(1, "plant/1", new byte[1000]);
    broker.publish(2, "plant/2", new byte[200_000]);
    broker.publish(3, "plant/3", new byte[1000]);
    MqttNodesTest.awaitTrue("every PUBREC", () -> broker.released() == 3);
    stopNode();
    assertThat(files()).hasSize(3);
    share = new MqttNotReadLossTest.CountedShare(150_000);
  }

  @Test
  void aFileCutShortIsDroppedInWordsAndTheOthersArrive() throws Exception {
    leaveOnDisk(3, 1000);
    Path second = files().get(1);
    Files.write(second, java.util.Arrays.copyOf(Files.readAllBytes(second), 500));

    startNode(false, true);

    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 3);
    assertThat(topics(host)).containsExactly("plant/1", "plant/3");
    assertThat(said("A QoS 2 message kept on disk was acknowledged and dropped")).isTrue();
    assertThat(said("dropped: its file was cut short and cannot be read")).isTrue();
    assertThat(folders()).isEmpty();
  }

  /** A connection opened by MQTT Out gets the PUBREL while no node wants the topic. */
  @Test
  void aMessageWaitsForAnMqttInThatStartsAfterAnMqttOutOnTheSameConnection() throws Exception {
    leaveOnDisk(1, 10);
    var outHost =
        host(new MqttOut.Config("b", "other", 0, false, null, null, 5), true);
    var out = new MqttOut();
    out.start(outHost);
    try {
      MqttNodesTest.awaitTrue("connected", () -> broker.connects() == 2);
      Thread.sleep(300); // the PUBREL has come
      MqttShared.unitMillis = 600_000; // told of the new node, not found at the next look
      Thread.sleep(200);
      assertThat(broker.pubcomps).as("not answered for want of a node").isEmpty();

      startNode(false, true);

      MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));
      assertThat(topics(host)).containsExactly("plant/1");
    } finally {
      out.stop(outHost);
    }
  }

  @Test
  void aMessageNoNodeWantsIsDroppedInWordsOnceTheConnectionHasStayedUp() throws Exception {
    leaveOnDisk(2, 10);
    MqttShared.stableMillis = 1000;
    host = host(new MqttIn.Config("b", "elsewhere/#", 2, "text", 0), true);
    node = new MqttIn();
    long began = System.nanoTime();
    node.start(host);

    MqttNodesTest.awaitTrue("both completed", () -> broker.pubcomps.size() == 2);

    assertThat(System.nanoTime() - began).as("after its time").isGreaterThan(1_000_000_000L);
    MqttNodesTest.awaitTrue("said", () -> host.alarm != null);
    String words =
        "2 QoS 2 messages kept on disk (plant/1, plant/2) were acknowledged and dropped: no node on"
            + " this broker connection wants their topics";
    assertThat(host.logLines).contains("warn: " + words + ".");
    assertThat(host.alarm).isEqualTo(words);
    assertThat(folders()).isEmpty();
  }

  /** No PUBREL will come for them, and the broker counts them as delivered. */
  @Test
  void messagesOfASessionTheBrokerNoLongerHasAreHandedOverOnceBesideNewOnesWithTheirIds()
      throws Exception {
    leaveOnDisk(2, 10);
    broker.forgetSession();

    startNode(false, true);
    MqttNodesTest.awaitTrue("both handed over", () -> host.emitted.size() == 2);
    assertThat(said("2 QoS 2 messages kept on disk from an earlier session")).isTrue();
    broker.publish(1, "plant/new", "n".getBytes());
    MqttNodesTest.awaitTrue("the new one completed", () -> broker.pubcomps.size() == 1);
    assertThat(topics(host)).containsExactlyInAnyOrder("plant/1", "plant/2", "plant/new");
    MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);

    stopNode();
    startNode(false, true);
    Thread.sleep(300);
    assertThat(host.emitted).as("not again").isEmpty();
  }

  /** The connection ends once the flow has taken a message, before it is acknowledged. */
  private void loseTheNextAcknowledgement() {
    MqttShared.beforeAck =
        () -> {
          MqttShared.beforeAck = null;
          try {
            broker.cut();
            MqttNodesTest.awaitTrue("lost", () -> said("No connection to"));
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        };
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(30, TimeUnit.SECONDS)) {
        throw new IllegalStateException("not let go");
      }
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  /** No broker sends it again: that the connection is lost is no reason to wait. */
  @Test
  void aMessageOfAnEarlierSessionIsHandedOverThoughTheConnectionIsLostMeanwhile()
      throws Exception {
    leaveOnDisk(1, 10);
    broker.forgetSession();
    share = new MqttNotReadLossTest.CountedShare(1_000_000);
    startNode(true, true);
    MqttNodesTest.awaitTrue("offered", () -> share.used.get() > 0);
    broker.away = true;
    broker.cut();
    MqttNodesTest.awaitTrue("tried again", () -> broker.triesWhileAway.get() >= 2);

    host.emitRefusal = null;

    MqttNodesTest.awaitTrue("handed over", () -> !host.emitted.isEmpty());
    MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);
    assertThat(topics(host)).containsExactly("plant/1");
  }

  @Test
  void aMessageTakenWhoseAcknowledgementWasLostIsNotHandedOverOnTheNextConnection()
      throws Exception {
    startNode(false, true);
    loseTheNextAcknowledgement();
    broker.publish(1, "plant/1", "a".getBytes());

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));

    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue("the next one completed", () -> broker.pubcomps.contains("2:2"));
    assertThat(topics(host)).containsExactly("plant/1", "plant/2");
    assertAPubrelSentAgainIsNotSaidAsUnknown("2:1");
  }

  /** The broker sends the PUBREL of message 1 again, on the connection that answered it once. */
  private void assertAPubrelSentAgainIsNotSaidAsUnknown(String pubcomp) throws Exception {
    broker.sendPubrel(1);
    MqttNodesTest.awaitTrue(
        "answered again",
        () -> broker.pubcomps.stream().filter(pubcomp::equals).count() == 2);
    Thread.sleep(500); // twice as long as unknown ones are counted
    assertThat(releasedUnknown()).isEmpty();
  }

  @Test
  void aPubrelThatComesAgainForAMessageFromDiskTheFlowTookIsNotSaidAsUnknown() throws Exception {
    leaveOnDisk(1, 10);
    loseTheNextAcknowledgement();
    startNode(false, true);
    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("3:1"));

    assertAPubrelSentAgainIsNotSaidAsUnknown("3:1");
  }

  /** Still remembered as taken, the new message would be answered and lost. */
  @Test
  void aNewMessageWithTheIdOfOneFromDiskWhoseAcknowledgementWasLostIsHandedOver()
      throws Exception {
    leaveOnDisk(1, 10);
    loseTheNextAcknowledgement();
    startNode(false, true);
    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("3:1"));

    broker.publish(1, "plant/new", "n".getBytes());

    MqttNodesTest.awaitTrue("the new one completed", () -> broker.pubcomps.size() == 2);
    assertThat(topics(host)).containsExactly("plant/1", "plant/new");
  }

  /** Taken for one still waiting, it would never be answered. */
  private List<String> releasedUnknown() {
    return host.logLines.stream().filter(l -> l.contains("the broker finished sending")).toList();
  }

  /** The node answered the broker and said nothing: messages went missing without a word. */
  @Test
  void messagesTheBrokerReleasesThatTheNodeDoesNotHaveAreSaidInOneLine() throws Exception {
    for (int id = 1; id <= 3; id++) {
      broker.alreadyReleased(id);
    }

    startNode(false, true);

    MqttNodesTest.awaitTrue("all answered", () -> broker.pubcomps.size() == 3);
    MqttNodesTest.awaitTrue("said", () -> !releasedUnknown().isEmpty());
    Thread.sleep(500);
    assertThat(releasedUnknown())
        .containsExactly(
            "warn: Check whether your flow got every QoS 2 message: the broker finished sending 3"
                + " that this node no longer has. The node cannot tell whether the flow took them;"
                + " the broker does not send them again.");
    assertThat(host.emitted).isEmpty();
    assertThat(host.alarm).isNull();
  }

  @Test
  void aPubrelThatComesAgainForAMessageTheFlowTookIsNotSaidAsUnknown() throws Exception {
    startNode(false, true);
    broker.publish(1, "plant/1", "a".getBytes());
    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.size() == 1);

    broker.sendPubrel(1);
    MqttNodesTest.awaitTrue("answered", () -> broker.pubcomps.size() == 2);
    broker.cut(); // our PUBCOMP lost: the PUBREL comes on the next connection
    MqttNodesTest.awaitTrue("connected again", () -> said("Connected again to"));
    broker.sendPubrel(1);

    MqttNodesTest.awaitTrue("answered there", () -> broker.pubcomps.contains("2:1"));
    Thread.sleep(500); // twice as long as unknown ones are counted
    assertThat(releasedUnknown()).isEmpty();
  }

  @Test
  void aPubrelSentAgainAfterTheAcknowledgementIsAnswered() throws Exception {
    leaveOnDisk(1, 10);
    var acknowledged = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    MqttShared.afterAck =
        () -> {
          MqttShared.afterAck = null;
          acknowledged.countDown();
          await(goOn);
        };
    try {
      startNode(false, true);
      await(acknowledged);
      MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.size() == 1);

      broker.sendPubrel(1);

      MqttNodesTest.awaitTrue("answered", () -> broker.pubcomps.size() == 2);
    } finally {
      MqttShared.afterAck = null;
      goOn.countDown();
    }
    assertThat(topics(host)).containsExactly("plant/1");
  }

  @Test
  void aMessageFromDiskTakenAfterTheConnectionWasMadeAgainIsAcknowledgedOnTheNewOne()
      throws Exception {
    leaveOnDisk(1, 10);
    var offered = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    duringEmit =
        () -> {
          offered.countDown();
          await(goOn);
        };
    try {
      startNode(false, true);
      await(offered);
      broker.cut();
      MqttNodesTest.awaitTrue("connected again", () -> broker.connects() == 3);
      Thread.sleep(300); // its PUBREL has come again
    } finally {
      goOn.countDown();
    }

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("3:1"));
    assertThat(topics(host)).containsExactly("plant/1");
  }

  /** Acknowledged there without its PUBREL, it would be a flow the broker has not finished. */
  @Test
  void aMessageWaitingForRoomIsNotHandedOverOnTheNextConnectionBeforeItsPubrelComesAgain()
      throws Exception {
    leaveOnDisk(1, 1000);
    share = new MqttNotReadLossTest.CountedShare(10_000);
    share.used.set(9_500); // held by others
    startNode(false, true);
    MqttNodesTest.awaitTrue("released, without room", () -> said("waits there until"));
    broker.silentAtConnect = true;
    broker.cut();
    MqttNodesTest.awaitTrue("connected again", () -> said("Connected again"));

    share.used.addAndGet(-9_500);
    Thread.sleep(300); // time to be looked at several times
    assertThat(host.emitted).isEmpty();
    assertThat(broker.pubcomps).isEmpty();
    assertThat(files()).hasSize(1);
    broker.sendPubrel(1);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("3:1"));
    assertThat(topics(host)).containsExactly("plant/1");
  }

  /** The broker sent it before them, in the session before the restart. */
  @Test
  void aMessageFromDiskIsHandedOverBeforeNewerOnesThatAreAlreadyInLine() throws Exception {
    leaveOnDisk(1, 10);
    share = new MqttNotReadLossTest.CountedShare(1_000_000);
    broker.silentAtConnect = true;
    var offered = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    duringEmit =
        () -> {
          offered.countDown();
          await(goOn);
        };
    try {
      startNode(false, true);
      broker.sendAtQos1(51, "plant/new1");
      await(offered);
      long one = share.used.get();
      broker.sendAtQos1(52, "plant/new2");
      MqttNodesTest.awaitTrue("the second in line", () -> share.used.get() > one);
      long two = share.used.get();
      broker.sendPubrel(1);
      broker.sendAtQos1(53, "plant/new3");
      MqttNodesTest.awaitTrue("the PUBREL and the third read", () -> share.used.get() > two);
    } finally {
      goOn.countDown();
    }

    MqttNodesTest.awaitTrue("all handed over", () -> host.emitted.size() == 4);
    assertThat(topics(host)).containsExactly("plant/new1", "plant/1", "plant/new2", "plant/new3");
  }

  /** Still waiting on disk after its turn, the first would have the second's file handed over. */
  @Test
  void aNewMessageWithTheIdOfOneJustTakenFromDiskWaitsForItsOwnPubrel() throws Exception {
    leaveOnDisk(1, 10);
    var acknowledged = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    MqttShared.afterAck =
        () -> {
          MqttShared.afterAck = null;
          acknowledged.countDown();
          await(goOn);
        };
    try {
      startNode(false, true);
      await(acknowledged);
      MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));
      broker.withholdsPubrel = true;
      broker.publish(1, "plant/2", new byte[10]);
      MqttNodesTest.awaitTrue("the new one on disk", () -> broker.pubrecs.contains("2:1"));
    } finally {
      MqttShared.afterAck = null;
      goOn.countDown();
    }
    Thread.sleep(300); // time to be handed over, were it to be
    assertThat(topics(host)).containsExactly("plant/1");

    broker.sendPubrel(1);

    MqttNodesTest.awaitTrue("both completed", () -> broker.pubcomps.size() == 2);
    assertThat(topics(host)).containsExactly("plant/1", "plant/2");
  }

  @Test
  void aFileThatCannotBeReadNowIsSaidOnceForAConnectionAndTriedAgain() throws Exception {
    leaveOnDisk(1, 10);
    Path file = files().get(0);
    byte[] content = Files.readAllBytes(file);
    Files.delete(file);
    Path inside = file.resolve("not empty"); // on some file systems an empty folder has size 0
    Files.createDirectory(file); // opens, and cannot be read
    Files.createFile(inside);
    String words = "A QoS 2 message kept on disk cannot be read now and is tried again: ";

    startNode(false, true);
    MqttNodesTest.awaitTrue("said", () -> said(words));
    Thread.sleep(300); // tried again several times
    assertThat(host.logLines.stream().filter(l -> l.contains(words))).hasSize(1);
    broker.cut();
    MqttNodesTest.awaitTrue(
        "said for the next connection",
        () -> host.logLines.stream().filter(l -> l.contains(words)).count() == 2);
    assertThat(broker.pubcomps).isEmpty();
    Files.delete(inside);
    Files.delete(file);
    Files.write(file, content);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("3:1"));
    assertThat(topics(host)).containsExactly("plant/1");
  }

  @Test
  void aPubrelIsActedOnAtOnce() throws Exception {
    leaveOnDisk(1, 10);
    broker.silentAtConnect = true;
    MqttShared.unitMillis = 600_000; // the next look at the disk without being told
    startNode(false, true);
    Thread.sleep(300); // subscribed, and nothing to hand over

    broker.sendPubrel(1);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));
    assertThat(topics(host)).containsExactly("plant/1");
  }

  @Test
  void aMessageTakenWhoseAcknowledgementWasLostIsNotHandedOverAfterARestart() throws Exception {
    startNode(false, true);
    loseTheNextAcknowledgement();
    var first = host;
    broker.publish(1, "plant/1", "a".getBytes());
    MqttNodesTest.awaitTrue("taken", () -> !first.emitted.isEmpty());
    // a node that has stopped is no longer told, and the hook above waits for its line
    MqttNodesTest.awaitTrue("lost", () -> said("No connection to"));
    stopNode();
    // a connection already lost ends on its own thread, after the stop has returned
    MqttNodesTest.awaitTrue("taken: no longer on disk", this::noFolder);

    startNode(false, true);
    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue(
        "both completed", () -> broker.pubcomps.stream().anyMatch(p -> p.endsWith(":2")));

    var all = new ArrayList<>(topics(first));
    all.addAll(topics(host));
    assertThat(all).containsExactly("plant/1", "plant/2");
  }

  @Test
  void aShareThatCannotCountBytesDoesNotKeepAMessageOnDisk() throws Exception {
    leaveOnDisk(1, 10);
    share = new MqttNotReadLossTest.CountedShare(1_000_000);
    cannotCount = true;

    startNode(false, true);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));
    assertThat(topics(host)).containsExactly("plant/1");
  }

  /** Its PUBREL comes again on the next connection: the file must not be there then. */
  @Test
  void aMessageDroppedAsTheConnectionIsLostIsDroppedOnce() throws Exception {
    leaveOnDisk(1, 200_000);
    share = new MqttNotReadLossTest.CountedShare(150_000);
    capacity = 150_000;
    loseTheNextAcknowledgement();

    startNode(false, true);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("3:1"));
    assertThat(host.logLines.stream().filter(l -> l.contains("can never fit"))).hasSize(1);
  }

  @Test
  void ofManyDroppedMessagesFiveTopicsAreNamed() throws Exception {
    leaveOnDisk(7, 10);
    MqttShared.stableMillis = 500;
    host = host(new MqttIn.Config("b", "elsewhere/#", 2, "text", 0), true);
    node = new MqttIn();

    node.start(host);

    MqttNodesTest.awaitTrue("all completed", () -> broker.pubcomps.size() == 7);
    MqttNodesTest.awaitTrue("said", () -> host.alarm != null);
    assertThat(host.alarm)
        .startsWith(
            "7 QoS 2 messages kept on disk (plant/1, plant/2, plant/3, plant/4, plant/5, \u2026)"
                + " were acknowledged");
  }

  /** The next connection must not find the file of a message the flow is about to have taken. */
  @Test
  void aMessageTheFlowTakesWhileTheNodeStopsIsNotHandedOverToTheNextOne() throws Exception {
    startNode(false, true);
    var first = host;
    var offered = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    duringEmit =
        () -> {
          duringEmit = null;
          offered.countDown();
          await(goOn);
        };
    broker.publish(1, "plant/1", "a".getBytes());
    await(offered);
    Thread.ofVirtual()
        .start(
            () -> {
              try {
                Thread.sleep(400); // within the second a connection waits for it at its end
              } catch (InterruptedException e) {
                // let go at once
              }
              goOn.countDown();
            });
    node.stop(first);

    startNode(false, true);

    MqttNodesTest.awaitTrue("completed", () -> !broker.pubcomps.isEmpty());
    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue("the next one completed", () -> broker.pubcomps.size() == 2);
    var all = new ArrayList<>(topics(first));
    all.addAll(topics(host));
    assertThat(all).containsExactly("plant/1", "plant/2");
  }

  /** The flow can hold on to a message for longer than the stop waits for it. */
  @Test
  void aMessageTheFlowTakesAfterTheConnectionHasEndedIsNotHandedOverAfterARestart()
      throws Exception {
    startNode(false, true);
    var first = host;
    var offered = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    duringEmit =
        () -> {
          duringEmit = null;
          offered.countDown();
          await(goOn);
        };
    try {
      broker.publish(1, "plant/1", "a".getBytes());
      await(offered);
      stopNode();
      assertThat(files()).as("the connection has ended, the flow has the message").hasSize(1);
    } finally {
      goOn.countDown();
    }
    MqttNodesTest.awaitTrue("the flow took it", () -> !first.emitted.isEmpty());
    MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);

    startNode(false, true);

    MqttNodesTest.awaitTrue("its PUBREL is answered", () -> broker.pubcomps.size() == 1);
    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue("the next one completed", () -> broker.pubcomps.size() == 2);
    var all = new ArrayList<>(topics(first));
    all.addAll(topics(host));
    assertThat(all).containsExactly("plant/1", "plant/2");
  }

  /** Cut short, the wait let the next connection hand over a message the flow was taking. */
  @Test
  void theWaitForTheMessageBeingHandedOverIsNotCutShortByAnInterrupt() throws Exception {
    var goOn = new CountDownLatch(1);
    Thread handingOver = Thread.ofVirtual().start(() -> await(goOn));
    Thread.ofVirtual()
        .start(
            () -> {
              try {
                Thread.sleep(200);
              } catch (InterruptedException e) {
                // let go at once
              }
              goOn.countDown();
            });
    Thread.currentThread().interrupt();

    MqttShared.awaitThread(handingOver, 30_000);

    boolean interruptKept = Thread.interrupted();
    assertThat(handingOver.isAlive()).isFalse();
    assertThat(interruptKept).isTrue();
  }

  @Test
  void theWaitForTheMessageBeingHandedOverLeavesNoInterruptOfItsOwn() {
    Thread handingOver = Thread.ofVirtual().start(() -> {});

    MqttShared.awaitThread(handingOver, 30_000);

    assertThat(Thread.interrupted()).isFalse();
  }

  /** The broker forgot the session between two connections of one client. */
  @Test
  void aMessageNotReleasedWhenTheSessionIsGoneAtAReconnectIsHandedOverOnce() throws Exception {
    startNode(false, true);
    broker.withholdsPubrel = true;
    broker.publish(1, "plant/1", "a".getBytes());
    MqttNodesTest.awaitTrue("received", () -> broker.released() == 1);
    broker.withholdsPubrel = false;
    broker.forgetSession();

    broker.cut();

    MqttNodesTest.awaitTrue("handed over", () -> !host.emitted.isEmpty());
    broker.publish(1, "plant/new", "n".getBytes());
    MqttNodesTest.awaitTrue("the new one completed", () -> broker.pubcomps.contains("2:1"));
    assertThat(topics(host)).containsExactly("plant/1", "plant/new");
  }

  /** Taken for one of a session that is gone, it would be handed over twice. */
  @Test
  void aMessageOnDiskThatTheBrokerSendsAgainAtOnceIsReceivedAgainAndHandedOverOnce()
      throws Exception {
    leaveOnDisk(1, 10);
    broker.pubrecLost(1);

    startNode(false, true);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));
    MqttNodesTest.awaitTrue("nothing left on disk", this::noFolder);
    assertThat(broker.pubrecs).containsExactly("1:1", "2:1");
    assertThat(topics(host)).containsExactly("plant/1");
  }

  /** Has the message the broker sends right after the CONNACK received before the connect goes on. */
  private void receiveBeforeTheConnectGoesOn() {
    MqttShared.beforeSessionForget =
        () -> {
          MqttShared.beforeSessionForget = null;
          try {
            MqttNodesTest.awaitTrue("received", () -> broker.pubrecs.contains("2:1"));
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        };
  }

  /** Taken for a copy of the old one, the new message would replace its file: the old one lost. */
  @Test
  void aNewMessageRightAfterTheConnackLeavesTheOneOfTheSessionThatIsGone() throws Exception {
    leaveOnDisk(1, 10);
    broker.newSessionWith(1, "plant/new", new byte[20]);
    receiveBeforeTheConnectGoesOn();

    startNode(false, true);

    MqttNodesTest.awaitTrue("both handed over", () -> host.emitted.size() >= 2);
    MqttNodesTest.awaitTrue("nothing left on disk", this::noFolder);
    assertThat(topics(host)).containsExactlyInAnyOrder("plant/1", "plant/new");
    // the file goes before the PUBCOMP is sent, so the broker may not have it yet
    MqttNodesTest.awaitTrue("completed", () -> !broker.pubcomps.isEmpty());
    assertThat(broker.pubcomps).as("the new one only").containsExactly("2:1");
  }

  /** Taken for a new message, the one on disk would be set aside and handed over as well. */
  @Test
  void aCopyRightAfterTheConnackOfASessionTheBrokerStillHasReplacesTheOneOnDisk()
      throws Exception {
    leaveOnDisk(1, 10);
    broker.pubrecLost(1);
    receiveBeforeTheConnectGoesOn();

    startNode(false, true);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));
    MqttNodesTest.awaitTrue("nothing left on disk", this::noFolder);
    assertThat(topics(host)).containsExactly("plant/1");
  }

  /**
   * With its node gone and its connection still open, a message was for no node: acknowledged,
   * dropped without a word, and never sent again.
   */
  @Test
  void aMessageThatArrivesWhileTheLastNodeStopsIsNotAcknowledged() throws Exception {
    startNode(false, true);
    broker.withholdsPubrel = true;
    broker.publish(1, "plant/1", "a".getBytes());
    MqttNodesTest.awaitTrue("received", () -> broker.released() == 1);
    MqttShared.betweenStopSteps =
        () -> {
          try {
            broker.sendPubrel(1);
            broker.sendAtQos1(2, "plant/2");
            Thread.sleep(300); // time for both to be acknowledged, were they to be
          } catch (java.net.SocketException e) {
            // the connection was closed first: neither can arrive
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        };

    stopNode();

    assertThat(host.emitted).isEmpty();
    assertThat(broker.pubacks).as("at QoS 1").isEmpty();
    assertThat(broker.pubcomps).as("at QoS 2").isEmpty();
    assertThat(files()).as("kept for the next start").hasSize(1);
    MqttShared.betweenStopSteps = null;
    startNode(false, true);
    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:1"));
    assertThat(topics(host)).containsExactly("plant/1");
  }

  @Test
  void stoppingOneOfTwoNodesKeepsTheirConnectionForTheOther() throws Exception {
    startNode(false, true);
    var otherHost = host(new MqttIn.Config("b", "other/#", 2, "text", 0), true);
    var other = new MqttIn();
    other.start(otherHost);
    try {
      MqttNodesTest.awaitTrue(
          "both connected",
          () -> otherHost.logLines.stream().anyMatch(l -> l.contains("Connected to")));

      node.stop(host);
      node = null;
      broker.publish(1, "other/1", "a".getBytes());

      MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("1:1"));
      assertThat(topics(otherHost)).containsExactly("other/1");
      assertThat(broker.connects()).as("one connection, never made again").isEqualTo(1);
      assertThat(MqttShared.openConnections()).isEqualTo(1);
    } finally {
      other.stop(otherHost);
    }
  }

  /** An older version kept nothing on disk, and may have left a message at the broker. */
  @Test
  void afterAnUpgradeAnOlderVersionsMessageIsCompletedAndTheNextRestartLosesNothing()
      throws Exception {
    broker.alreadyReleased(1);
    startNode(true, true);
    MqttNodesTest.awaitTrue("the old one completed", () -> broker.pubcomps.contains("1:1"));
    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue("received", () -> broker.released() == 1);
    stopNode();

    startNode(false, true);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.contains("2:2"));
    assertThat(topics(host)).containsExactly("plant/2");
  }

  // The lock that tells another version of the plugin that the messages are in use

  /** Whether another version of the plugin could take the lock now. */
  private boolean freeForAnotherVersion() throws Exception {
    try (var other = new OtherVersion()) {
      return other.take(serverFolder);
    }
  }

  @Test
  void anotherVersionGetsTheLockOnlyOnceTheLastConnectionHasEnded() throws Exception {
    startNode(false, true);
    var second = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), true);
    second.services.put(
        "b", new MqttBroker(broker.url(), "another-id", "anna", "s3cret", null, null, true));
    var in = new MqttIn();
    in.start(second);
    try {
      MqttNodesTest.awaitTrue(
          "both connected",
          () -> second.logLines.stream().anyMatch(l -> l.contains("Connected to")));

      node.stop(host);
      node = null;

      assertThat(freeForAnotherVersion()).as("one connection left").isFalse();
    } finally {
      in.stop(second);
    }
    MqttNodesTest.awaitTrue("free", this::isFree);
  }

  private boolean isFree() {
    try {
      return freeForAnotherVersion();
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  /** The file of that message is deleted when the flow takes it, however long after the stop. */
  @Test
  void theLockIsHeldWhileTheFlowStillHasAMessageAfterTheStop() throws Exception {
    startNode(false, true);
    var offered = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    duringEmit =
        () -> {
          duringEmit = null;
          offered.countDown();
          await(goOn);
        };
    try {
      broker.publish(1, "plant/1", "a".getBytes());
      await(offered);

      stopNode(); // returns once the connection's own thread has ended

      assertThat(files()).hasSize(1);
      assertThat(freeForAnotherVersion()).isFalse();
    } finally {
      goOn.countDown();
    }
    MqttNodesTest.awaitTrue("free", this::isFree);
    assertThat(files()).as("deleted before the lock was let go").isEmpty();
  }

  /** As on a full disk, or a file system without locks. */
  @Test
  void aLockThatCannotBeMadeChangesNothingForTheMessages() throws Exception {
    Files.createDirectories(serverFolder.resolve("mqtt").resolve(MqttStoreLock.FILE));

    leaveOnDisk(1, 10);
    startNode(false, true);

    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.size() == 1);
    assertThat(topics(host)).containsExactly("plant/1");
  }

  @Test
  void aCleanSessionTakesTheLockOnlyForMessagesItFindsOnDisk() throws Exception {
    startNode(false, false);
    assertThat(serverFolder.resolve("mqtt")).as("nothing on disk, no lock").doesNotExist();
    stopNode();
    leaveOnDisk(1, 10);

    startNode(false, false);

    MqttNodesTest.awaitTrue("the one on disk is handed over", this::noFolder);
    assertThat(freeForAnotherVersion()).isFalse();
  }

  /** The program that holds the lock for {@link #aLockHeldByAnotherProcessIsNotWaitedFor}. */
  static final class HoldsTheLock {
    public static void main(String[] args) throws Exception {
      try (var file =
              java.nio.channels.FileChannel.open(
                  Path.of(args[0]), java.nio.file.StandardOpenOption.WRITE);
          var lock = file.lock()) {
        System.out.println("held " + lock.isValid());
        System.in.read(); // until the test ends it
      }
    }
  }

  /** In one process a second holder is refused at once anyway; only another one can be waited for. */
  @Test
  void aLockHeldByAnotherProcessIsNotWaitedFor() throws Exception {
    Path file = serverFolder.resolve("mqtt").resolve(MqttStoreLock.FILE);
    Files.createDirectories(file.getParent());
    Files.createFile(file);
    Process holder =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx32m",
                "-cp",
                Path.of(
                        HoldsTheLock.class
                            .getProtectionDomain()
                            .getCodeSource()
                            .getLocation()
                            .toURI())
                    .toString(),
                HoldsTheLock.class.getName(),
                file.toString())
            .redirectErrorStream(true)
            .start();
    var asked = new java.util.concurrent.CompletableFuture<Boolean>();
    try (var said = holder.inputReader()) {
      assertThat(said.readLine()).isEqualTo("held true");

      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  MqttStoreLock lock = MqttStoreLock.take(serverFolder, "one");
                  if (lock != null) {
                    lock.letGo();
                  }
                  asked.complete(lock != null);
                } catch (IOException | RuntimeException e) {
                  asked.completeExceptionally(e);
                }
              });

      assertThat(asked.get(30, java.util.concurrent.TimeUnit.SECONDS)).as("got it").isFalse();
    } finally {
      holder.destroyForcibly().waitFor(); // and a lock waited for all the same is given
    }
  }

  @Test
  void aRefusedLockLeavesNoFileOpen() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        Files.isDirectory(Path.of("/proc/self/fd")), "only Linux lists the open files");
    try (var other = new OtherVersion()) {
      assertThat(other.take(serverFolder)).isTrue();
      Path file = serverFolder.resolve("mqtt").resolve(MqttStoreLock.FILE).toRealPath();
      assertThat(timesOpen(file)).as("the holder's own").isEqualTo(1);

      for (int i = 0; i < 50; i++) {
        assertThat(MqttStoreLock.take(serverFolder, "one")).isNull();
      }

      assertThat(timesOpen(file)).isEqualTo(1);
    }
  }

  private static long timesOpen(Path file) throws IOException {
    try (Stream<Path> open = Files.list(Path.of("/proc/self/fd"))) {
      return open.filter(
              f -> {
                try {
                  return Files.readSymbolicLink(f).equals(file);
                } catch (IOException e) {
                  return false; // closed while it was listed
                }
              })
          .count();
    }
  }

  @Test
  void aLockAskedForAtEveryConnectIsLetGoWithTheOneStop() throws Exception {
    startNode(false, true);
    int before = broker.connects();
    broker.cut();
    MqttNodesTest.awaitTrue("connected again", () -> broker.connects() > before);

    stopNode();

    MqttNodesTest.awaitTrue("free", this::isFree);
  }

  /** Its thread may start late: nobody would let go of a lock it took then. */
  @Test
  void aTakeOverThatComesAfterTheConnectionHasEndedChangesNothing() throws Exception {
    leaveOnDisk(1, 10);
    List<Path> left = files();
    var link =
        MqttShared.open(
            new MqttShared.Settings(broker.url(), "elsewhere", null, null, false, false),
            0,
            new MqttShared.Events() {},
            null,
            null,
            serverFolder,
            "one");
    try {
      var field = MqttShared.Link.class.getDeclaredField("connection");
      field.setAccessible(true);
      Object connection = field.get(link);
      var close = connection.getClass().getDeclaredMethod("close");
      close.setAccessible(true);
      close.invoke(connection);
      MqttNodesTest.awaitTrue("the connection ended", link::ended);
      assertThat(isFree()).as("the lock before").isTrue();

      link.takeOver(
          left.getFirst().getParent().getFileName().toString(),
          "plant/#",
          () -> {});

      Thread.sleep(300);
      assertThat(files()).isEqualTo(left);
      assertThat(isFree()).as("the lock").isTrue();
    } finally {
      link.close();
    }
  }

  // The mark that says whether an older version may have run in between

  private Path session() {
    return new MqttQos2Store(serverFolder, broker.url(), "qos2-store").folder();
  }

  private Path markFile() {
    return serverFolder.resolve("mqtt").resolve(MqttStoreLock.MARK);
  }

  private boolean alarmStarts(String words) {
    String now = host.alarm;
    return now != null && now.startsWith(words);
  }

  /** Starts the node without waiting for its connection. */
  private void startWithMark(String mark, boolean busy) throws Exception {
    host = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), true);
    host.pluginDataMark = mark;
    if (busy) {
      host.emitRefusal = new Overloaded(MqttWithoutLossTest.REASON);
    }
    node = new MqttIn();
    node.start(host);
  }

  private static final String HANDED_OVER = "kept on disk from an earlier session: handed over now.";

  /**
   * The broker's PUBREL can be for a message an older version took under the same packet id: the file
   * of that id was handed to the flow as that message. The flow is busy, so an answer to the PUBREL
   * shows that the file does not wait for it.
   */
  @ParameterizedTest
  @ValueSource(strings = {"another mark", "no mark", "no mark kept"})
  void afterAnOlderVersionMayHaveRunNoFileIsTheAnswerToAPubrel(String what) throws Exception {
    leaveOnDisk(2, 10);
    if (what.equals("no mark kept")) {
      Files.delete(markFile());
    }
    startWithMark(
        switch (what) {
          case "another mark" -> "two";
          case "no mark" -> null;
          default -> "one";
        },
        true);

    MqttNodesTest.awaitTrue("both PUBRELs answered", () -> broker.pubcomps.size() == 2);
    assertThat(host.emitted).isEmpty();
    MqttNodesTest.awaitTrue("said", () -> said("have the numbers of messages set aside"));
    host.emitRefusal = null;

    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 2);
    assertThat(topics(host)).as("in order").containsExactlyElementsOf(plant(1, 2));
    assertThat(said("2 QoS 2 messages " + HANDED_OVER)).as("%s", host.logLines).isTrue();
    assertThat(host.logLines)
        .contains(
            "warn: Check your flow: the broker finished sending 2 QoS 2 messages that have the"
                + " numbers of messages set aside. The node cannot tell if an older version took"
                + " them; the broker does not send them again.");
    assertThat(said("that this node no longer has")).as("not said twice").isFalse();
  }

  @Test
  void withTheSameMarkNothingIsSetAside() throws Exception {
    leaveOnDisk(2, 10);

    startWithMark("one", true);

    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    Thread.sleep(300);
    assertThat(broker.pubcomps).as("they wait for the flow").isEmpty();
    assertThat(files()).containsExactly(session().resolve("1.publish"), session().resolve("2.publish"));
    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("completed", () -> broker.pubcomps.size() == 2);
    assertThat(topics(host)).containsExactlyElementsOf(plant(1, 2));
    assertThat(said(HANDED_OVER)).isFalse();
  }

  @Test
  void theNewMarkIsKeptSoTheNextStartSetsNothingAside() throws Exception {
    startWithMark("two", false);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    stopNode();
    assertThat(markFile()).hasContent("two");

    startWithMark(null, false);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    stopNode();
    assertThat(markFile()).as("none is never kept as one").doesNotExist();
  }

  /** The server ended after the files were set aside and before the mark was written. */
  @Test
  void setAsideTwiceAMessageIsHandedOverOnce() throws Exception {
    leaveOnDisk(2, 10);
    MqttQos2Store.setAllAside(serverFolder.resolve("mqtt"));
    List<Path> once = files();

    startWithMark("two", true);

    MqttNodesTest.awaitTrue("both PUBRELs answered", () -> broker.pubcomps.size() == 2);
    assertThat(files()).as("the same names").isEqualTo(once);
    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("handed over", this::noFolder);
    assertThat(topics(host)).containsExactlyElementsOf(plant(1, 2));
  }

  /** A second connection of the same version must not take away what the first is using. */
  @Test
  void onlyTheFirstConnectionSetsMessagesAside() throws Exception {
    startWithMark(null, true);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    broker.publish(1, "plant/1", new byte[10]);
    MqttNodesTest.awaitTrue("received", () -> broker.released() == 1);
    try (var elsewhere = new SessionBroker()) {
      var second = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), true);
      second.pluginDataMark = null;
      second.services.put(
          "b", new MqttBroker(elsewhere.url(), "another", null, null, null, null, true));
      var in = new MqttIn();
      in.start(second);
      try {
        MqttNodesTest.awaitTrue("connected", () -> elsewhere.connects() == 1);
        assertThat(files()).containsExactly(session().resolve("1.publish"));
      } finally {
        in.stop(second);
      }
    }
  }

  @Test
  void aNodeWaitsForAnOlderVersionAndSetsAsideWhatThatOneWroteMeanwhile() throws Exception {
    leaveOnDisk(1, 10);
    MqttShared.stableMillis = 300; // the alarm ends once the connection stays up
    int before = broker.connects();
    try (var other = new OtherVersion()) {
      assertThat(other.take(serverFolder)).isTrue();

      startWithMark("one", true);

      MqttNodesTest.awaitTrue("said", () -> alarmStarts("Restart the server: "));
      assertThat(host.alarm)
          .startsWith(
              "Restart the server: an older version of MQTT In still holds the QoS 2 messages on"
                  + " disk, so this node does not connect to "
                  + broker.url()
                  + ". Trying again in ");
      assertThat(broker.connects()).as("the messages stay at the broker").isEqualTo(before);
      Files.copy(session().resolve("1.publish"), session().resolve("2.publish"));
      broker.alreadyReleased(2);
    }

    MqttNodesTest.awaitTrue("both PUBRELs answered", () -> broker.pubcomps.size() == 2);
    assertThat(host.emitted).as("neither is the answer to a PUBREL").isEmpty();
    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 2);
    MqttNodesTest.awaitTrue("said once it is over", () -> host.alarm == null);
  }

  /** Or every later start of the node would set its messages aside again, and may send them twice. */
  @Test
  void afterAWaitForAnOlderVersionTheNextStartSetsNothingAside() throws Exception {
    try (var other = new OtherVersion()) {
      assertThat(other.take(serverFolder)).isTrue();
      startWithMark("one", true);
      MqttNodesTest.awaitTrue("said", () -> alarmStarts("Restart the server: "));
    }
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    broker.publish(1, "plant/1", new byte[10]);
    MqttNodesTest.awaitTrue("received", () -> broker.released() == 1);
    stopNode();
    assertThat(files()).containsExactly(session().resolve("1.publish"));

    startWithMark("one", true);

    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    Thread.sleep(300);
    assertThat(files()).containsExactly(session().resolve("1.publish"));
    assertThat(said(HANDED_OVER)).isFalse();
  }

  @Test
  void waitingForAnOlderVersionIsNotGivenUpOn() throws Exception {
    var failed = new java.util.concurrent.atomic.AtomicInteger();
    var tries = new java.util.concurrent.atomic.AtomicInteger();
    try (var other = new OtherVersion()) {
      assertThat(other.take(serverFolder)).isTrue();
      try (var link =
          MqttShared.open(
              new MqttShared.Settings(broker.url(), "patient", null, null, false, true),
              1,
              new MqttShared.Events() {
                @Override
                public void retrying(MqttShared.Retry retry) {
                  tries.incrementAndGet();
                }

                @Override
                public void failed(String why, Throwable cause) {
                  failed.incrementAndGet();
                }
              },
              null,
              null,
              serverFolder,
              "one")) {
        MqttNodesTest.awaitTrue("three tries said", () -> tries.get() >= 3);
      }
    }
    assertThat(failed.get()).isZero();
  }

  /** "Give up after" counts the time without the broker, not that before it was asked at all. */
  @ParameterizedTest
  @ValueSource(strings = {"an older version", "the flow of the connection before"})
  void theWaitBeforeTheFirstConnectIsNotCountedLaterEither(String waitsFor) throws Exception {
    long giveUp = 3_000;
    var settings =
        new MqttShared.Settings(broker.url(), "patient", null, null, false, true);
    var failed = new java.util.concurrent.atomic.AtomicInteger();
    var goOn = new CountDownLatch(1);
    try (var other = new OtherVersion()) {
      if (waitsFor.equals("an older version")) {
        assertThat(other.take(serverFolder)).isTrue();
      } else {
        var offered = new CountDownLatch(1);
        var first =
            MqttShared.open(settings, 0, new MqttShared.Events() {}, null, null, serverFolder, "one");
        first.receive(
            "plant/#",
            2,
            in -> {
              offered.countDown();
              await(goOn);
              return MqttShared.Delivery.TAKEN;
            });
        MqttNodesTest.awaitTrue("connected", first::connected);
        broker.publish(1, "plant/1", "a".getBytes());
        await(offered);
        first.close();
      }
      broker.away = true;
      int before = broker.triesWhileAway.get();
      try (var link =
          MqttShared.open(
              settings,
              giveUp,
              new MqttShared.Events() {
                @Override
                public void failed(String why, Throwable cause) {
                  failed.incrementAndGet();
                }
              },
              null,
              null,
              serverFolder,
              "one")) {
        Thread.sleep(giveUp + 300);
        assertThat(broker.triesWhileAway.get()).as("it waits").isEqualTo(before);
        other.close();
        goOn.countDown();

        MqttNodesTest.awaitTrue(
            "asked twice", () -> broker.triesWhileAway.get() >= before + 4);
        assertThat(failed.get()).as("given up on at once").isZero();
        MqttNodesTest.awaitTrue("given up on in the end", () -> failed.get() == 1);
      }
    } finally {
      goOn.countDown();
      broker.away = false;
    }
  }

  /** Said again at every look, while the flow had it and another connection used the session. */
  @Test
  void whatWasAsideIsSaidOnceWhileAnotherConnectionUsesTheSession() throws Exception {
    startNode(true, true);
    broker.publish(1, "plant/1", "a".getBytes());
    MqttNodesTest.awaitTrue("received", () -> broker.released() == 1);
    Files.copy(
        session().resolve("1.publish"),
        session().resolve("earlier-001798672843187-00007-" + new java.util.UUID(1, 2) + ".publish"));
    var second = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), false);
    second.emitRefusal = new Overloaded(MqttWithoutLossTest.REASON);
    var other = new MqttIn();
    other.start(second);
    try {
      MqttNodesTest.awaitTrue(
          "said", () -> second.logLines.stream().anyMatch(l -> l.contains(HANDED_OVER)));
      Thread.sleep(500); // ten more looks
      assertThat(second.logLines).filteredOn(l -> l.contains(HANDED_OVER)).hasSize(1);
      assertThat(files()).as("the session's own is left").contains(session().resolve("1.publish"));
    } finally {
      other.stop(second);
    }
  }

  @Test
  void withoutAKeptSessionANodeConnectsAndHandsOverOnceTheOlderVersionIsGone() throws Exception {
    leaveOnDisk(1, 10);
    MqttQos2Store.setAllAside(serverFolder.resolve("mqtt"));
    try (var other = new OtherVersion()) {
      assertThat(other.take(serverFolder)).isTrue();

      startNode(false, false); // returns once it is connected

      Thread.sleep(300);
      assertThat(host.emitted).isEmpty();
      assertThat(files()).hasSize(1);
    }
    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
    assertThat(topics(host)).containsExactly("plant/1");
  }

  @Test
  void anMqttOutWithAKeptSessionWaitsToo() throws Exception {
    var outHost = host(new MqttOut.Config("b", "other", 0, false, null, null, 5), true);
    var out = new MqttOut();
    try (var other = new OtherVersion()) {
      assertThat(other.take(serverFolder)).isTrue();
      out.start(outHost);
      MqttNodesTest.awaitTrue(
          "said",
          () -> outHost.alarm != null && outHost.alarm.startsWith("Restart the server: "));
      assertThat(broker.connects()).isZero();
    } finally {
      try {
        MqttNodesTest.awaitTrue("connected", () -> broker.connects() == 1);
      } finally {
        out.stop(outHost);
      }
    }
  }

  @Test
  void whileAMessageCannotBeSetAsideTheNodeDoesNotConnect() throws Exception {
    leaveOnDisk(2, 10);
    int before = broker.connects();
    MqttQos2Store.beforeWrite =
        file -> {
          if (file.endsWith("2.publish")) {
            throw new IOException("Input/output error");
          }
        };

    startWithMark("two", true);

    MqttNodesTest.awaitTrue("said", () -> alarmStarts("Check the disk and the rights on the server's data folder: "));
    assertThat(host.alarm)
        .contains("does not connect to " + broker.url())
        .contains(": Input/output")
        .hasSizeLessThanOrEqualTo(200);
    assertThat(broker.connects()).isEqualTo(before);
    assertThat(markFile()).as("the old mark stays").hasContent("one");
    MqttQos2Store.beforeWrite = null;

    MqttNodesTest.awaitTrue("both PUBRELs answered", () -> broker.pubcomps.size() == 2);
    host.emitRefusal = null;
    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 2);
  }

  @Test
  void aMarkThatCannotBeWrittenKeepsNoMessageBack() throws Exception {
    leaveOnDisk(1, 10);
    Files.delete(markFile());
    Files.createDirectories(markFile().resolve("in the way"));

    startWithMark("one", false);

    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
    assertThat(said("A QoS 2 message " + HANDED_OVER)).isTrue();
  }

  @Test
  void theServerLogSaysThatTheMarkCannotBeWritten() throws Exception {
    Files.createDirectories(markFile().resolve("in the way"));
    var serverLog = java.util.logging.Logger.getLogger(MqttStoreLock.class.getName());
    List<String> warnings = new CopyOnWriteArrayList<>();
    var handler =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord r) {
            if (r.getLevel().intValue() >= java.util.logging.Level.WARNING.intValue()) {
              warnings.add(r.getMessage());
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    serverLog.addHandler(handler);
    try {
      startWithMark("one", false);
      MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    } finally {
      serverLog.removeHandler(handler);
    }

    assertThat(warnings)
        .singleElement(org.assertj.core.api.InstanceOfAssertFactories.STRING)
        .startsWith("Check the disk and the rights on ")
        .contains("mark cannot be written");
  }

  @Test
  void aPubrelThatComesAgainForAMessageSetAsideIsCountedOnce() throws Exception {
    leaveOnDisk(1, 10);
    broker.silentAtConnect = true;
    startWithMark("two", true);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));

    broker.sendPubrel(1);
    broker.sendPubrel(1); // our PUBCOMP was lost

    MqttNodesTest.awaitTrue("both answered", () -> broker.pubcomps.size() == 2);
    MqttNodesTest.awaitTrue("said", () -> said("the broker finished sending"));
    assertThat(said("the broker finished sending 1 QoS 2 message that has the number of a message"))
        .as("%s", host.logLines)
        .isTrue();
  }

  /**
   * Or every node would wait for good: such a file has no packet id to set it aside with. The one of
   * this session is deleted before; that of a service no longer there stays.
   */
  @Test
  void whatAWriteCutShortLeftInAnotherSessionKeepsNoMessageFromBeingSetAside() throws Exception {
    leaveOnDisk(1, 10);
    Path another = new MqttQos2Store(serverFolder, broker.url(), "another").folder();
    Files.write(Files.createDirectories(another).resolve("7.part"), new byte[100]);

    startWithMark("two", false);

    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
    assertThat(said("A QoS 2 message " + HANDED_OVER)).isTrue();
  }

  /** Each connection counts anew: what was said of the one before is not said again. */
  @Test
  void aPubrelForAMessageSetAsideIsSaidForItsConnectionOnly() throws Exception {
    leaveOnDisk(1, 10);
    broker.silentAtConnect = true;
    startWithMark("two", true);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    broker.sendPubrel(1);
    MqttNodesTest.awaitTrue("said", () -> said("the broker finished sending 1 QoS 2 message"));

    broker.cut();
    MqttNodesTest.awaitTrue("connected again", () -> said("Connected again to"));
    broker.sendPubrel(7); // one that nobody here has

    MqttNodesTest.awaitTrue("the other said", () -> !releasedUnknown().isEmpty());
    assertThat(host.logLines).filteredOn(l -> l.contains("of a message set aside")).hasSize(1);
  }

  /** The numbers of a new session are not those of the messages set aside. */
  @Test
  void afterANewSessionAPubrelIsNotTakenForOneOfAMessageSetAside() throws Exception {
    leaveOnDisk(1, 10);
    broker.forgetSession();
    startWithMark("two", true);
    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));

    broker.sendPubrel(1);

    MqttNodesTest.awaitTrue("said", () -> !releasedUnknown().isEmpty());
    assertThat(said("of a message set aside")).isFalse();
  }

  /** After an update the older version is often still stopping. */
  @Test
  void aShortWaitForAnOlderVersionIsNotSaid() throws Exception {
    MqttShared.unitMillis = 400;
    try (var other = new OtherVersion()) {
      assertThat(other.take(serverFolder)).isTrue();
      startWithMark("one", false);
      Thread.sleep(600);
    }

    MqttNodesTest.awaitTrue("connected", () -> said("Connected to"));
    assertThat(host.alarms).isEmpty();
    assertThat(said("an older version of MQTT In")).isFalse();
  }

  /** The lock as another version of the plugin has it: only the file tells the two of each other. */
  static final class OtherVersion implements AutoCloseable {
    private java.nio.channels.FileChannel file;

    boolean take(Path serverFolder) throws IOException {
      Path folder = Files.createDirectories(serverFolder.resolve("mqtt"));
      file =
          java.nio.channels.FileChannel.open(
              folder.resolve("lock"),
              java.nio.file.StandardOpenOption.CREATE,
              java.nio.file.StandardOpenOption.WRITE);
      try {
        return file.tryLock() != null;
      } catch (java.nio.channels.OverlappingFileLockException e) {
        return false; // another holder in this process
      }
    }

    @Override
    public void close() throws IOException {
      if (file != null) {
        file.close();
      }
    }
  }

  // Two connections of one session: the flow still has a message of the one before

  private MqttBroker withPassword(String password) {
    return new MqttBroker(broker.url(), "qos2-store", "anna", password, null, null, true);
  }

  private static boolean connected(TestHost<?> h, int times) {
    return h.logLines.stream().filter(l -> l.contains("Connected to")).count() >= times;
  }

  /** The flow holds on to message 1 until {@code goOn}. */
  private void theFlowHoldsMessage1(CountDownLatch goOn) throws Exception {
    startNode(false, true);
    var offered = new CountDownLatch(1);
    duringEmit =
        () -> {
          duringEmit = null;
          offered.countDown();
          await(goOn);
        };
    broker.publish(1, "plant/1", "a".getBytes());
    await(offered);
  }

  /** Stops the node while its flow holds message 1, and starts it again: not awaited. */
  private TestHost<MqttIn.Config> startAgainWhileTheFlowHoldsMessage1(
      CountDownLatch goOn, String how) throws Exception {
    theFlowHoldsMessage1(goOn);
    var first = host;
    if (how.endsWith("not connected at the stop")) {
      broker.away = true;
      broker.cut();
      MqttNodesTest.awaitTrue("lost", () -> said("No connection to"));
    }
    stopNode();
    broker.away = false;
    host = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), true);
    if (how.startsWith("another password")) {
      host.services.put("b", withPassword("changed"));
    }
    node = new MqttIn();
    node.start(host);
    return first;
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "the same settings",
        "another password",
        "another password, not connected at the stop"
      })
  void theNextConnectionWaitsForTheMessageTheFlowStillHas(String how) throws Exception {
    var goOn = new CountDownLatch(1);
    try {
      var first = startAgainWhileTheFlowHoldsMessage1(goOn, how);
      Thread.sleep(2000); // past the second that the end of a connection waits for its flow
      assertThat(broker.connects()).as("no new connection yet").isEqualTo(1);
      assertThat(said("Not connected yet: the flow still has a QoS 2 message")).isTrue();

      goOn.countDown();

      MqttNodesTest.awaitTrue("connected", () -> connected(host, 1));
      MqttNodesTest.awaitTrue("1 completed", () -> !broker.pubcomps.isEmpty());
      host.emitRefusal = new Overloaded(MqttWithoutLossTest.REASON);
      broker.publish(1, "plant/new", "b".getBytes());
      MqttNodesTest.awaitTrue("the new 1 received", () -> broker.released() == 1);
      Thread.sleep(500);
      assertThat(files()).as("the new 1 is on disk").hasSize(1);
      host.emitRefusal = null;
      MqttNodesTest.awaitTrue("handed over", () -> !host.emitted.isEmpty());
      assertThat(topics(first)).containsExactly("plant/1");
      assertThat(topics(host)).containsExactly("plant/new");
    } finally {
      goOn.countDown();
    }
  }

  /** Starts a node again, without a kept session, while the flow of the one before has message 1. */
  private TestHost<MqttIn.Config> turnOffWhileTheFlowHoldsMessage1(CountDownLatch goOn)
      throws Exception {
    theFlowHoldsMessage1(goOn);
    var first = host;
    broker.publish(2, "plant/2", "b".getBytes());
    MqttNodesTest.awaitTrue("both received", () -> broker.released() == 2);
    stopNode();
    startNode(false, false); // returns once it is connected: that does not wait
    return first;
  }

  @Test
  void aCleanConnectHandsOverOnlyWhatTheFlowDidNotTake() throws Exception {
    var goOn = new CountDownLatch(1);
    try {
      var first = turnOffWhileTheFlowHoldsMessage1(goOn);
      Thread.sleep(2000); // past the second that the end of a connection waits for its flow
      assertThat(host.emitted).as("not while the flow has the one before").isEmpty();

      goOn.countDown();

      MqttNodesTest.awaitTrue("handed over", () -> !host.emitted.isEmpty());
      MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);
      assertThat(topics(first)).containsExactly("plant/1");
      assertThat(topics(host)).containsExactly("plant/2");
    } finally {
      goOn.countDown();
    }
  }

  @Test
  void aStopBeforeACleanConnectCouldHandOverLeavesTheMessagesForTheNextStart() throws Exception {
    var goOn = new CountDownLatch(1);
    try {
      turnOffWhileTheFlowHoldsMessage1(goOn);
      stopNode();
      goOn.countDown();
      MqttNodesTest.awaitTrue("message 1 done with", () -> fileCount() == 1);

      startNode(false, false);

      MqttNodesTest.awaitTrue("handed over", () -> !host.emitted.isEmpty());
      MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);
      assertThat(topics(host)).containsExactly("plant/2");
    } finally {
      goOn.countDown();
    }
  }

  private int fileCount() {
    try {
      return files().size();
    } catch (IOException | java.io.UncheckedIOException e) {
      return -1; // deleted while it was listed
    }
  }

  /** Another service with the same client id: its session on disk is its own while it is connected. */
  @Test
  void aCleanConnectLeavesTheMessagesOfAKeptSessionStillConnected() throws Exception {
    startNode(true, true);
    broker.publish(1, "plant/1", "a".getBytes());
    MqttNodesTest.awaitTrue("received", () -> broker.released() == 1);
    var second = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), false);
    var other = new MqttIn();
    other.start(second);
    try {
      MqttNodesTest.awaitTrue("connected", () -> connected(second, 1));
      Thread.sleep(500);
      assertThat(second.emitted).isEmpty();
      assertThat(files()).containsExactly(
          session().resolve("1.publish"));

      node.stop(host);
      node = null;

      MqttNodesTest.awaitTrue("handed over", () -> !second.emitted.isEmpty());
      assertThat(topics(second)).containsExactly("plant/1");
    } finally {
      other.stop(second);
    }
  }

  /** As the connection of another service with this client id leaves them. */
  private void copy(Path from, Path to) throws IOException {
    Files.createDirectories(to);
    try (Stream<Path> all = Files.list(from)) {
      for (Path file : all.toList()) {
        Files.copy(file, to.resolve(file.getFileName()));
      }
    }
  }

  @Test
  void aCleanConnectDoesNotWaitForAKeptSessionOfAnotherClientId() throws Exception {
    leaveOnDisk(1, 10);
    var second = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), true);
    var other = new MqttIn();
    try (var elsewhere = new SessionBroker()) {
      second.services.put(
          "b", new MqttBroker(elsewhere.url(), "another", null, null, null, null, true));
      other.start(second);
      try {
        MqttNodesTest.awaitTrue("connected", () -> connected(second, 1));

        startNode(false, false);

        MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
      } finally {
        other.stop(second);
      }
    }
  }

  @Test
  void aCleanConnectDoesNotWaitForAnotherCleanOneOfTheSameClientId() throws Exception {
    leaveOnDisk(1, 10);
    Path putBy = serverFolder.resolve("put-by");
    Files.move(session(), putBy);
    var second = host(new MqttIn.Config("b", "plant/#", 2, "text", 0), false);
    second.services.put(
        "b", new MqttBroker(broker.url(), "qos2-store", "anna", "changed", null, null, false));
    var other = new MqttIn();
    other.start(second);
    try {
      MqttNodesTest.awaitTrue("connected", () -> connected(second, 1));
      Files.move(putBy, session());

      startNode(false, false);

      MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
    } finally {
      other.stop(second);
    }
  }

  @Test
  void aCleanConnectionLooksAgainAtEachConnect() throws Exception {
    leaveOnDisk(1, 10);
    Path putBy = serverFolder.resolve("put-by");
    copy(session(), putBy);
    startNode(false, false);
    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
    MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);
    copy(putBy, session());

    broker.cut();

    MqttNodesTest.awaitTrue("the next one too", () -> host.emitted.size() == 2);
  }

  @Test
  void theLockIsHeldWhileTheFlowHasAMessageHandedOverAfterACleanConnect() throws Exception {
    leaveOnDisk(1, 10);
    var offered = new CountDownLatch(1);
    var goOn = new CountDownLatch(1);
    duringEmit =
        () -> {
          duringEmit = null;
          offered.countDown();
          await(goOn);
        };
    try {
      startNode(false, false);
      await(offered);

      stopNode();
      Thread.sleep(1500); // past the second that the end of a connection waits for its flow

      assertThat(freeForAnotherVersion()).isFalse();
    } finally {
      goOn.countDown();
    }
    MqttNodesTest.awaitTrue("free", this::isFree);
  }

  @Test
  void aCleanConnectDeletesWhatAWriteCutShortLeft() throws Exception {
    leaveOnDisk(1, 10);
    Files.write(session().resolve("7.part"), new byte[100]);

    startNode(false, false);

    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
    MqttNodesTest.awaitTrue("the folder is gone", this::noFolder);
  }

  /** A connection with a kept session is made under that lock, and may use the files from then on. */
  @Test
  void nothingIsSetAsideWhileAConnectionIsBeingMade() throws Exception {
    var goOn = new CountDownLatch(1);
    try {
      var first = turnOffWhileTheFlowHoldsMessage1(goOn);
      var field = MqttShared.class.getDeclaredField("CONNECTIONS");
      field.setAccessible(true);
      synchronized (field.get(null)) {
        goOn.countDown();
        MqttNodesTest.awaitTrue("message 1 done with", () -> fileCount() == 1);
        Thread.sleep(500);
        assertThat(files()).containsExactly(session().resolve("2.publish"));
      }
      MqttNodesTest.awaitTrue("handed over", () -> !host.emitted.isEmpty());
      assertThat(topics(first)).containsExactly("plant/1");
    } finally {
      goOn.countDown();
    }
  }

  /** The flow had it, and the node still warned that it might not have arrived. */
  @Test
  void aMessageTheFlowTookOfTheConnectionBeforeIsNotSaidAsOneTheNodeNoLongerHas()
      throws Exception {
    var goOn = new CountDownLatch(1);
    try {
      var first = startAgainWhileTheFlowHoldsMessage1(goOn, "another password");
      broker.alreadyReleased(2); // one that nobody here has
      goOn.countDown();

      MqttNodesTest.awaitTrue("both answered", () -> broker.pubcomps.size() == 2);
      MqttNodesTest.awaitTrue("said", () -> !releasedUnknown().isEmpty());
      Thread.sleep(500);
      assertThat(releasedUnknown())
          .singleElement(org.assertj.core.api.InstanceOfAssertFactories.STRING)
          .contains("the broker finished sending 1 that this node no longer has");
      assertThat(topics(first)).containsExactly("plant/1");
    } finally {
      goOn.countDown();
    }
  }

  @Test
  void aMessageThatCannotBeSetAsideNowIsSaidOnceAndTriedAgain() throws Exception {
    leaveOnDisk(1, 10);
    var writable = Files.getPosixFilePermissions(session());
    Files.setPosixFilePermissions(
        session(), java.nio.file.attribute.PosixFilePermissions.fromString("r-x------"));
    try {
      org.junit.jupiter.api.Assumptions.assumeFalse(
          Files.isWritable(session()), "this user may write everywhere");
      startNode(false, false);
      MqttNodesTest.awaitTrue("said", () -> said("cannot be handed over now"));
      Thread.sleep(500); // ten more tries
      assertThat(host.logLines)
          .filteredOn(l -> l.contains("cannot be handed over now"))
          .singleElement(org.assertj.core.api.InstanceOfAssertFactories.STRING)
          .startsWith(
              "info: QoS 2 messages kept on disk from an earlier session cannot be handed over now;"
                  + " the node tries again every second (");
      assertThat(host.emitted).isEmpty();
    } finally {
      Files.setPosixFilePermissions(session(), writable);
    }

    MqttNodesTest.awaitTrue("handed over", () -> host.emitted.size() == 1);
  }

  @Test
  void aStopEndsTheWaitForTheMessageTheFlowStillHas() throws Exception {
    var goOn = new CountDownLatch(1);
    try {
      startAgainWhileTheFlowHoldsMessage1(goOn, "another password");
      Thread.sleep(300);
      var field = MqttIn.class.getDeclaredField("link");
      field.setAccessible(true);
      var waiting = (MqttShared.Link) field.get(node);
      long from = System.nanoTime();
      stopNode();
      assertThat(System.nanoTime() - from).isLessThan(3_000_000_000L);
      // while the flow still holds the message: a thread left waiting would hold up the next start
      MqttNodesTest.awaitTrue("the waiting connection ended", waiting::ended);
      assertThat(System.nanoTime() - from)
          .as("before the flow lets go by itself, 30 s after it got the message")
          .isLessThan(15_000_000_000L);
      goOn.countDown();
      Thread.sleep(500);
      assertThat(broker.connects()).isEqualTo(1);
    } finally {
      goOn.countDown();
    }
  }

  /** The nodes leave the refused connection one after the other; the first must wait as well. */
  @Test
  void twoNodesThatTakeUpACorrectedPasswordWaitForTheMessageTheFlowStillHas() throws Exception {
    var goOn = new CountDownLatch(1);
    var second = host(new MqttIn.Config("b", "other/#", 2, "text", 0), true);
    var other = new MqttIn();
    try {
      theFlowHoldsMessage1(goOn);
      other.start(second);
      MqttNodesTest.awaitTrue("both connected", () -> connected(second, 1));
      broker.refusesSignIn = true;
      broker.cut();
      MqttNodesTest.awaitTrue("the long wait", () -> broker.refused.get() == 4);
      broker.refusesSignIn = false;
      second.services.put("b", withPassword("changed"));
      MqttNodesTest.awaitTrue(
          "the first taken up",
          () -> second.logLines.stream().anyMatch(l -> l.contains("sign-in has changed")));
      host.services.put("b", withPassword("changed")); // seen at the next look
      MqttNodesTest.awaitTrue("taken up", () -> said("sign-in has changed"));
      Thread.sleep(2000);
      assertThat(broker.connects()).as("no new connection yet").isEqualTo(1);

      goOn.countDown();

      MqttNodesTest.awaitTrue("connected", () -> connected(host, 2) && connected(second, 2));
      MqttNodesTest.awaitTrue("1 completed", () -> !broker.pubcomps.isEmpty());
      Thread.sleep(500);
      assertThat(topics(host)).containsExactly("plant/1");
      assertThat(broker.connects()).isEqualTo(2);
    } finally {
      goOn.countDown();
      other.stop(second);
    }
  }

  /** Two services with the same settings, one corrected: the node of the other stays. */
  @Test
  void aNodeThatTookUpACorrectedPasswordDoesNotWaitForOneThatStays() throws Exception {
    startNode(false, true);
    var second = host(new MqttIn.Config("b", "other/#", 2, "text", 0), true);
    var other = new MqttIn();
    other.start(second);
    try {
      MqttNodesTest.awaitTrue("both connected", () -> connected(second, 1));
      broker.refusesSignIn = true;
      broker.cut();
      MqttNodesTest.awaitTrue("the long wait", () -> broker.refused.get() == 4);
      second.services.put("b", withPassword("changed"));
      broker.refusesSignIn = false;
      MqttNodesTest.awaitTrue("connected again", () -> connected(second, 2));
    } finally {
      other.stop(second);
    }
  }

  /** Two services with one client id: a mistake, but neither may wait for the other for ever. */
  @Test
  void aConnectionDoesNotWaitForOneOfTheSameSessionThatStaysOpen() throws Exception {
    startNode(false, true);
    var second = host(new MqttIn.Config("b", "other/#", 2, "text", 0), true);
    second.services.put("b", withPassword("of another service"));
    var other = new MqttIn();
    other.start(second);
    try {
      MqttNodesTest.awaitTrue("connected", () -> connected(second, 1));
    } finally {
      other.stop(second);
    }
  }
}
