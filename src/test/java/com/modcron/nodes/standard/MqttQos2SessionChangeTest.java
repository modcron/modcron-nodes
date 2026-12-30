// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import com.modcron.nodes.standard.MqttQos2StoreTest.SessionBroker;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.DoubleSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * QoS 2 messages on disk when the node is deployed with another client id or broker address. They
 * used to stay behind without a word: the folder is named by both, and the node looked only in the
 * new one.
 */
class MqttQos2SessionChangeTest {

  /** One MQTT In over its deploys: its node context stays, as in the engine. */
  private final class Deployed {
    final String topic;
    TestHost<MqttIn.Config> host;
    MqttIn node;

    /** Runs while the node hands a message to its flow. */
    volatile Runnable duringEmit;

    Deployed(String topic) {
      this.topic = topic;
    }

    void start(MqttBroker service, boolean busy) throws Exception {
      var before = host;
      host =
          new TestHost<>(new MqttIn.Config("b", topic, 2, "text", 0)) {
            @Override
            public void emit(String output, Message message) {
              Runnable hook = duringEmit;
              if (hook != null) {
                hook.run();
              }
              super.emit(output, message);
            }
          };
      if (before != null) {
        host.contexts.putAll(before.contexts);
      }
      host.serverPluginData = serverFolder;
      host.services.put("b", service);
      if (busy) {
        host.emitRefusal = new Overloaded(MqttWithoutLossTest.REASON);
      }
      node = new MqttIn();
      node.start(host);
      deployed.add(this);
    }

    void stop() {
      if (node != null) {
        node.stop(host);
        node = null;
      }
    }

    boolean said(String words) {
      return host.logLines.stream().anyMatch(l -> l.contains(words));
    }

    List<String> topics() {
      return host.emitted.stream()
          .map(e -> ((Message) e[1]).payload().path("topic").asString())
          .toList();
    }
  }

  private static final String HANDED_OVER = " kept on disk from an earlier session: handed over now.";

  @TempDir Path serverFolder;

  private final List<Deployed> deployed = new ArrayList<>();
  private DoubleSupplier savedJitter;
  private SessionBroker broker;
  private SessionBroker other;

  @BeforeEach
  void start() throws Exception {
    savedJitter = MqttShared.jitter;
    MqttShared.unitMillis = 50;
    MqttShared.jitter = () -> 1.0;
    broker = new SessionBroker();
    other = new SessionBroker();
  }

  @AfterEach
  void stop() throws Exception {
    deployed.forEach(Deployed::stop);
    MqttNodesTest.awaitTrue("all connections closed", () -> MqttShared.openConnections() == 0);
    MqttShared.unitMillis = 1000;
    MqttShared.jitter = savedJitter;
    broker.close();
    other.close();
  }

  private static MqttBroker service(String url, String clientId, boolean keep) {
    return new MqttBroker(url, clientId, null, null, null, null, keep);
  }

  private List<Path> files() throws IOException {
    try (Stream<Path> all = Files.walk(serverFolder)) {
      return all.filter(Files::isRegularFile)
          .filter(f -> !f.endsWith(MqttStoreLock.FILE) && !f.endsWith(MqttStoreLock.MARK))
          .sorted()
          .toList();
    }
  }

  private static void allGone() throws Exception {
    MqttNodesTest.awaitTrue("the clients gone", () -> MqttShared.openConnections() == 0);
  }

  /** Three messages on disk for client id "first", their PUBREC sent, the node stopped. */
  private Deployed threeLeftOnDisk() throws Exception {
    var in = new Deployed("plant/#");
    in.start(service(broker.url(), "first", true), true);
    MqttNodesTest.awaitTrue("connected", () -> in.said("Connected to"));
    for (int i = 1; i <= 3; i++) {
      broker.publish(i, "plant/" + i, new byte[10]);
    }
    MqttNodesTest.awaitTrue("every PUBREC", () -> broker.released() == 3);
    in.stop();
    allGone();
    assertThat(files()).as("on disk after the stop").hasSize(3);
    return in;
  }

  private void assertHandedOverOnce(Deployed in, MqttBroker service) throws Exception {
    MqttNodesTest.awaitTrue("handed over", () -> in.host.emitted.size() >= 3);
    assertThat(in.topics()).as("in order").containsExactly("plant/1", "plant/2", "plant/3");
    assertThat(in.said("3 QoS 2 messages" + HANDED_OVER)).as("%s", in.host.logLines).isTrue();
    MqttNodesTest.awaitTrue(
        "nothing left on disk",
        () -> {
          try {
            return files().isEmpty();
          } catch (IOException | java.io.UncheckedIOException e) {
            return false; // deleted while it was listed
          }
        });
    in.stop();
    allGone();
    in.start(service, false);
    MqttNodesTest.awaitTrue("connected", () -> in.said("Connected to"));
    Thread.sleep(300);
    assertThat(in.topics()).as("not again after the next start").isEmpty();
  }

  @Test
  void withAnotherClientIdTheMessagesOnDiskAreHandedOver() throws Exception {
    Deployed in = threeLeftOnDisk();
    broker.forgetSession(); // the broker has none for the new id
    var service = service(broker.url(), "second", true);

    in.start(service, false);

    assertHandedOverOnce(in, service);
  }

  @Test
  void atAnotherAddressTheMessagesOnDiskAreHandedOver() throws Exception {
    Deployed in = threeLeftOnDisk();
    var service = service(other.url(), "first", true);

    in.start(service, false);

    assertHandedOverOnce(in, service);
  }

  @Test
  void withoutAClientIdAndAKeptSessionTheMessagesOnDiskAreHandedOver() throws Exception {
    Deployed in = threeLeftOnDisk();
    var service = service(other.url(), "", false);

    in.start(service, false);

    assertHandedOverOnce(in, service);
  }

  /** The new broker is away until after another restart: the session before is still known. */
  @Test
  void messagesNotHandedOverBeforeTheNextRestartAreHandedOverAfterIt() throws Exception {
    Deployed in = threeLeftOnDisk();
    other.away = true;
    var service = service(other.url(), "second", true);
    in.start(service, false);
    MqttNodesTest.awaitTrue("tried", () -> other.triesWhileAway.get() > 0);
    in.stop();
    allGone();
    assertThat(in.host.emitted).isEmpty();
    assertThat(files()).as("still on disk").hasSize(3);

    other.away = false;
    in.start(service, false);

    MqttNodesTest.awaitTrue("handed over", () -> in.host.emitted.size() >= 3);
    assertThat(in.topics()).containsExactlyInAnyOrder("plant/1", "plant/2", "plant/3");
  }

  /** Two nodes on one session, one moves away: it takes its own messages, once the other let go. */
  @Test
  void aSessionAnotherNodeStillUsesIsLeftUntilThatNodeStops() throws Exception {
    var service = service(broker.url(), "shared", true);
    var stays = new Deployed("plant/a/#");
    var moves = new Deployed("plant/b/#");
    stays.start(service, true);
    moves.start(service, true);
    MqttNodesTest.awaitTrue("connected", () -> stays.said("Connected to"));
    broker.publish(1, "plant/a/1", new byte[10]);
    broker.publish(2, "plant/b/2", new byte[10]);
    MqttNodesTest.awaitTrue("both on disk", () -> broker.released() == 2);
    moves.stop();
    stays.stop();
    allGone();
    broker.withholdsPubrel = true;
    broker.silentAtConnect = true;
    stays.start(service, true);

    moves.start(service(other.url(), "moved", true), false);
    MqttNodesTest.awaitTrue("connected", () -> moves.said("Connected to"));
    Thread.sleep(300);
    assertThat(moves.host.emitted).as("the other connection has the folder").isEmpty();
    stays.stop();

    MqttNodesTest.awaitTrue("its own handed over", () -> !moves.host.emitted.isEmpty());
    assertThat(moves.topics()).containsExactly("plant/b/2");
    assertThat(files()).as("the other node's stays").hasSize(1);
  }

  /** Moved between the folders of two sessions, a file must not meet another version of the plugin. */
  @Test
  void theLockIsHeldOnceMessagesOfTheSessionBeforeWereTakenOver() throws Exception {
    Deployed in = threeLeftOnDisk();
    Path before = files().getFirst().getParent();
    other.away = true; // the lock is not taken for a connect

    in.start(service(other.url(), "second", false), false);

    MqttNodesTest.awaitTrue("taken over", () -> !Files.exists(before));
    try (var another = new MqttQos2StoreTest.OtherVersion()) {
      assertThat(another.take(serverFolder)).isFalse();
    }
  }

  /** The connection has ended, its message has not: taken over, the flow got it twice. */
  @Test
  void aMessageTheFlowStillHasIsNotTakenOverForAnotherClientId() throws Exception {
    var goOn = new java.util.concurrent.CountDownLatch(1);
    var offered = new java.util.concurrent.CountDownLatch(1);
    var in = new Deployed("plant/#");
    try {
      in.start(service(broker.url(), "first", true), false);
      MqttNodesTest.awaitTrue("connected", () -> in.said("Connected to"));
      in.duringEmit =
          () -> {
            in.duringEmit = null;
            offered.countDown();
            try {
              goOn.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          };
      broker.publish(1, "plant/1", new byte[10]);
      offered.await();
      var first = in.host;
      in.stop();
      allGone();
      broker.forgetSession();

      in.start(service(broker.url(), "second", true), false);
      MqttNodesTest.awaitTrue("connected", () -> in.said("Connected to"));
      Thread.sleep(2000); // past the second that the end of a connection waits for its flow
      goOn.countDown();

      MqttNodesTest.awaitTrue("the flow took it", () -> !first.emitted.isEmpty());
      Thread.sleep(500);
      assertThat(first.emitted).hasSize(1);
      assertThat(in.topics()).as("not again").isEmpty();
      assertThat(files()).isEmpty();
    } finally {
      goOn.countDown();
    }
  }
}
