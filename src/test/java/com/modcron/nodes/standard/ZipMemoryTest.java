// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import com.modcron.node.Field;
import com.modcron.node.Message;
import com.modcron.node.NoConfig;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerHost;
import com.modcron.node.TriggerNode;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * What happens when an unzip is too big for the inboxes' memory: the engine's own words, on the
 * error output, and the node carries on. The engine has a small inbox share (the smallest it takes,
 * 1 MiB), as a server with little heap has, so a few MiB unpacked are too much for it.
 */
class ZipMemoryTest {
  static final JsonMapper JSON = JsonMapper.builder().build();
  Engine engine;

  @NodeType(id = "zip-memory-start", name = "Start", category = "triggers")
  public static class Start implements TriggerNode<NoConfig> {
    static final AtomicReference<TriggerHost<NoConfig>> HOST = new AtomicReference<>();

    @Override
    public void start(TriggerHost<NoConfig> host) {
      HOST.set(host);
    }
  }

  @NodeType(id = "zip-memory-sink", name = "Sink")
  public static class Sink implements ProcessNode<Sink.Config> {
    static final Map<String, LinkedBlockingQueue<Message>> GOT = new ConcurrentHashMap<>();

    public record Config(@Field String key) {}

    static LinkedBlockingQueue<Message> of(String key) {
      return GOT.computeIfAbsent(key, k -> new LinkedBlockingQueue<>());
    }

    @Override
    public Outputs onMessage(Message in, NodeHost<Config> host) {
      of(host.config().key()).add(in);
      return Outputs.none();
    }
  }

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
    Sink.GOT.clear();
    Start.HOST.set(null);
  }

  static Node node(String id, String type, Object config) {
    return new Node(id, null, id, type, JSON.valueToTree(config), null, null);
  }

  static Connection wire(String from, String output, String to) {
    return new Connection(
        from + "-" + output + "-" + to, new Connection.From(from, output), new Connection.To(to));
  }

  /** Start → Zip (unzip) → out; Zip's errors → error; the inboxes may hold 1 MiB. */
  void run() throws Exception {
    run(0, Sizes.MIB);
  }

  void run(long workShare, long inboxes) throws Exception {
    engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(Start.class, Sink.class, Zip.class)
            // the heap is plentiful as far as the engine can tell: only the inboxes' share is small
            .memoryGauge(() -> 10, () -> 100)
            .inboxBytes(inboxes)
            .workBytes(workShare, 0)
            .build();
    engine.start();
    engine
        .configure()
        .putFlow(
            new Flow(
                "f",
                "default",
                "f",
                "",
                List.of(
                    node("start", "zip-memory-start", Map.of()),
                    node("unzip", "zip", Map.of("operation", "unzip")),
                    node("sink-out", "zip-memory-sink", Map.of("key", "out")),
                    node("sink-error", "zip-memory-sink", Map.of("key", "error"))),
                List.of(
                    wire("start", "out", "unzip"),
                    wire("unzip", "out", "sink-out"),
                    wire("unzip", "error", "sink-error")),
                List.of()));
    assertThat(engine.configure().check().problems().stream().filter(p -> p.severity().name().equals("ERROR")).toList()).isEmpty();
    engine.configure().deploy("test");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (Start.HOST.get() == null && System.nanoTime() < end) Thread.sleep(10);
  }

  static void send(byte[] zip) {
    TriggerHost<NoConfig> host = Start.HOST.get();
    host.emit("out", host.newMessage(JSON.createObjectNode()).withAttachment("in.zip", "application/zip", zip));
  }

  @Test
  void anUnzipTooBigForTheInboxesGoesToTheErrorOutputWithTheEnginesWordsAndTheNextOneIsRead()
      throws Exception {
    run();
    // 8 MiB unpacked from an archive of about 350 KiB: the archive fits the inboxes, its contents do not
    java.util.Map<String, byte[]> entries = new java.util.LinkedHashMap<>();
    for (int i = 0; i < 8; i++) entries.put("part" + i + ".bin", ZipArchives.plain(Sizes.MIB));
    byte[] big = ZipArchives.zip(entries);
    assertThat(big.length).as("the archive itself is small").isLessThan(600 * 1024);
    send(big);

    Message failed = Sink.of("error").poll(10, TimeUnit.SECONDS);
    assertThat(failed).as("the error output got the message").isNotNull();
    // the engine's words for a message the inboxes have no room for, with its size
    // the words are the engine's and have changed before: the meaning is what is held here (it was
    // refused for memory, nothing was carried, and the size of the message is named)
    assertThat(failed.error().what())
        .startsWith("refused: the server is low on memory and the inboxes hold all the messages it allows")
        .contains("not carried")
        .contains("8.0 MiB");
    assertThat(Sink.of("out")).as("nothing was emitted").isEmpty();

    // the node goes on: a small unzip is read, once the inboxes have drained and reopened
    byte[] small = ZipArchives.zipOfText("a.txt", "hello");
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    Message ok = null;
    while (ok == null && System.nanoTime() < end) {
      try {
        send(small);
      } catch (RuntimeException e) {
        Thread.sleep(200);
        continue;
      }
      ok = Sink.of("out").poll(1, TimeUnit.SECONDS);
    }
    assertThat(ok).as("a small zip is unpacked afterwards").isNotNull();
    assertThat(ok.attachments()).containsOnlyKeys("a.txt");
  }

  /**
   * The server gives a reservation past its working-memory share only to a node that holds nothing
   * else. Unzip asks for the entry's size first, so alone it is given; it is never refused for the
   * few bytes it held itself (the 16 MiB entry at 128m).
   */
  @Test
  void anUnzipPastTheWorkingMemoryShareIsGivenItAloneAndIsNotRefusedForItsOwnBytes()
      throws Exception {
    run(4 * Sizes.MIB, 256 * Sizes.MIB);
    send(ZipArchives.zip("big.bin", ZipArchives.plain(16 * Sizes.MIB)));
    Message ok = Sink.of("out").poll(30, TimeUnit.SECONDS);
    assertThat(ok).as("unpacked; error: " + (Sink.of("error").peek() == null ? "none" : Sink.of("error").peek().error().what())).isNotNull();
    assertThat(ok.attachments()).containsOnlyKeys("big.bin");
  }
}
