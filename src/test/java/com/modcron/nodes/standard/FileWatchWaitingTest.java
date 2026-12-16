// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Context;
import com.modcron.node.ContextFull;
import com.modcron.node.FileChange;
import com.modcron.node.FileRef;
import com.modcron.node.FileWatchSource;
import com.modcron.node.Files;
import com.modcron.node.Message;
import com.modcron.node.Overloaded;
import com.modcron.node.TriggerDisabled;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * File Watch's waiting changes, with a test host: the bound on how many wait, what is said when it
 * is passed, and what happens to waiting changes when the node stops or is disabled.
 */
class FileWatchWaitingTest {
  static final String REASON = "the inbox of g is closed for want of memory; try again later";

  /** A file reference that names a file and answers as an existing one. */
  static FileRef file(String path) {
    return (FileRef)
        Proxy.newProxyInstance(
            FileRef.class.getClassLoader(),
            new Class<?>[] {FileRef.class},
            (proxy, m, args) ->
                switch (m.getName()) {
                  case "area" -> "files";
                  case "path" -> path;
                  case "text" -> "files:" + path;
                  case "exists", "isDirectory" -> true;
                  case "size" -> 1L;
                  case "modified" -> Instant.parse("2026-12-16T08:00:00Z");
                  case "toString" -> "files:" + path;
                  case "hashCode" -> path.hashCode();
                  case "equals" -> proxy == args[0];
                  default -> throw new UnsupportedOperationException(m.getName());
                });
  }

  /** A test host with a folder watch the test drives: {@link #change} is what the engine calls. */
  static class Host extends TestHost<FileWatch.Config> {
    volatile Consumer<FileChange> on;

    Host() {
      super(new FileWatch.Config("files:in", true, true, true, false, null, 0.3, 1.0));
      clock = java.time.Clock.fixed(Instant.parse("2026-12-16T08:30:00Z"), java.time.ZoneOffset.UTC);
    }

    @Override
    public Files files() {
      return new Files() {
        @Override
        public java.util.List<String> areas() {
          return java.util.List.of("files");
        }

        @Override
        public FileRef file(String area, String path) {
          return FileWatchWaitingTest.file(path);
        }

        @Override
        public FileRef file(String text) {
          return FileWatchWaitingTest.file(text.substring(text.indexOf(':') + 1));
        }
      };
    }

    @Override
    public FileWatchSource fileWatch() {
      return (folder, options, consumer) -> {
        on = consumer;
        return () -> on = null;
      };
    }

    void change(String path) {
      on.accept(new FileChange(file(path), FileChange.Kind.CREATED, now()));
    }

    String pathOf(int i) {
      return ((Message) emitted.get(i)[1]).payload().get("path").asString();
    }
  }

  @Test
  void refusedChangesWaitAndGoOutInOrderOnceThereIsRoom() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    h.change("in/b.txt");
    assertThat(h.emitted).isEmpty();
    assertThat(h.alarm).isEqualTo("the flow is backed up: 1 change waits since 08:30 UTC");
    h.tick.accept(null); // still refused: nothing out, nothing lost
    assertThat(h.emitted).isEmpty();
    h.emitRefusal = null;
    h.tick.accept(null);
    assertThat(h.emitted).hasSize(2);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
    assertThat(h.pathOf(1)).isEqualTo("in/b.txt");
    assertThat(h.alarm).isNull();
    h.tick.accept(null);
    assertThat(h.emitted).as("never twice").hasSize(2);
    h.change("in/c.txt");
    assertThat(h.emitted).hasSize(3);
  }

  @Test
  void pastTheBoundAChangeIsDroppedAndToldInWords() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 0; i < FileWatch.MOST_WAITING + 5; i++) h.change("in/f-" + i + ".txt");
    assertThat(h.logLines.stream().filter(l -> l.contains("was dropped")))
        .as("the first drop of a run is logged, the rest counted")
        .singleElement()
        .asString()
        .contains("in/f-" + FileWatch.MOST_WAITING + ".txt")
        .contains("10,000 changes already wait");
    h.advance(Duration.ofSeconds(11));
    h.tick.accept(null);
    assertThat(h.alarm)
        .isEqualTo("the flow is backed up: 10,000 changes wait, 5 dropped since 08:30 UTC");
    h.emitRefusal = null;
    h.tick.accept(null);
    assertThat(h.emitted).hasSize(FileWatch.MOST_WAITING);
    assertThat(h.alarm).isNull();
    assertThat(h.logLines).anyMatch(l -> l.contains("5 were dropped meanwhile"));
  }

  @Test
  void oneIsSaidInTheSingular() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    node.stop(h);
    assertThat(h.logLines).anyMatch(l -> l.contains("1 change waits for the flow: it is kept, and offered again"));
    assertThat(FileWatch.busyAlarm(1, 1, java.time.Instant.parse("2026-12-16T08:30:00Z")))
        .isEqualTo("the flow is backed up: 1 change waits, 1 dropped since 08:30 UTC");
  }

  @Test
  void changesStillWaitingWhenTheNodeStopsAreKeptAndSentOnceAfterTheNextStart() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    h.change("in/b.txt");
    node.stop(h);
    assertThat(h.emitted).isEmpty();
    assertThat(kept(h)).hasSize(2);
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").isString())
        .as("one text value, not a tree")
        .isTrue();
    assertThat(h.logLines).anyMatch(l -> l.contains("2 changes wait for the flow: they are kept, and offered again"));
    // a new node (a deploy, a restart of the server) on the same context, with room now
    h.emitRefusal = null;
    var again = new FileWatch();
    again.start(h);
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY)).isNull();
    h.change("in/c.txt"); // seen after the start: behind the kept ones
    assertThat(h.emitted).hasSize(3);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
    assertThat(h.pathOf(1)).isEqualTo("in/b.txt");
    assertThat(h.pathOf(2)).isEqualTo("in/c.txt");
    h.tick.accept(null);
    assertThat(h.emitted).as("never twice").hasSize(3);
    again.stop(h);
    assertThat(h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY)).isNull();
  }

  @Test
  void aDisableWhileChangesWaitKeepsThemForTheEnable() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    h.emitRefusal = new TriggerDisabled("disabled"); // being disabled: the next try is refused so
    h.tick.accept(null);
    node.stop(h);
    h.emitRefusal = null;
    var again = new FileWatch();
    again.start(h);
    h.tick.accept(null);
    assertThat(h.emitted).hasSize(1);
    assertThat(h.pathOf(0)).isEqualTo("in/a.txt");
  }

  @Test
  void aContextWithoutRoomKeepsTheOldestThatFitAndTheLogSaysHowManyWereNot() throws Exception {
    Host h =
        new Host() {
          @Override
          public Context context(Context.Level level) {
            Context real = super.context(level);
            return new Context() {
              public tools.jackson.databind.JsonNode get(String key) {
                return real.get(key);
              }

              public void set(String key, tools.jackson.databind.JsonNode value) {
                if (value.path("count").asInt() > 3) throw new ContextFull("no room");
                real.set(key, value);
              }

              public void delete(String key) {
                real.delete(key);
              }

              public tools.jackson.databind.JsonNode update(
                  String key,
                  java.util.function.UnaryOperator<tools.jackson.databind.JsonNode> change) {
                return real.update(key, change);
              }

              public java.util.Set<String> keys() {
                return real.keys();
              }
            };
          }
        };
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 0; i < 10; i++) h.change("in/f-" + i + ".txt");
    node.stop(h);
    var kept = kept(h);
    assertThat(kept).hasSize(2); // 10, 5, 2: halved until it fits
    assertThat(kept.get(0).path(0).asString()).isEqualTo("files:in/f-0.txt");
    assertThat(h.logLines)
        .anyMatch(
            l ->
                l.contains(
                    "8 waiting changes were not kept over the stop, so they are not sent: the"
                        + " node's context had no room."));
  }

  /** The kept changes' rows, read back from the one text value. */
  static tools.jackson.databind.JsonNode kept(Host h) {
    return Json.MAPPER.readTree(
        h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").asString());
  }

  @Test
  void atMostAThousandAreKeptAndTheLogSaysHowManyWereNot() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    for (int i = 0; i < FileWatch.MOST_KEPT + 1; i++) h.change("in/f-" + i + ".txt");
    node.stop(h);
    var kept = kept(h);
    assertThat(kept).hasSize(FileWatch.MOST_KEPT);
    assertThat(kept.get(0).path(0).asString()).as("the oldest are kept").isEqualTo("files:in/f-0.txt");
    assertThat(h.logLines).anyMatch(l -> l.contains("1,000 changes wait for the flow: they are kept"));
    assertThat(h.logLines)
        .anyMatch(
            l ->
                l.contains(
                    "1 waiting change was not kept over the stop, so it is not sent: more than this"
                        + " node keeps over a stop (at most 1,000 changes or 256 KB)."));
  }

  @Test
  void atMost256KbAreKeptWhicheverComesFirst() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    String longName = "n".repeat(400);
    for (int i = 0; i < FileWatch.MOST_KEPT; i++) h.change("in/" + longName + "-" + i + ".txt");
    node.stop(h);
    String text = h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").asString();
    assertThat(FileWatch.cost(text)).isLessThanOrEqualTo(FileWatch.MOST_KEPT_BYTES);
    var kept = kept(h);
    assertThat(kept.size()).isBetween(400, FileWatch.MOST_KEPT - 1);
    assertThat(kept.get(0).path(0).asString()).endsWith("-0.txt");
    int lost = FileWatch.MOST_KEPT - kept.size();
    assertThat(h.logLines)
        .anyMatch(l -> l.contains(lost + " waiting changes were not kept over the stop") && l.contains("256 KB"));
  }

  @Test
  void namesPastLatin1CountTwiceAndStillFit() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    String name = "\u65e5".repeat(200); // past Latin-1: two bytes a character
    for (int i = 0; i < FileWatch.MOST_KEPT; i++) h.change("in/" + name + "-" + i + ".txt");
    node.stop(h);
    String text = h.context(Context.Level.NODE).get(FileWatch.WAITING_KEY).path("changes").asString();
    assertThat(FileWatch.cost(text)).isLessThanOrEqualTo(FileWatch.MOST_KEPT_BYTES);
    assertThat(kept(h).size()).isPositive();
  }

  @Test
  void changesKeptForAnotherFolderAreNotSent() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new Overloaded(REASON);
    h.change("in/a.txt");
    node.stop(h);
    h.emitRefusal = null;
    var moved =
        new Host() {
          {
            contexts.putAll(h.contexts);
          }

          @Override
          public FileWatch.Config config() {
            return new FileWatch.Config("files:other", true, true, true, false, null, 0.3, 1.0);
          }
        };
    var again = new FileWatch();
    again.start(moved);
    moved.tick.accept(null);
    assertThat(moved.emitted).isEmpty();
    assertThat(moved.logLines).anyMatch(l -> l.contains("1 change kept from before was for another folder (files:in) and was not sent."));
  }

  @Test
  void aDisabledTriggerReportsNothingAndSaysNothing() throws Exception {
    Host h = new Host();
    var node = new FileWatch();
    node.start(h);
    h.emitRefusal = new TriggerDisabled("disabled");
    h.change("in/a.txt");
    h.emitRefusal = null;
    h.tick.accept(null);
    assertThat(h.emitted).isEmpty();
    assertThat(h.alarms).isEmpty();
  }
}
