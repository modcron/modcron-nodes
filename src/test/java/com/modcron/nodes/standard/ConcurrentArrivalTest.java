// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Several threads send many messages into one Join, Delay (delay from a path) or keyed Batch at the
 * same moment. These are the node types that hand messages back as "not yet" (engine A
 * handed-back message missed an arrival that came while the handler still had it, and could then
 * be offered out of order).
 *
 * <p><b>What "arrival order" is observable.</b> {@code NodeHarness.send} returns once the message
 * is in the node's inbox. So if one send <i>returned</i> before another <i>started</i> (by
 * {@code System.nanoTime}), the first message arrived first; this holds for every pair from one
 * thread and for any pair from two threads that did not overlap. Two sends that overlap in time
 * have no observable order, and the tests allow either. "Follows arrival order" below means: no
 * message leaves after one that definitely arrived later, within its group, batch or equal delay.
 */
class ConcurrentArrivalTest {

  private static final int THREADS = 6;

  /** When a send started and when it returned, in {@code System.nanoTime} units. */
  record Sent(long start, long end) {}

  /** Sends payloads[i] from thread (i mod threads), all released at once by a start gate. */
  static Sent[] sendConcurrently(NodeHarness h, List<String> payloads, int threads)
      throws Exception {
    return sendConcurrently(h, payloads, threads, 0);
  }

  /** As above, each thread pausing {@code pauseNanos} after each send (spreads the arrivals). */
  static Sent[] sendConcurrently(
      NodeHarness h, List<String> payloads, int threads, long pauseNanos) throws Exception {
    Sent[] sent = new Sent[payloads.size()];
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      CountDownLatch ready = new CountDownLatch(threads);
      CountDownLatch go = new CountDownLatch(1);
      List<Future<?>> done = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final int first = t;
        done.add(
            pool.submit(
                () -> {
                  ready.countDown();
                  go.await();
                  for (int i = first; i < payloads.size(); i += threads) {
                    long start = System.nanoTime();
                    h.send(payloads.get(i));
                    sent[i] = new Sent(start, System.nanoTime());
                    if (pauseNanos > 0) {
                      LockSupport.parkNanos(pauseNanos);
                    }
                  }
                  return null;
                }));
      }
      ready.await();
      go.countDown();
      for (Future<?> f : done) {
        f.get(30, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
    }
    return sent;
  }

  /** Fails if a message in {@code ids} (output order) left after one that arrived after it. */
  static void assertFollowsArrival(String what, List<Integer> ids, Sent[] sent) {
    for (int i = 0; i < ids.size(); i++) {
      for (int j = i + 1; j < ids.size(); j++) {
        int earlier = ids.get(i);
        int later = ids.get(j);
        if (sent[later].end() < sent[earlier].start()) {
          throw new AssertionError(
              what
                  + ": message "
                  + later
                  + " arrived before message "
                  + earlier
                  + " (its send returned before the other began) but came after it; order was "
                  + ids);
        }
      }
    }
  }

  static int id(JsonNode payload) {
    return payload.get("id").asInt();
  }

  static void assertNothingFailed(NodeHarness h) {
    assertThat(h.received("error"))
        .as("error output")
        .extracting(m -> m.error() == null ? String.valueOf(m.payload()) : m.error().what())
        .isEmpty();
  }

  // ---------------------------------------------------------------- Join

  @Test
  void joinInCountModeLosesAndRepeatsNothingAndKeepsArrivalOrder() throws Exception {
    int count = 3;
    int total = 360;
    List<String> payloads = new ArrayList<>();
    for (int i = 0; i < total; i++) {
      payloads.add("{\"id\":" + i + "}");
    }
    try (NodeHarness h =
        NodeHarness.of(Join.class)
            .config(Map.of("mode", "count", "count", count, "timeoutSeconds", 0))
            .start()) {
      Sent[] sent = sendConcurrently(h, payloads, THREADS);
      h.awaitHandled(total);

      List<Message> out = h.received("out");
      assertThat(out).hasSize(total / count);
      assertNothingFailed(h);
      Set<Integer> seen = new HashSet<>();
      for (Message m : out) {
        JsonNode parts = m.payload();
        assertThat(parts.size()).isEqualTo(count);
        List<Integer> ids = new ArrayList<>();
        for (int i = 0; i < parts.size(); i++) {
          ids.add(id(parts.get(i)));
        }
        assertThat(seen.addAll(ids)).as("no message in two joins: %s", ids).isTrue();
        assertFollowsArrival("join of " + ids, ids, sent);
      }
      assertThat(seen).hasSize(total);
    }
  }

  @Test
  void joinInKeyModeCompletesEveryGroupOnceWithPartsInterleavedAcrossThreads() throws Exception {
    int groups = 80;
    int perGroup = 4;
    // id = position in the list; the list is shuffled so each group's parts land on different
    // threads at different moments.
    List<String> payloads = new ArrayList<>();
    for (int g = 0; g < groups; g++) {
      for (int p = 0; p < perGroup; p++) {
        payloads.add("{\"g\":\"g" + g + "\",\"part\":" + p + "}");
      }
    }
    Collections.shuffle(payloads, new Random(83));
    List<String> withIds = new ArrayList<>();
    Map<Integer, String> groupOf = new TreeMap<>();
    for (int i = 0; i < payloads.size(); i++) {
      String p = payloads.get(i);
      withIds.add("{\"id\":" + i + "," + p.substring(1));
      groupOf.put(i, p.substring(p.indexOf("\"g\":\"") + 5, p.indexOf("\",")));
    }
    try (NodeHarness h =
        NodeHarness.of(Join.class)
            .config(
                Map.of(
                    "mode", "key", "keyPath", "payload.g", "count", perGroup, "timeoutSeconds", 0))
            .start()) {
      Sent[] sent = sendConcurrently(h, withIds, THREADS);
      h.awaitHandled(withIds.size());

      List<Message> out = h.received("out");
      assertThat(out).hasSize(groups);
      assertNothingFailed(h);
      Set<String> groupsSeen = new HashSet<>();
      Set<Integer> idsSeen = new HashSet<>();
      for (Message m : out) {
        JsonNode parts = m.payload();
        assertThat(parts.size()).isEqualTo(perGroup);
        List<Integer> ids = new ArrayList<>();
        Set<String> theseGroups = new HashSet<>();
        for (int i = 0; i < parts.size(); i++) {
          ids.add(id(parts.get(i)));
          theseGroups.add(parts.get(i).get("g").asString());
        }
        assertThat(theseGroups).as("one group per join: %s", ids).hasSize(1);
        assertThat(groupsSeen.addAll(theseGroups)).as("group joined once").isTrue();
        assertThat(idsSeen.addAll(ids)).as("no message twice").isTrue();
        assertFollowsArrival("group " + theseGroups, ids, sent);
      }
      assertThat(groupsSeen).hasSize(groups);
      assertThat(idsSeen).hasSize(withIds.size());
    }
  }

  // ---------------------------------------------------------------- Delay

  @Test
  void delayFromAPathSendsEveryMessageOnceAndNotBeforeItsDueTime() throws Exception {
    delayFromAPath(false);
  }

  /**
   * Of two messages with the same delay, the one that arrived first leaves first: by arrival stamp
   * when they came in different rounds, and, when the stamps are equal (one round), by the order
   * the inbox numbered them ({@code arrivalSeq}), seen here as one send returning before the other
   * began.
   */
  @Test
  void delayFromAPathLetsEqualDelaysLeaveInArrivalOrder() throws Exception {
    delayFromAPath(true);
  }

  /**
   * 300 messages with delays of 0 to 50 ms, sent in ten rounds of 30 from six threads at once. The
   * harness clock stands still within a round and moves 5 ms between rounds, so messages fall due
   * while others are still arriving; a last advance lets everything left fall due.
   */
  private void delayFromAPath(boolean checkOrder) throws Exception {
    int rounds = 10;
    int perRound = 30;
    int total = rounds * perRound;
    Duration step = Duration.ofMillis(5);
    Random random = new Random(83);
    int[] millis = new int[total];
    List<String> payloads = new ArrayList<>();
    for (int i = 0; i < total; i++) {
      millis[i] = random.nextInt(51); // 0..50 ms: about six messages for each value
      payloads.add("{\"id\":" + i + ",\"d\":" + millis[i] / 1000.0 + "}");
    }
    try (NodeHarness h =
        NodeHarness.of(Delay.class)
            .config(Map.of("mode", "path", "delayPath", "payload.d"))
            .start()) {
      Sent[] sent = new Sent[total];
      for (int r = 0; r < rounds; r++) {
        Sent[] s = sendConcurrently(h, payloads.subList(r * perRound, (r + 1) * perRound), THREADS);
        System.arraycopy(s, 0, sent, r * perRound, perRound);
        h.advance(step);
      }
      h.advance(Duration.ofMillis(51));
      h.awaitHandled(total);

      List<Message> out = h.received("out");
      assertThat(out).hasSize(total);
      assertNothingFailed(h);
      Set<Integer> seen = new HashSet<>();
      Map<Integer, List<Integer>> byDelay = new TreeMap<>();
      Map<Integer, Instant> arrivedAt = new TreeMap<>();
      for (Message m : out) {
        int id = id(m.payload());
        assertThat(seen.add(id)).as("message %d left twice", id).isTrue();
        Instant left = m.previous(1).at(); // this node's hop
        Instant arrived = m.previous(2).at(); // the harness input's hop: the same clock reading
        assertThat(m.previous(1).nodeTypeId()).isEqualTo("delay");
        assertThat(Duration.between(arrived, left))
            .as("message %d with delay %d ms", id, millis[id])
            .isGreaterThanOrEqualTo(Duration.ofMillis(millis[id]));
        arrivedAt.put(id, arrived);
        byDelay.computeIfAbsent(millis[id], k -> new ArrayList<>()).add(id);
      }
      assertThat(seen).hasSize(total);
      if (!checkOrder) {
        return;
      }
      int byStamp = 0;
      int bySeq = 0;
      for (var e : byDelay.entrySet()) {
        List<Integer> ids = e.getValue();
        for (int i = 0; i < ids.size(); i++) {
          for (int j = i + 1; j < ids.size(); j++) {
            int first = ids.get(i);
            int second = ids.get(j); // left the node after `first`
            Instant a = arrivedAt.get(first);
            Instant b = arrivedAt.get(second);
            if (!a.equals(b)) {
              byStamp++;
              assertThat(b)
                  .as("delay %d ms: message %d left after %d but arrived before it", e.getKey(),
                      second, first)
                  .isAfter(a);
            } else if (sent[second].end() < sent[first].start()) {
              throw new AssertionError(
                  "delay " + e.getKey() + " ms: message " + second + " arrived before message "
                      + first + " (same stamp; its send returned first) but left after it");
            } else if (sent[first].end() < sent[second].start()) {
              bySeq++;
            }
          }
        }
      }
      assertThat(byStamp).as("pairs from different rounds").isGreaterThan(20);
      assertThat(bySeq).as("pairs with one stamp and a clear send order").isGreaterThan(5);
    }
  }

  // ---------------------------------------------------------------- Batch

  @Test
  void keyedBatchFillsFromConcurrentSendersEveryMessageInOneBatchOfItsKey() throws Exception {
    int keys = 5;
    int perKey = 70; // not a multiple of the size: the last batch of each key is the interval flush
    int size = 8;
    List<String> payloads = new ArrayList<>();
    Map<Integer, Integer> keyOf = new TreeMap<>();
    List<Integer> keyList = new ArrayList<>();
    for (int k = 0; k < keys; k++) {
      for (int n = 0; n < perKey; n++) {
        keyList.add(k);
      }
    }
    Collections.shuffle(keyList, new Random(83));
    for (int i = 0; i < keyList.size(); i++) {
      payloads.add("{\"id\":" + i + ",\"key\":\"k" + keyList.get(i) + "\"}");
      keyOf.put(i, keyList.get(i));
    }
    // The harness clock stands still while the messages arrive, so no interval can pass then:
    // every key fills whole batches, and only the advance below lets the remainder go.
    Duration interval = Duration.ofSeconds(2);
    try (NodeHarness h =
        NodeHarness.of(Batch.class)
            .config(
                Map.of(
                    "mode", "either",
                    "size", size,
                    "intervalSeconds", interval.toMillis() / 1000.0,
                    "keyPath", "payload.key"))
            .start()) {
      Sent[] sent = sendConcurrently(h, payloads, THREADS);
      h.advance(interval);
      h.awaitHandled(payloads.size());

      List<Message> out = h.received("out");
      assertNothingFailed(h);
      Set<Integer> seen = new HashSet<>();
      Map<Integer, List<Integer>> batchSizes = new TreeMap<>();
      for (Message m : out) {
        JsonNode items = m.payload();
        List<Integer> ids = new ArrayList<>();
        Set<String> theseKeys = new HashSet<>();
        for (int i = 0; i < items.size(); i++) {
          ids.add(id(items.get(i)));
          theseKeys.add(items.get(i).get("key").asString());
        }
        assertThat(theseKeys).as("one key per batch: %s", ids).hasSize(1);
        assertThat(seen.addAll(ids)).as("no message in two batches: %s", ids).isTrue();
        assertFollowsArrival("batch " + theseKeys, ids, sent);
        batchSizes
            .computeIfAbsent(keyOf.get(ids.getFirst()), k -> new ArrayList<>())
            .add(ids.size());
      }
      assertThat(seen).hasSize(payloads.size());
      assertThat(batchSizes).hasSize(keys);
      for (var e : batchSizes.entrySet()) {
        List<Integer> sizes = new ArrayList<>(e.getValue());
        Collections.sort(sizes);
        // all full, except one final batch of what is left over
        assertThat(sizes)
            .as("batch sizes of key k%d", e.getKey())
            .containsExactlyInAnyOrderElementsOf(expectedSizes(perKey, size));
      }
    }
  }

  private static List<Integer> expectedSizes(int total, int size) {
    List<Integer> l = new ArrayList<>(Collections.nCopies(total / size, size));
    if (total % size != 0) {
      l.add(total % size);
    }
    return l;
  }
}
