// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * The memory a value parsed from JSON takes is counted from the text: lists and objects in every
 * copy the engine makes, texts and numbers once; so the shape of the JSON, not only its length,
 * decides it.
 */
class JsonTreeEstimateTest {
  static String list(int n, String item) {
    return TransformSmallHeapMain.list(n, item);
  }

  @Test
  void aLongerTextAddsItsCharactersOnceAtTheirWidthWhateverTheCopies() {
    long a = Json.treeEstimate("[\"abcdefgh\"]");
    long b = Json.treeEstimate("[\"abcdefghabcdefgh\"]");
    long wide = Json.treeEstimate("[\"abcdefg\u20acabcdefgh\"]");
    assertThat(b - a).isEqualTo(8); // eight Latin-1 characters, a byte each, once
    assertThat(wide - b).isEqualTo(16); // the same sixteen at two bytes each
  }

  /** Past the names kept apart, a repeated long name counts every time: more, never less. */
  @Test
  void longNamesPastTheKeptCharactersCountEachTime() {
    String name = "n".repeat(1000);
    int kept = Json.NAME_CHARS / name.length();
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; i < kept + 1; i++) {
      b.append(i == 0 ? "" : ",").append("{\"").append(name).append(i).append("\":1}");
    }
    String firstPast = b + ",{\"" + name + kept + "\":1}]";
    String firstKept = b + ",{\"" + name + 0 + "\":1}]";
    // the same objects either way; a name past the kept ones is counted again, a kept one is not
    assertThat(Json.treeEstimate(firstPast) - Json.treeEstimate(firstKept))
        .isGreaterThanOrEqualTo(name.length());
  }

  @Test
  void anEmptyListInAListCostsItsListInEveryCopy() {
    long one = Json.treeEstimate("[[]]");
    long two = Json.treeEstimate("[[],[]]");
    assertThat(two - one).isEqualTo(Json.COPIES * (16 + 24));
  }

  @Test
  void aFieldNameIsCountedOnceHoweverManyObjectsHaveIt() {
    long one = Json.treeEstimate("[{\"name\":1}]");
    long two = Json.treeEstimate("[{\"name\":1},{\"name\":1}]");
    long other = Json.treeEstimate("[{\"name\":1},{\"eman\":1}]");
    assertThat(other - two).isPositive(); // the second name is held as well
    assertThat(two - one).isEqualTo(Json.COPIES * (16 + 56 + 16 + 16 + 4 * 16 + 32) + 16);
  }

  @Test
  void theShapeDecidesNotOnlyTheLength() {
    int n = 1 << 20;
    long texts = Json.treeEstimate(list(n, "\"ab\""));
    long records = Json.treeEstimate(TransformSmallHeapMain.json(n));
    long nested = Json.treeEstimate(list(n, "[[1]]"));
    assertThat(texts).isLessThan(records);
    assertThat(records).isLessThan(nested);
  }

  @Test
  void textThatIsNotJsonIsCountedUpToWhereItStops() {
    assertThat(Json.treeEstimate("[[1],[2],")).isEqualTo(Json.treeEstimate("[[1],[2],]x"));
    assertThat(Json.treeEstimate("not json")).isPositive();
  }

  /**
   * A text value is counted from the source, without being read into a string: never less than
   * the string it becomes (its characters, two bytes each when one is past Latin-1), whatever its
   * escapes, and a long one without a copy of it (pinned by the MQTT limit test's allocations).
   */
  @Test
  void aTextIsCountedAtLeastAsTheStringItBecomes() {
    String plain = "x".repeat(100_000);
    String wide = "\u4e2d".repeat(100_000);
    String escaped = "\\u4e2d".repeat(20_000); // the escape as written: 6 characters each
    long empty = Json.treeEstimate("[\"\"]");
    assertThat(Json.treeEstimate("[\"" + plain + "\"]") - empty).isGreaterThanOrEqualTo(100_000);
    assertThat(Json.treeEstimate("[\"" + wide + "\"]") - empty).isGreaterThanOrEqualTo(200_000);
    assertThat(Json.treeEstimate("[\"" + escaped + "\"]") - empty).isGreaterThanOrEqualTo(40_000);
    assertThat(Json.treeEstimate("{\"a\":\"" + plain + "\",\"b\":1}"))
        .isGreaterThanOrEqualTo(Json.treeEstimate("{\"a\":\"\",\"b\":1}") + 100_000);
    assertThat(Json.treeEstimate("\"" + plain + "\"")).as("a text alone").isGreaterThanOrEqualTo(100_000);
  }

  /** The longest text value is found in the same walk, with its width; the parse's transient follows from it. */
  @Test
  void theLongestTextAndWhatTheParserHoldsWhileReadingIt() {
    Json.Estimate plain = Json.estimate("[\"ab\",\"" + "x".repeat(100_000) + "\",\"cd\"]");
    assertThat(plain.longestText()).isBetween(100_000L, 100_002L);
    assertThat(plain.wide()).isFalse();
    assertThat(Json.parseTransient(plain)).isEqualTo(3 * plain.longestText());
    assertThat(plain.tree()).isEqualTo(Json.treeEstimate("[\"ab\",\"" + "x".repeat(100_000) + "\",\"cd\"]"));

    Json.Estimate wide = Json.estimate("[\"" + "\u4e2d".repeat(100_000) + "\"]");
    assertThat(wide.wide()).isTrue();
    assertThat(Json.parseTransient(wide)).isEqualTo(4 * wide.longestText());

    assertThat(Json.parseTransient(Json.estimate("[\"" + "x".repeat(60_000) + "\"]")))
        .as("small texts: the parser's own buffers")
        .isZero();
    assertThat(Json.parseTransient(Json.estimate("[" + "1,".repeat(100_000) + "1]"))).isZero();
  }

  /**
   * Read from its UTF-8 bytes (MQTT In's large bodies), a text counts exactly as the text itself,
   * character for character, and parses to the same value or fails alike: the fuzz set with all that a parser meets, with each kind of thing
   * around it but a byte-order mark (refused in a text, so never read from bytes) or a zero byte in
   * the first four (the mapper takes the bytes for UTF-16 or UTF-32; MQTT In reads those as text), wide and
   * past-the-BMP texts, a long text, text that stops being JSON, and a slice of a larger array.
   */
  @Test
  void readFromItsBytesATextCountsAndParsesExactlyAsTheText() {
    java.util.Random r = new java.util.Random(0x878b);
    java.util.List<String> texts = new java.util.ArrayList<>();
    for (int round = 0; round < 4; round++) {
      String body = JsonEstimateOdditiesTest.body(r, 70_000 + r.nextInt(64 * 1024));
      for (String prefix : JsonEstimateOdditiesTest.PREFIXES) {
        if (prefix.indexOf('\uFEFF') >= 0) continue;
        for (String suffix : JsonEstimateOdditiesTest.SUFFIXES) texts.add(prefix + body + suffix);
      }
    }
    texts.add("{\"t\":\"" + "x".repeat(300_000) + "\"}");
    texts.add("{\"t\":\"" + "\u00e9".repeat(100_000) + "\",\"u\":\"" + "\u4e2d".repeat(90_000) + "\"}");
    texts.add("[\"" + "\ud83d\ude00".repeat(80_000) + "\",\"ab\"]");
    texts.add("[\"" + "a\\n\\u4e2d".repeat(20_000) + "\"]");
    texts.add("[{\"i\":1,\"v\":\"ab\"}," + "{\"\u00e9\":2}, oops");
    texts.add("[\"" + "x".repeat(100_000)); // the text never ends
    texts.removeIf(t -> t.substring(0, 4).indexOf('\u0000') >= 0); // read as UTF-16 from bytes
    for (String text : texts) {
      byte[] b = text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
      assertThat(Json.estimateChars(b, 0, b.length)).isEqualTo(text.length());
      assertThat(Json.estimateUtf8(b, 0, b.length)).as(text.substring(0, 20)).isEqualTo(Json.estimate(text));
      byte[] wider = new byte[b.length + 10];
      java.util.Arrays.fill(wider, (byte) '#');
      System.arraycopy(b, 0, wider, 7, b.length);
      assertThat(Json.estimateUtf8(wider, 7, b.length)).isEqualTo(Json.estimate(text));
      assertThat(Json.treeNeedUtf8(b, 0, b.length, text.length())).isEqualTo(Json.treeNeed(text));
      // and parses to the same value, or fails as the text does
      Object fromText;
      try {
        fromText = Json.MAPPER.readTree(text);
      } catch (RuntimeException e) {
        fromText = e.getClass();
      }
      Object fromBytes;
      try {
        fromBytes = Json.MAPPER.readTree(wider, 7, b.length);
      } catch (RuntimeException e) {
        fromBytes = e.getClass();
      }
      assertThat(fromBytes).as(text.substring(0, 20)).isEqualTo(fromText);
    }
  }

  /**
   * A text value longer than the mapper reads fails the parse once the parser holds the limit's
   * characters of it (it checks as its pieces grow): counted as what is built before it and the
   * pieces up to the limit, no builder and no string, from the text and from its bytes alike. An
   * escape (the text may be shorter than written) or a text that does not end keeps the full count.
   */
  @Test
  void aTextPastTheLimitIsCountedAsWhereTheParseStops() {
    long max = 100_000;
    String head = "[{\"i\":1,\"v\":\"ab\"},";
    String past = head + "\"" + "x".repeat(100_001) + "\" , {\"i\":2}]";
    Json.Estimate e = Json.estimate(past, max);
    assertThat(e.stops()).isTrue();
    assertThat(e.longestText()).isEqualTo(max);
    assertThat(Json.parseTransient(e)).isEqualTo(2 * max);
    assertThat(e.tree()).isLessThan(2_000); // the record before it, not the text
    byte[] b = past.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    assertThat(Json.estimateUtf8(b, 0, b.length, max)).isEqualTo(e);
    // exactly at the limit, with white space after its quote: read, so counted in full
    String at = head + "\"" + "x".repeat(100_000) + "\"" + " ".repeat(50_000) + "]";
    assertThat(Json.estimate(at, max).stops()).isFalse();
    assertThat(Json.parseTransient(Json.estimate(at, max))).isGreaterThanOrEqualTo(3 * max);
    // escapes read as one character each: past the limit once read, it stops; within, it is read
    String escapedPast = head + "\"" + "x\\n".repeat(50_001) + "\"]";
    assertThat(Json.estimate(escapedPast, max)).isEqualTo(new Json.Estimate(e.tree(), max, false, true));
    String escapedWithin = head + "\"" + "\\u0041".repeat(90_000) + "\"]"; // 540,000 written, 90,000 read
    assertThat(Json.estimate(escapedWithin, max).stops()).isFalse();
    assertThat(parses(escapedWithin, max)).isTrue();
    // and its parser holds it as read: 90,000 characters, not the 540,000 written
    assertThat(Json.estimate(escapedWithin, max).longestText()).isBetween(90_000L, 90_002L);
    assertThat(parses(escapedPast, max)).isFalse();
    // a text that never ends: the parse fails at the end, holding the pieces read; no string
    String unended = head + "\"" + "x".repeat(300_000);
    assertThat(Json.estimate(unended, max)).isEqualTo(new Json.Estimate(e.tree(), max, false, true));
    String unendedWithin = head + "\"" + "x".repeat(80_000);
    Json.Estimate u = Json.estimate(unendedWithin, max);
    assertThat(u.stops()).isTrue();
    assertThat(u.longestText()).isEqualTo(80_000);
    assertThat(Json.parseTransient(u)).isEqualTo(160_000);
    // what a text may not hold (a raw line break): it fails there, with the pieces before it
    String broken = head + "\"" + "x".repeat(70_000) + "\n" + "x".repeat(200_000) + "\"]";
    Json.Estimate k = Json.estimate(broken, max);
    assertThat(k.stops()).isTrue();
    assertThat(k.longestText()).isEqualTo(70_000);
    for (String t : new String[] {escapedPast, escapedWithin, unended, unendedWithin, broken}) {
      byte[] tb = t.getBytes(java.nio.charset.StandardCharsets.UTF_8);
      assertThat(Json.estimateUtf8(tb, 0, tb.length, max)).isEqualTo(Json.estimate(t, max));
    }
    assertThat(Json.estimate(past).stops()).isFalse(); // far within the mapper's own
  }

  /**
   * PINS what the count of a text past the limit stands on, so that a Jackson that changes either
   * fails here instead of moving the count: the mapper reads texts of up to 100,000,000 characters,
   * and fails a longer one as its pieces grow past the limit, from a text and from bytes alike,
   * having held about twice the limit in bytes and built no builder or string (measured here with a
   * mapper of the same build and a limit of 2,000,000 characters, on an 8,000,000-character text).
   */
  @Test
  void jacksonsTextLimitAndWhereItFailsArePinned() {
    assertThat(Json.MAX_TEXT).isEqualTo(100_000_000L);
    assertThat(Json.MAPPER.tokenStreamFactory().streamReadConstraints().getMaxStringLength())
        .isEqualTo(Json.MAX_TEXT);
    int limit = 2_000_000;
    String text = "{\"d\":\"" + "x".repeat(4 * limit) + "\"}";
    byte[] bytes = text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var threads = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
    long self = Thread.currentThread().threadId();
    for (Object source : new Object[] {text, bytes}) {
      long before = threads.getThreadAllocatedBytes(self);
      assertThat(parses(source, limit)).as(source.getClass().getSimpleName()).isFalse();
      long held = threads.getThreadAllocatedBytes(self) - before;
      assertThat(held).as("allocated by the failed parse").isBetween(2L * limit, 3L * limit);
    }
    assertThat(parses("{\"d\":\"" + "x".repeat(limit) + "\"}", limit)).as("at the limit").isTrue();
  }

  /**
   * Tests: whether {@code source} (a text or UTF-8 bytes) parses with the mapper's build but texts
   * of at most {@code maxText} characters; false when it fails for a text past it or as not JSON.
   */
  static boolean parses(Object source, long maxText) {
    tools.jackson.databind.json.JsonMapper m =
        tools.jackson.databind.json.JsonMapper.builder(
                tools.jackson.core.json.JsonFactory.builder()
                    .streamReadConstraints(
                        tools.jackson.core.StreamReadConstraints.builder()
                            .maxNestingDepth(Json.MAX_NESTING_DEPTH)
                            .maxStringLength((int) maxText)
                            .build())
                    .build())
            .build();
    try {
      if (source instanceof byte[] b) m.readTree(b);
      else m.readTree((String) source);
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }


  /**
   * The count of a body of many small texts does work by its length, not by its square: each text
   * value is looked at within its own span, never to the end of the body. Counted by the work
   * itself (the characters looked at, at most a few times the body) and by how the time grows from
   * 2 to 8 MB of small records (four times the body: about four times the time, where a look to
   * the end for each text would be sixteen); a generous clock only as a backstop for a hang.
   */
  @Test
  @org.junit.jupiter.api.Timeout(value = 300, unit = java.util.concurrent.TimeUnit.SECONDS, threadMode = org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD)
  void manySmallTextsAreCountedInTimeByTheLengthNotItsSquare() {
    String small = MqttJsonValueRoomTest.records(2 << 20);
    String large = MqttJsonValueRoomTest.records(8 << 20);
    byte[] b = large.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    for (Runnable count : new Runnable[] {() -> Json.estimate(large), () -> Json.estimateUtf8(b, 0, b.length)}) {
      Json.SCANNED.reset();
      count.run();
      assertThat(Json.SCANNED.sum()).as("characters looked at").isLessThanOrEqualTo(4L * large.length());
    }
    assertThat(Json.estimateUtf8(b, 0, b.length)).isEqualTo(Json.estimate(large));
    long t2 = fastest(() -> Json.estimate(small));
    long t8 = fastest(() -> Json.estimate(large));
    assertThat(t8).as("8 MB against 2 MB, in ns: %d against %d", t8, t2).isLessThan(10 * Math.max(t2, 1_000_000));
  }

  /** The fastest of three runs, in nanoseconds (the least disturbed by a loaded host). */
  private static long fastest(Runnable r) {
    long best = Long.MAX_VALUE;
    for (int i = 0; i < 3; i++) {
      long t = System.nanoTime();
      r.run();
      best = Math.min(best, System.nanoTime() - t);
    }
    return best;
  }
}
