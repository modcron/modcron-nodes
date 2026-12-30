// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Limit test on the smallest server's heap and collector (-Xmx128m, Serial, the JVM exiting on
 * running out of memory): a broker sends MQTT In one message far larger than this server can hold
 * for it. The MQTT client must not read the body into memory: the node says so in words (the size,
 * the topic, what this server takes), the message is not acknowledged, and the server keeps
 * running. One node, and two at once on connections of their own.
 */
class MqttLargeMessageSmallHeapTest {

  static String run(int nodes, int mb, int qos) throws Exception {
    return run(nodes, mb, qos, "");
  }

  static String run(int nodes, int mb, int qos, String kept) throws Exception {
    return runAt(128, nodes, mb, qos, kept);
  }

  /** The same on a server of this heap (MB), with the image's collector for it. */
  static String runAt(int heapMb, int nodes, int mb, int qos, String kept) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd = new ArrayList<>(List.of(java, "-Xmx" + heapMb + "m"));
    cmd.addAll(ServerJvm.collectorFor((long) heapMb << 20));
    // the image's options at this heap (they exit on running out of memory); the forked JVM checks
    // them itself (ServerJvm.requireImageCollector)
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "--add-opens",
            "java.base/java.lang=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            MqttLargeMessageSmallHeapMain.class.getName(),
            Integer.toString(nodes),
            Integer.toString(mb),
            Integer.toString(qos),
            kept));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    return p.exitValue() + "\n" + out;
  }

  static long figure(String output, String name) {
    Matcher m = Pattern.compile(name + "=(\\d+)").matcher(output);
    assertThat(m.find()).as(name + " in:\n" + output).isTrue();
    return Long.parseLong(m.group(1));
  }

  static void assertRefusedInWords(String out, int nodes, int mb) {
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isZero();
    assertThat(figure(out, "pubacks")).as("not acknowledged:\n" + out).isZero();
    // the body was not read: the connection ended while the broker was still sending it
    assertThat(figure(out, "cutOffWhileSending")).as(out).isEqualTo(nodes);
    assertThat(figure(out, "mostWrittenBeforeCut")).as(out).isLessThan((long) mb << 20);
    assertThat(figure(out, "reconnects")).as("each connects again:\n" + out).isGreaterThanOrEqualTo(nodes);
    for (int i = 1; i <= nodes; i++) {
      String alarm = "ALARM in" + i + ": ";
      assertThat(out.lines().filter(l -> l.startsWith(alarm)).findFirst())
          .as("the node's alarm in words:\n" + out)
          .hasValueSatisfying(
              l -> assertThat(l).contains(mb + " MB").contains("plant/large").doesNotContain("OutOfMemory"));
      String log = "LOG WARN in" + i + ": ";
      assertThat(out.lines().filter(l -> l.startsWith(log) && l.contains(mb + " MB")).findFirst())
          .as("the node's log in words:\n" + out)
          .isPresent();
    }
  }

  @Test
  void limitTestAThirtyMegabyteMessageAtQos1IsNotReadAndTheNodeSaysSo() throws Exception {
    assertRefusedInWords(run(1, 30, 1), 1, 30);
  }

  @Test
  void limitTestTwoNodesEachSentAThirtyMegabyteMessageAtOnceBothSaySo() throws Exception {
    assertRefusedInWords(run(2, 30, 1), 2, 30);
  }

  /**
   * A QoS 0 message of 15 MB, which a 128 MB server took before (under its working memory): read
   * and taken as before, no needless refusal.
   */
  @Test
  void limitTestAFifteenMegabyteMessageAtQos0IsReadAndTakenAsBefore() throws Exception {
    String out = run(1, 15, 0);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(1);
    assertThat(out).as(out).doesNotContain("was not read");
  }

  /**
   * A QoS 1 message of 10 MB, more than this server's connections can hold until the flow takes
   * it: it was read, acknowledged to the broker and dropped. Now it is not read and not
   * acknowledged: the broker never counts an acknowledgement for a message the flow did not take.
   */
  @Test
  void limitTestATenMegabyteQos1MessageTheServerCannotHoldIsNeverAcknowledgedWithoutBeingTaken()
      throws Exception {
    String out = run(1, 10, 1);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "pubacks")).as("acknowledged, against taken:\n" + out).isLessThanOrEqualTo(figure(out, "taken"));
    assertThat(out).as(out).contains("was not read");
  }

  /**
   * With 'Keep messages while away' the broker sends the message again at every connection: it is
   * not read each time, the server stays up, and the node says so once (log and alarm), not at
   * every one.
   */
  @Test
  void limitTestAKeptSessionSendingTheMessageAgainThreeTimesIsSaidOnce() throws Exception {
    assertSaidOnceWhileSentAgain(run(1, 30, 1, "kept"));
  }

  /**
   * The same, with the broker sending the kept message again before it answers the connect: the
   * client is still connecting when the message is not read, so the attempt to connect fails rather
   * than a connection being lost. Said once all the same, and not as a broker not reached.
   */
  @Test
  void limitTestAKeptSessionSendingTheMessageAgainWhileConnectingIsSaidOnce() throws Exception {
    assertSaidOnceWhileSentAgain(run(1, 30, 1, "kept-early"));
  }

  static void assertSaidOnceWhileSentAgain(String out) {
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "resends")).as(out).isGreaterThanOrEqualTo(3);
    assertThat(figure(out, "pubacks")).as(out).isZero();
    assertThat(out.lines().filter(l -> l.startsWith("LOG WARN in1: ") && l.contains("was not read")).count())
        .as("said once:\n" + out)
        .isEqualTo(1);
    assertThat(out.lines().filter(l -> l.startsWith("LOG WARN in1: No connection")).count()).as(out).isZero();
    // a subscribe cut short by the closing is not the broker refusing it: the node never fails
    assertThat(out.lines().filter(l -> l.startsWith("LOG ERROR in1: ")).count()).as(out).isZero();
    assertThat(out.lines().filter(l -> l.startsWith("ALARM in1: ") && l.contains("30 MB on plant/large was not read")).count())
        .as("the alarm stands:\n" + out)
        .isEqualTo(1);
  }

  /**
   * A message not read, then one that gets through, then the large one again: the second refusal is
   * a new episode and is said again (once said, a refusal is not said again only until a message
   * gets through).
   */
  @Test
  void limitTestAMessageNotReadIsSaidAgainOnceAMessageGotThroughInBetween() throws Exception {
    String out = run(1, 30, 1, "again");
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as("the small one in between:\n" + out).isEqualTo(1);
    assertThat(figure(out, "pubacks")).as(out).isEqualTo(1);
    assertThat(out.lines().filter(l -> l.startsWith("LOG WARN in1: ") && l.contains("30 MB on plant/large was not read")).count())
        .as("said for each episode:\n" + out)
        .isEqualTo(2);
  }

  /**
   * QoS 0: a 30 MB message, held by no node once the flow has it, was read with five copies and a
   * buffer twice its size, uncounted: it ended the 128 MB JVM. Now working memory is reserved for
   * it before its body is read and it is held once: it is taken, or not read in words, and the JVM
   * keeps running.
   */
  @Test
  void limitTestAThirtyMegabyteMessageAtQos0IsTakenOrNotReadInWordsNeverAnExit() throws Exception {
    String out = run(1, 30, 0);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    boolean taken = figure(out, "taken") == 1;
    boolean said = out.lines().anyMatch(l -> l.startsWith("LOG WARN in1: ") && l.contains("30 MB on plant/large was not read"));
    assertThat(taken || said).as("taken, or not read in words:\n" + out).isTrue();
  }

  /** Two QoS 0 messages of 20 MB at once: judged together, never an exit. */
  @Test
  void limitTestTwoTwentyMegabyteQos0MessagesAtOnceAreJudgedTogether() throws Exception {
    String out = run(2, 20, 0);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    long said = out.lines().filter(l -> l.startsWith("LOG WARN in") && l.contains("20 MB on plant/large was not read")).count();
    assertThat(figure(out, "taken") + said).as("each taken or not read in words:\n" + out).isEqualTo(2);
  }

  /**
   * What 0.17.0 delivered stays delivered: two 8 MB QoS 0 messages at once on a 128 MB server,
   * each on its own connection, are both taken. The second waits for the working memory the
   * first holds and is read once the first has been handed over.
   */
  @Test
  void limitTestTwoEightMegabyteQos0MessagesAtOnceAreBothTaken() throws Exception {
    String out = run(2, 8, 0);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as("both taken:\n" + out).isEqualTo(2);
  }

  /**
   * Each copy of a received message that was cut stays cut. What the MQTT client's threads
   * allocate for one 8 MB QoS 0 message, in lengths of the message: the receiving thread reads it
   * once (it made the packet, a copy of its body, the payload and a clone of it: about 4); the
   * thread that hands it over makes the text once (a 2-length char buffer came first), attaches a
   * binary body without a copy, and for a JSON body adds the parser's text. The engine's own copy
   * for its message log is on that thread too (about 1 for an attachment). A copy coming back
   * makes its row red.
   */
  @org.junit.jupiter.params.ParameterizedTest(name = "{0} body as {1}")
  @org.junit.jupiter.params.provider.CsvSource({
    "text, text, 1.3",
    "auto, text, 1.3",
    "binary, binary, 1.3",
    "auto, binary, 1.3",
    "json, json, 5.5",
  })
  void limitTestEachCopyOfAReceivedMessageThatWasCutStaysCut(String payloadAs, String kind, double handOverMost)
      throws Exception {
    String out = run(1, 8, 0, "alloc:" + payloadAs + ":" + kind);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(1);
    Matcher m = Pattern.compile("ALLOC rec=([0-9.]+) call=([0-9.]+)").matcher(out);
    assertThat(m.find()).as(out).isTrue();
    assertThat(Double.parseDouble(m.group(1))).as("the receiving thread reads it once:\n" + out).isLessThan(1.3);
    assertThat(Double.parseDouble(m.group(2))).as("the handing-over thread:\n" + out).isLessThan(handOverMost);
  }

  /**
   * Over ws:// a broker sends a whole MQTT message in one WebSocket frame. A QoS 1 message of 90
   * MB, past what this server can hold: the frame is not read whole before the MQTT reader sees
   * the message's header, so it is not read, in words, and the server keeps running (Paho read the
   * whole frame into one array first, and that alone ended the 128 MB JVM).
   */
  @Test
  void limitTestANinetyMegabyteMessageOverWebSocketIsNotReadAndTheNodeSaysSo() throws Exception {
    String out = run(1, 90, 1, "ws");
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isZero();
    assertThat(figure(out, "pubacks")).as(out).isZero();
    assertThat(out.lines().filter(l -> l.startsWith("ALARM in1: ") && l.contains("90 MB on plant/large was not read")).count())
        .as("the node's alarm in words:\n" + out)
        .isEqualTo(1);
  }

  /** A small message over ws:// still arrives whole. */
  @Test
  void limitTestASmallMessageOverWebSocketIsTaken() throws Exception {
    String out = run(1, 2, 1, "ws");
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(1);
    assertThat(figure(out, "pubacks")).as(out).isEqualTo(1);
  }

  /** Messages well within the bound, two at once: read, taken and acknowledged, no needless refusal. */
  @Test
  void limitTestTwoNodesEachSentATwoMegabyteMessageAtOnceTakeThemBoth() throws Exception {
    String out = run(2, 2, 1);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(2);
    assertThat(figure(out, "pubacks")).as(out).isEqualTo(2);
    assertThat(out).as(out).doesNotContain("ALARM");
  }

  /**
   * On the proven floor (512 MB): one JSON body of a single 80 MB text, read as 'auto'. The parser
   * holds the text in pieces and joins them while it reads it, several times its size beside the
   * value: counted before the parse, so the message is taken or refused in words, and the server
   * keeps running (the version before ended with an out-of-memory error).
   */
  @Test
  void limitTestOneLongJsonTextAt512MegabytesIsTakenOrRefusedInWords() throws Exception {
    String out = runAt(512, 1, 80, 0, "alloc:auto:json");
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    long said = out.lines().filter(l -> l.startsWith("LOG WARN in1") && l.contains("was dropped: its JSON")).count();
    assertThat(figure(out, "taken") + said).as("taken or dropped in words:\n" + out).isEqualTo(1);
  }

  /**
   * On the proven floor (512 MB): a body passed on as text with one character beyond Latin-1, so
   * that Java holds all of it at two bytes a character. 100 MB can never be held so: refused in
   * words, where making the text ended the server. 60 MB is taken.
   */
  @org.junit.jupiter.params.ParameterizedTest(name = "{0} as {1}, {2} MB")
  @org.junit.jupiter.params.provider.CsvSource({
    "wide-first, text, 100, 0",
    "wide-last, text, 100, 0",
    "wide-last, auto, 100, 0",
    "wide-first, text, 60, 1",
    "wide-last, text, 60, 1",
    "wide, text, 135, 1",
  })
  void limitTestATextBeyondLatin1At512MegabytesIsTakenOrRefusedInWords(
      String kind, String as, int mb, int taken) throws Exception {
    // whole characters only: three bytes each
    String out = runAt(512, 1, mb, 0, "alloc:" + as + ":" + kind);
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(taken);
    if (taken == 0) {
      assertThat(out).as(out).contains("was dropped: its text (");
    }
  }

  /**
   * On the proven floor (512 MB), the other shapes that found faults at the doors: many tiny
   * records (about 30 MB: the value is many times the text), and a body the JSON scan does not
   * take as sent but may parse once stripped or read from bytes. Each is taken or refused in
   * words and the server keeps running, two nodes at once.
   */
  @Test
  void limitTestManyTinyRecordsAt512MegabytesTwoAtOnceAreTakenOrRefusedInWords() throws Exception {
    assertTakenOrDroppedInWords(runAt(512, 2, 30, 0, "alloc:auto:records"), 2);
  }

  /** An ideographic space before one long text: 'auto' strips it, then counts and parses the rest. */
  @Test
  void limitTestALongTextAfterAStrippedCharacterAt512MegabytesIsTakenOrRefusedInWords() throws Exception {
    assertTakenOrDroppedInWords(runAt(512, 1, 80, 0, "alloc:auto:u3000-json"), 1);
  }

  /**
   * A byte-order mark before many tiny records read as 'json': the parser would skip it in the
   * bytes but refuses it in a text, so it is not JSON and is passed on as text, as before; never
   * counted as a value or parsed from the bytes.
   */
  @Test
  void limitTestRecordsAfterAByteOrderMarkAt512MegabytesArePassedAsText() throws Exception {
    String out = runAt(512, 1, 30, 0, "alloc:json:bom-records");
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    assertThat(figure(out, "taken")).as(out).isEqualTo(1);
    assertThat(out).as(out).contains("is not JSON; passed as text").doesNotContain("was dropped: its JSON");
  }

  static void assertTakenOrDroppedInWords(String out, int nodes) {
    assertThat(out).as("exit code, then what it printed").startsWith("0\n").contains("SURVIVED");
    long said = out.lines().filter(l -> l.startsWith("LOG WARN in") && l.contains("was dropped: its JSON")).count();
    assertThat(figure(out, "taken") + said).as("taken or dropped in words:\n" + out).isEqualTo(nodes);
  }
}
