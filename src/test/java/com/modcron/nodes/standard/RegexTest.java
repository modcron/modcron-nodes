// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import com.modcron.node.Problem;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The Regex node: each operation, named groups, Unicode, empty matches, the draft check and the limits. */
class RegexTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  static Map<String, Object> config(Object... kv) {
    Map<String, Object> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
    return m;
  }

  static NodeHarness node(Map<String, Object> config) {
    return NodeHarness.of(Regex.class).config(config).start();
  }

  static JsonNode text(String s) {
    return JSON.valueToTree(s);
  }

  /** The payload the node writes for this text, when it leaves by 'out'. */
  static JsonNode result(String text, Object... kv) {
    try (var h = node(config(kv))) {
      h.send(text(text), Set.of(), null);
      return h.next("out").payload();
    }
  }

  static String refusal(JsonNode payload, Object... kv) {
    try (var h = node(config(kv))) {
      h.send(payload, Set.of(), null);
      return h.nextError().error().what();
    }
  }

  static String refusal(String text, Object... kv) {
    return refusal(text(text), kv);
  }

  /** The output a text leaves by, for the test operation. */
  static String testOutput(String text, Object... kv) {
    try (var h = node(config(kv))) {
      h.send(text(text), Set.of(), null);
      // both outputs in turn, up to 10 s in all: waiting 5 s on "matched" first made every
      // not-matched case take 5 s
      long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (System.nanoTime() < end) {
        for (String o : List.of("matched", "not-matched")) {
          if (h.poll(o, Duration.ofMillis(20)) != null) return o;
        }
      }
      return "nothing";
    }
  }

  static List<Problem> check(Object... kv) {
    var c = JSON.convertValue(config(kv), Regex.Config.class);
    return new Regex().validate(c, null);
  }

  static List<String> errors(Object... kv) {
    return check(kv).stream().filter(p -> p.severity() == com.modcron.node.Severity.ERROR).map(Problem::message).toList();
  }

  // ---------------------------------------------------------------- test

  @Test
  void testSendsTheMessageUnchangedToMatchedOrNotMatched() {
    assertThat(testOutput("order 4711 shipped", "pattern", "\\d+")).isEqualTo("matched");
    assertThat(testOutput("order shipped", "pattern", "\\d+")).isEqualTo("not-matched");
    try (var h = node(config("pattern", "\\d+"))) {
      h.send(text("a1"), Set.of("keep"), null);
      var m = h.next("matched");
      assertThat(m.payload().asString()).isEqualTo("a1");
      assertThat(m.tags()).contains("keep");
    }
  }

  @Test
  void testWholeTextNeedsAllOfTheTextToMatch() {
    assertThat(testOutput("abc1", "pattern", "[a-z]+", "whole", true)).isEqualTo("not-matched");
    assertThat(testOutput("abc", "pattern", "[a-z]+", "whole", true)).isEqualTo("matched");
  }

  @Test
  void theFlagsAreCaseInsensitiveMultilineAndDotMatchesNewline() {
    assertThat(testOutput("HELLO", "pattern", "hello")).isEqualTo("not-matched");
    assertThat(testOutput("HELLO", "pattern", "hello", "ignoreCase", true)).isEqualTo("matched");
    assertThat(testOutput("a\nb", "pattern", "^b$")).isEqualTo("not-matched");
    assertThat(testOutput("a\nb", "pattern", "^b$", "multiline", true)).isEqualTo("matched");
    assertThat(testOutput("a\nb", "pattern", "a.b")).isEqualTo("not-matched");
    assertThat(testOutput("a\nb", "pattern", "a.b", "dotAll", true)).isEqualTo("matched");
  }

  @Test
  void aValueThatIsNotTextOrIsMissingGoesToTheErrorOutputInWords() {
    assertThat(refusal(JSON.valueToTree(42), "pattern", "\\d"))
        .isEqualTo("The value at payload is not text (it is a number), so a regular expression is not matched against it.");
    assertThat(refusal(JSON.nullNode(), "pattern", "\\d")).isEqualTo("There is no text at payload.");
    try (var h = node(config("pattern", "x", "property", "payload.line"))) {
      h.send("{\"other\":1}");
      assertThat(h.nextError().error().what()).isEqualTo("There is no text at payload.line.");
    }
  }

  @Test
  void theOutputsFollowTheOperation() {
    var r = new Regex();
    assertThat(r.outputs(JSON.convertValue(config("pattern", "a"), Regex.Config.class))).containsExactly("matched", "not-matched");
    assertThat(r.outputs(JSON.convertValue(config("pattern", "a", "operation", "split"), Regex.Config.class)))
        .containsExactly("out");
  }

  // ---------------------------------------------------------------- extract

  @Test
  void extractTakesTheFirstMatchOrAllMatches() {
    assertThat(result("a1 b22 c333", "operation", "extract", "pattern", "\\d+").asString()).isEqualTo("1");
    assertThat(result("a1 b22 c333", "operation", "extract", "pattern", "\\d+", "matches", "all").toString())
        .isEqualTo("[\"1\",\"22\",\"333\"]");
  }

  @Test
  void extractNoMatchGivesNullOrAnEmptyListOrAnErrorIfAsked() {
    assertThat(result("abc", "operation", "extract", "pattern", "\\d+").isNull()).isTrue();
    assertThat(result("abc", "operation", "extract", "pattern", "\\d+", "matches", "all").toString()).isEqualTo("[]");
    assertThat(refusal("abc", "operation", "extract", "pattern", "\\d+", "requireMatch", true))
        .isEqualTo("The pattern matched nothing in the text at payload.");
  }

  @Test
  void extractTakesGroupsWithGroupZeroTheWholeMatchAndAGroupThatTookNoPartNull() {
    JsonNode v =
        result("2026-12-08", "operation", "extract", "pattern", "(\\d{4})-(\\d\\d)-(\\d\\d)(T(\\d\\d))?", "take", "groups");
    assertThat(v.toString()).isEqualTo("[\"2026-12-08\",\"2026\",\"12\",\"08\",null,null]");
    JsonNode all =
        result("1-2 3-4", "operation", "extract", "pattern", "(\\d)-(\\d)", "take", "groups", "matches", "all");
    assertThat(all.toString()).isEqualTo("[[\"1-2\",\"1\",\"2\"],[\"3-4\",\"3\",\"4\"]]");
  }

  @Test
  void extractTakesNamedGroupsInTheOrderOfThePattern() {
    JsonNode v =
        result(
            "on 2026-12-08",
            "operation", "extract",
            "pattern", "(?<year>\\d{4})-(?<month>\\d\\d)-(?<day>\\d\\d)(?<zone>Z)?",
            "take", "named groups");
    assertThat(v.toString()).isEqualTo("{\"year\":\"2026\",\"month\":\"12\",\"day\":\"08\",\"zone\":null}");
    JsonNode all =
        result("a=1 b=2", "operation", "extract", "pattern", "(?<k>\\w)=(?<v>\\d)", "take", "named groups", "matches", "all");
    assertThat(all.toString()).isEqualTo("[{\"k\":\"a\",\"v\":\"1\"},{\"k\":\"b\",\"v\":\"2\"}]");
  }

  @Test
  void extractWritesAtTheResultPathAndKeepsTheRestOfThePayload() {
    try (var h =
        node(config("operation", "extract", "pattern", "\\d+", "property", "payload.line", "resultPath", "payload.number"))) {
      h.send("{\"line\":\"abc 12\",\"id\":7}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"line\":\"abc 12\",\"id\":7,\"number\":\"12\"}");
    }
  }

  @Test
  void extractRefusesMoreMatchesThanMostResultsAndWritesNothing() {
    assertThat(refusal("1 2 3 4", "operation", "extract", "pattern", "\\d", "matches", "all", "most", 3))
        .isEqualTo(
            "The pattern matches more than 3 times in the text at payload (Most results): nothing was written. Narrow the pattern, or raise Most results.");
    assertThat(result("1 2 3", "operation", "extract", "pattern", "\\d", "matches", "all", "most", 3).size()).isEqualTo(3);
  }

  @Test
  void anEmptyMatchIsAMatchWhenExtracting() {
    assertThat(result("abc", "operation", "extract", "pattern", "x*", "matches", "all").toString())
        .isEqualTo("[\"\",\"\",\"\",\"\"]");
  }

  // ---------------------------------------------------------------- replace

  @Test
  void replaceTakesTheFirstMatchOrEveryMatch() {
    assertThat(result("a1 b2 c3", "operation", "replace", "pattern", "\\d", "replacement", "#").asString()).isEqualTo("a# b2 c3");
    assertThat(result("a1 b2 c3", "operation", "replace", "pattern", "\\d", "replacement", "#", "matches", "all").asString())
        .isEqualTo("a# b# c#");
  }

  @Test
  void replaceReferToGroupsByNumberAndNameAndCanEscapeADollar() {
    assertThat(
            result("2026-12-08", "operation", "replace", "pattern", "(\\d+)-(\\d+)-(\\d+)", "replacement", "$3.$2.$1")
                .asString())
        .isEqualTo("08.12.2026");
    assertThat(
            result("Ada Lovelace", "operation", "replace", "pattern", "(?<first>\\w+) (?<last>\\w+)", "replacement", "${last}, ${first}")
                .asString())
        .isEqualTo("Lovelace, Ada");
    assertThat(result("5", "operation", "replace", "pattern", "(\\d)", "replacement", "\\$$1 and $0").asString())
        .isEqualTo("$5 and 5");
    assertThat(result("ab", "operation", "replace", "pattern", "(x)?b", "replacement", "[$1]").asString()).isEqualTo("a[]");
    // $10 is group 1 followed by 0 when the pattern has no group 10
    assertThat(result("a", "operation", "replace", "pattern", "(a)", "replacement", "$10").asString()).isEqualTo("a0");
  }

  @Test
  void replaceWithNothingRemovesTheMatches() {
    assertThat(result("a-b-c", "operation", "replace", "pattern", "-", "matches", "all").asString()).isEqualTo("abc");
  }

  @Test
  void anEmptyMatchIsReplacedAtEveryPositionAsInJava() {
    assertThat(result("abc", "operation", "replace", "pattern", "x*", "replacement", "-", "matches", "all").asString())
        .isEqualTo("-a-b-c-");
    assertThat(result("abc", "operation", "replace", "pattern", "x*", "replacement", "-").asString()).isEqualTo("-abc");
    assertThat(result("", "operation", "replace", "pattern", "x*", "replacement", "-", "matches", "all").asString()).isEqualTo("-");
    assertThat(result("a b", "operation", "replace", "pattern", "\\s*", "replacement", "_", "matches", "all").asString())
        .isEqualTo("_a__b_");
  }

  @Test
  void replaceIsTheSameAsJavasReplaceAllOnManyTexts() {
    String[][] cases = {
      {"(a|b)+", "<$1>", "xxabbaxx a b"},
      {"\\b", "|", "two words here"},
      {"(?<=a)b", "B", "abab"},
      {"(?:)", "-", "xyz"},
      {"\\s+", " ", "a  b \t c"},
    };
    for (String[] c : cases) {
      assertThat(result(c[2], "operation", "replace", "pattern", c[0], "replacement", c[1], "matches", "all").asString())
          .as(c[0])
          .isEqualTo(java.util.regex.Pattern.compile(c[0]).matcher(c[2]).replaceAll(c[1]));
    }
  }

  @Test
  void replaceWouldNotBuildMoreThanTheSizeLimit() {
    String big = "a".repeat(1000);
    String what =
        refusal(big, "operation", "replace", "pattern", "a", "replacement", "bbbbbbbbbb", "matches", "all", "maxKib", 1);
    assertThat(what).startsWith("The replaced text would be longer than 1,024 characters");
    // one match, a reference to a large group, many times: refused before it is built
    String ref = "$0".repeat(2000);
    assertThat(refusal("x".repeat(1000), "operation", "replace", "pattern", ".*", "replacement", ref, "maxKib", 1))
        .startsWith("The replaced text would be longer than 1,024 characters");
  }

  // ---------------------------------------------------------------- split

  @Test
  void splitCutsTheTextIntoAListAtEachMatch() {
    assertThat(result("a, b;c", "operation", "split", "pattern", "[,;]\\s*").toString()).isEqualTo("[\"a\",\"b\",\"c\"]");
    assertThat(result("nothing to cut", "operation", "split", "pattern", ",").toString()).isEqualTo("[\"nothing to cut\"]");
  }

  @Test
  void splitKeepsEmptyPiecesFromRealMatchesUnlessAskedToDropThem() {
    assertThat(result(",a,,b,", "operation", "split", "pattern", ",").toString()).isEqualTo("[\"\",\"a\",\"\",\"b\",\"\"]");
    assertThat(result(",a,,b,", "operation", "split", "pattern", ",", "dropEmpty", true).toString())
        .isEqualTo("[\"a\",\"b\"]");
    assertThat(result("", "operation", "split", "pattern", ",").toString()).isEqualTo("[\"\"]");
  }

  @Test
  void anEmptyMatchSplitsBetweenCharactersAndNeverAtTheVeryStartOrEnd() {
    assertThat(result("abc", "operation", "split", "pattern", "(?:)").toString()).isEqualTo("[\"a\",\"b\",\"c\"]");
    assertThat(result("abc", "operation", "split", "pattern", "x*").toString()).isEqualTo("[\"a\",\"b\",\"c\"]");
    assertThat(result("a1b", "operation", "split", "pattern", "(?=\\d)").toString()).isEqualTo("[\"a\",\"1b\"]");
  }

  @Test
  void splitDoesNotPutGroupsInTheList() {
    assertThat(result("a1b2c", "operation", "split", "pattern", "(\\d)").toString()).isEqualTo("[\"a\",\"b\",\"c\"]");
  }

  @Test
  void splitRefusesMoreThanMostResultsPieces() {
    assertThat(refusal("a,b,c,d", "operation", "split", "pattern", ",", "most", 3))
        .isEqualTo(
            "The text would be cut into more than 3 pieces (Most results): nothing was written. Narrow the pattern, or raise Most results.");
    assertThat(result("a,b,c", "operation", "split", "pattern", ",", "most", 3).size()).isEqualTo(3);
  }

  // ---------------------------------------------------------------- Unicode

  @Test
  void aSupplementaryCharacterIsOneCharacterToTheDot() {
    String face = "\uD83D\uDE00"; // an emoji outside the basic plane: two UTF-16 units
    assertThat(result("a" + face + "b", "operation", "extract", "pattern", "a(.)b", "take", "groups").get(1).asString())
        .isEqualTo(face);
    assertThat(result(face + face, "operation", "split", "pattern", "(?:)").toString()).isEqualTo("[\"" + face + "\",\"" + face + "\"]");
    assertThat(result("x" + face + "y", "operation", "replace", "pattern", ".", "replacement", "_", "matches", "all").asString())
        .isEqualTo("___");
    // an empty match never falls between the two halves of a character
    assertThat(result("x" + face, "operation", "replace", "pattern", "(?:)", "replacement", "-", "matches", "all").asString())
        .isEqualTo("-x-" + face + "-");
    assertThat(result(face, "operation", "extract", "pattern", "(?:)", "matches", "all").size()).isEqualTo(2);
  }

  @Test
  void caseInsensitiveKnowsEveryScriptAndUnicodeClassesAreAskedFor() {
    assertThat(testOutput("\u00C9COLE", "pattern", "\u00E9cole", "ignoreCase", true)).isEqualTo("matched");
    assertThat(testOutput("\u00C9COLE", "pattern", "\u00E9cole")).isEqualTo("not-matched");
    assertThat(testOutput("\u0436", "pattern", "^\\w$")).isEqualTo("not-matched"); // ж: ASCII classes by default
    assertThat(testOutput("\u0436", "pattern", "^\\w$", "unicodeClasses", true)).isEqualTo("matched");
    assertThat(result("na\u00EFve caf\u00E9", "operation", "extract", "pattern", "\\w+", "matches", "all", "unicodeClasses", true).toString())
        .isEqualTo("[\"na\u00EFve\",\"caf\u00E9\"]");
    assertThat(testOutput("\u00DF", "pattern", "\\p{L}")).isEqualTo("matched");
  }

  // ---------------------------------------------------------------- the draft check

  @Test
  void aPatternThatIsNotValidIsADraftErrorInWords() {
    assertThat(errors("pattern", "(abc")).singleElement().asString()
        .startsWith("The pattern is not a valid Java regular expression: Unclosed group at position ");
    assertThat(errors("pattern", "a{2,1}")).singleElement().asString().contains("Illegal repetition range");
    assertThat(errors("pattern", "[a-")).hasSize(1);
    assertThat(errors("pattern", "(?<n>a)(?<n>b)")).singleElement().asString().contains("already defined");
    assertThat(errors("pattern", "\\k<missing>")).hasSize(1);
    assertThat(errors()).containsExactly("The node needs a pattern.");
    assertThat(errors("pattern", "x".repeat(4097))).singleElement().asString()
        .isEqualTo("The pattern is 4,097 characters, over the limit of 4,096.");
    assertThat(errors("pattern", "a+")).isEmpty();
  }

  @Test
  void aPatternNestedMuchTooDeeplyIsRefusedAtTheDraftNotACrash() {
    assertThat(errors("pattern", "(".repeat(4000) + "a" + ")".repeat(4000))).hasSizeLessThanOrEqualTo(1);
  }

  @Test
  void aTemplateInAPatternIsNotReadSoItIsOnlyWhatJavaMakesOfIt() {
    // {{ is a repetition in Java, and not a valid one here
    assertThat(errors("pattern", "{{payload.x}}")).hasSize(1);
  }

  @Test
  void theReplacementIsCheckedAgainstThePatternsGroups() {
    assertThat(errors("operation", "replace", "pattern", "(a)", "replacement", "$2")).singleElement().asString()
        .isEqualTo("The replacement refers to group $2, but the pattern has 1 group ($0 is the whole match).");
    assertThat(errors("operation", "replace", "pattern", "a", "replacement", "$1")).singleElement().asString()
        .contains("the pattern has no groups");
    assertThat(errors("operation", "replace", "pattern", "(?<x>a)", "replacement", "${y}")).singleElement().asString()
        .isEqualTo("The replacement names the group 'y', which the pattern does not have (its named groups are x).");
    assertThat(errors("operation", "replace", "pattern", "a", "replacement", "cost: $")).singleElement().asString()
        .contains("ends with $");
    assertThat(errors("operation", "replace", "pattern", "a", "replacement", "$x")).hasSize(1);
    assertThat(errors("operation", "replace", "pattern", "a", "replacement", "back\\")).hasSize(1);
    assertThat(errors("operation", "replace", "pattern", "a", "replacement", "${open")).hasSize(1);
    assertThat(errors("operation", "replace", "pattern", "(a)", "replacement", "\\$$1 $0")).isEmpty();
    // other operations do not read a replacement
    assertThat(errors("operation", "test", "pattern", "a", "replacement", "$9")).isEmpty();
  }

  @Test
  void namedGroupsAreNeededToTakeThem() {
    assertThat(errors("operation", "extract", "pattern", "(a)", "take", "named groups")).singleElement().asString()
        .contains("has no named group");
    assertThat(errors("operation", "extract", "pattern", "(?<a>a)", "take", "named groups")).isEmpty();
  }

  @Test
  void theLimitsAreCheckedInTheDraftAndAtRunTime() {
    assertThat(errors("pattern", "a", "timeLimitMillis", 0)).containsExactly("Choose 1 to 60,000 milliseconds.");
    assertThat(errors("pattern", "a", "timeLimitMillis", 60_001)).hasSize(1);
    assertThat(errors("pattern", "a", "timeLimitMillis", 60_000)).isEmpty();
    assertThat(errors("pattern", "a", "maxKib", 0)).containsExactly("Choose 1 to 16,384 KB.");
    assertThat(errors("pattern", "a", "maxKib", 16_385)).hasSize(1);
    assertThat(errors("pattern", "a", "maxKib", 16_384)).isEmpty();
    assertThat(errors("operation", "split", "pattern", "a", "most", 1_000_001)).hasSize(1);
    assertThat(errors("operation", "split", "pattern", "a", "most", 1_000_000)).isEmpty();
  }

  @Test
  void aResultPathThatCannotBeWrittenIsADraftError() {
    assertThat(errors("operation", "extract", "pattern", "a", "resultPath", "error.what")).hasSize(1);
    assertThat(errors("operation", "extract", "pattern", "a", "property", "error.what")).hasSize(1);
    assertThat(errors("operation", "extract", "pattern", "a", "property", "error.what", "resultPath", "payload.x")).isEmpty();
    assertThat(errors("operation", "test", "pattern", "a", "property", "error.what")).isEmpty();
  }

  // ---------------------------------------------------------------- the size limit

  @Test
  void textOverTheSizeLimitIsRefusedAndTextAtItIsMatched() {
    String at = "a".repeat(1024);
    assertThat(testOutput(at, "pattern", "a", "maxKib", 1)).isEqualTo("matched");
    assertThat(refusal(at + "a", "pattern", "a", "maxKib", 1))
        .isEqualTo("The text in the text at payload is 1,025 bytes, over the size limit of 1 KB (1,024 bytes).");
    // counted in UTF-8: 513 two-byte characters are 1,026 bytes
    assertThat(refusal("\u00E9".repeat(513), "pattern", "a", "maxKib", 1)).contains("is 1,026 bytes");
  }

  @Test
  void theDefaultsAreTheFieldsDefaults() {
    var fields = new java.util.HashMap<String, String>();
    for (var rc : Regex.Config.class.getRecordComponents())
      fields.put(rc.getName(), rc.getAnnotation(com.modcron.node.Field.class).defaultValue());
    assertThat(fields.get("maxKib")).isEqualTo(String.valueOf(Regex.DEFAULT_MAX_KIB));
    assertThat(fields.get("timeLimitMillis")).isEqualTo(String.valueOf(Regex.DEFAULT_TIME_MILLIS));
    assertThat(fields.get("most")).isEqualTo(String.valueOf(Regex.DEFAULT_MOST));
  }

  // ---------------------------------------------------------------- the time limit

  /**
   * Nested repeats on text that almost matches. The classic (a+)+$ no longer backtracks without end
   * on current Java, which remembers where a repeat has failed; this one still does, as do a
   * repeat with a back reference, (a+)+\\1$, and many repeats in a row, a*a*a*a*a*a*b.
   */
  static final String CATASTROPHIC = "((a+)+)+$";

  static String almost(int n) {
    return "a".repeat(n) + "!";
  }

  @Test
  void aPatternThatBacktracksWithoutEndStopsAtTheTimeLimitInWordsAndTheNextMessageRuns() {
    try (var h = node(config("pattern", CATASTROPHIC, "timeLimitMillis", 300))) {
      long began = System.nanoTime();
      h.send(text(almost(60)), Set.of(), null);
      var err = h.nextError();
      long took = Duration.ofNanos(System.nanoTime() - began).toMillis();
      assertThat(err.error().what())
          .startsWith("The pattern ran longer than the time limit of 300 ms on this text of 61 characters, and was stopped: nothing was changed.")
          .contains("raise Match time limit.");
      assertThat(took).isLessThan(5_000);
      assertThat(err.payload().asString()).isEqualTo(almost(60)); // the message is unchanged
      // the worker is free: the next message is matched at once
      h.send(text("aaa"), Set.of(), null);
      assertThat(h.next("matched").payload().asString()).isEqualTo("aaa");
    }
  }

  @Test
  void everyOperationIsBoundedByTheTimeLimit() {
    for (String op : List.of("test", "extract", "replace", "split")) {
      assertThat(refusal(almost(60), "operation", op, "pattern", CATASTROPHIC, "timeLimitMillis", 200, "replacement", "x"))
          .as(op)
          .startsWith("The pattern ran longer than the time limit of 200 ms");
    }
  }

  @Test
  void aPatternThatIsCheapIsNotStoppedByTheTimeLimit() {
    assertThat(testOutput("a".repeat(100_000), "pattern", "^a+$", "timeLimitMillis", 5000)).isEqualTo("matched");
    // the same pattern, once possessive, fails at once instead of backtracking
    assertThat(testOutput(almost(60), "pattern", "(?>(?>a+)+)$", "timeLimitMillis", 5000)).isEqualTo("not-matched");
    // the classic is fast on this Java
    assertThat(testOutput(almost(60), "pattern", "(a+)+$", "timeLimitMillis", 5000)).isEqualTo("not-matched");
  }

  @Test
  void aRecursionTooDeepForJavaIsAnErrorInWordsNotACrash() {
    String what =
        refusal("ab".repeat(400_000), "pattern", "(?:a|b)*$", "maxKib", 4096, "timeLimitMillis", 30_000);
    assertThat(what).startsWith("The pattern needs more nesting than Java allows for this text of 800,000 characters");
  }

  // ---------------------------------------------------------------- simulate

  @Test
  void simulateRunsNormally() {
    var r = NodeTester.run(Regex.class, "{\"operation\":\"extract\",\"pattern\":\"\\\\d+\",\"matches\":\"all\"}", "\"a1 b22\"");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().toString()).isEqualTo("[\"1\",\"22\"]");
    r = NodeTester.run(Regex.class, "{\"pattern\":\"\\\\d\"}", "\"abc\"");
    assertThat(r.outputs().getFirst().output()).isEqualTo("not-matched");
  }
}
