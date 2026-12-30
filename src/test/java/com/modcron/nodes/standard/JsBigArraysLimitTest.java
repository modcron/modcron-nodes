// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The node's limit for big arrays and buffers ({@code bigArraysMb}, default 8 MB): what one
 * message's script holds at once in big blocks (from half a G1 region or 1 MB, {@link LargeBlocks#ASKED_FROM}), until it returns. Past it the script
 * fails in words that name the setting, however much room the server has; under it, the server's
 * room decides as before. Each message's script starts from nothing held.
 */
class JsBigArraysLimitTest {
  /** Room far past anything the scripts below ask for: only the node's limit can refuse. */
  static final long ROOMY = 1L << 30;

  /** What the script gives on a node with this limit (null: the default): its words, or its payload. */
  static String run(String code, Integer limitMb) {
    return run(code, limitMb, ROOMY, 0);
  }

  /** The same on a server with this much room and this working memory (0: not counted). */
  static String run(String code, Integer limitMb, long room, long share) {
    long[] inUse = {0};
    var host =
        new TestHost<>(new JsFunction.Config(code, null, null, JsTestLimits.GENEROUS_MILLIS, limitMb)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            var only = JsFunctionMemoryTest.only(room, inUse);
            return new com.modcron.node.NodeMemory() {
              @Override
              public com.modcron.node.MemoryLease reserve(long n) throws com.modcron.node.Overloaded {
                return only.reserve(n);
              }

              @Override
              public com.modcron.node.MemoryLease reserve(long n, java.time.Duration wait)
                  throws com.modcron.node.Overloaded {
                return only.reserve(n, wait);
              }

              @Override
              public long share() {
                return share;
              }
            };
          }
        };
    try {
      var out = new JsFunction().onMessage((Message) TestMessage.of("{}"), host);
      return "result " + out.emissions().getFirst().message().payload();
    } catch (NodeError e) {
      return "words " + e.getMessage();
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  @Test
  void aBlockOf9MbIsRefusedAtANewNodesLimitInWordsThatNameTheSetting() {
    assertThat(run("const a = new Uint8Array(9 * 1048576); a[0] = 1; return message;", JsFunction.BIG_ARRAYS_NEW_NODE_MB))
        .isEqualTo(
            "words The script failed: RangeError: The script cannot make a typed array or ArrayBuffer"
                + " of 9.0 MB at once. This node's limit for big arrays and buffers is 8.0 MB:"
                + " raise 'Big arrays and buffers (MB)' in the node if the script needs more.");
  }

  @Test
  void aBlockOf7MbIsMadeAtANewNodesLimit() {
    assertThat(run("const a = new Uint8Array(7 * 1048576); a[0] = 1; message.payload = {n: a.length}; return message;", JsFunction.BIG_ARRAYS_NEW_NODE_MB))
        .isEqualTo("result {\"n\":7340032}");
  }

  @Test
  void whatTheScriptAlreadyHoldsCountsAndTheWordsSayHowMuch() {
    assertThat(
            run(
                "const a = new Uint8Array(5 * 1048576); const b = new Uint8Array(5 * 1048576);"
                    + " return message;",
                JsFunction.BIG_ARRAYS_NEW_NODE_MB))
        .startsWith(
            "words The script failed: RangeError: The script cannot make a typed array or ArrayBuffer"
                + " of 5.0 MB at once. This node's limit for big arrays and buffers is 8.0 MB, and 5.0"
                + " MB of it is in use now: raise 'Big arrays and buffers (MB)' in the node if the"
                + " script needs more.");
  }

  /**
   * The node's words say to raise the limit, under the server's working memory and past it: the
   * script's blocks are one reservation, given past the working memory when nothing else is held.
   */
  @Test
  void theNodesWordsSayToRaiseTheLimitWhateverTheServersWorkingMemory() {
    assertThat(run("const a = new Uint8Array(9 * 1048576); return message;", JsFunction.BIG_ARRAYS_NEW_NODE_MB, ROOMY, 64L << 20))
        .endsWith("8.0 MB: raise 'Big arrays and buffers (MB)' in the node if the script needs more.");
    assertThat(run("const a = new Uint8Array(100 * 1048576); return message;", JsFunction.BIG_ARRAYS_NEW_NODE_MB, ROOMY, 64L << 20))
        .endsWith("8.0 MB: raise 'Big arrays and buffers (MB)' in the node if the script needs more.");
    assertThat(
            run(
                "const a = new Uint8Array(20 * 1048576); const b = new Uint8Array(20 * 1048576);"
                    + " const c = new Uint8Array(30 * 1048576); return message;",
                50,
                ROOMY,
                64L << 20))
        .endsWith("50 MB, and 40 MB of it is in use now: raise 'Big arrays and buffers (MB)' in the node if the script needs more.");
  }

  /** When the server refuses, at any limit, the words say what the user can do. */
  @Test
  void theServersRefusalSaysWhatTheUserCanDo() {
    assertThat(
            run(
                "const a = []; for (let i = 0; i < 4; i++) { a.push(new Uint8Array(30 * 1048576)); }"
                    + " return message;",
                256,
                64L << 20,
                64L << 20))
        .contains("more than the server can give this script now. No room: the server's working memory is held. Big")
        .endsWith(
            " Big arrays and buffers are held until the script returns: make fewer or smaller ones"
                + " in one message, or give the server more memory.");
  }

  @Test
  void aRaisedLimitLetsTheScriptHoldMore() {
    assertThat(
            run(
                "const a = []; for (let i = 0; i < 4; i++) { a.push(new Uint8Array(30 * 1048576)); }"
                    + " message.payload = {n: a.length}; return message;",
                256))
        .isEqualTo("result {\"n\":4}");
  }

  @Test
  void eachMessageStartsFromNothingHeld() throws Exception {
    long[] inUse = {0};
    var host =
        new TestHost<>(
            new JsFunction.Config(
                "const a = new Uint8Array(6 * 1048576); a[0] = 1; message.payload = {n: a.length}; return message;",
                null,
                null,
                JsTestLimits.GENEROUS_MILLIS)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return JsFunctionMemoryTest.only(ROOMY, inUse);
          }
        };
    var node = new JsFunction();
    for (int i : List.of(1, 2, 3)) {
      var out = node.onMessage((Message) TestMessage.of("{}"), host);
      assertThat(out.emissions().getFirst().message().payload().path("n").asInt()).as("message " + i).isEqualTo(6 << 20);
    }
    assertThat(inUse[0]).as("every block's lease given back").isLessThan(1L << 20);
  }

  /** The setting's own help gives the size from which blocks count, as the node's help does. */
  @Test
  void theSettingsHelpSaysBlocksFromAboutHalfAMegabyteCount() {
    var field =
        java.util.Arrays.stream(JsFunction.Config.class.getRecordComponents())
            .filter(c -> c.getName().equals("bigArraysMb"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.help()).contains("(about 0.5 MB or more each)").doesNotContain("(1 MB or");
  }

  @Test
  void aNegativeLimitIsAProblemAtDeployAndZeroIsNot() {
    assertThat(new JsFunction().validate(new JsFunction.Config("return message;", null, null, null, -1), null))
        .anySatisfy(p -> assertThat(p.toString()).contains("bigArraysMb"));
    assertThat(new JsFunction().validate(new JsFunction.Config("return message;", null, null, null, 0), null))
        .isEmpty();
  }

  @Test
  void zeroMeansNoLimitBeyondTheServersRoom() {
    assertThat(
            run(
                "const a = []; for (let i = 0; i < 3; i++) { a.push(new Uint8Array(30 * 1048576)); }"
                    + " message.payload = {n: a.length}; return message;",
                0))
        .isEqualTo("result {\"n\":3}");
  }

  /**
   * A node saved before the setting existed (no bigArraysMb) runs as the unset choice says; a new
   * node starts at its own value. The two are separate choices.
   */
  @Test
  void aNodeSavedWithoutTheSettingGetsTheUnsetChoiceAndANewNodeItsStart() throws Exception {
    String script =
        "const a = new Uint8Array(20 * 1048576); a[0] = 1; message.payload = {n: a.length}; return message;";
    String saved = run(script, null);
    if (JsFunction.BIG_ARRAYS_UNSET_MB == 0) {
      assertThat(saved).as("an existing flow keeps running unchanged").isEqualTo("result {\"n\":20971520}");
    } else {
      assertThat(saved).contains("This node's limit for big arrays and buffers is " + JsFunction.BIG_ARRAYS_UNSET_MB + ".0 MB");
    }
    // by name: a field added before it moves its place among the record's components
    var field =
        java.util.Arrays.stream(JsFunction.Config.class.getRecordComponents())
            .filter(c -> c.getName().equals("bigArraysMb"))
            .findFirst()
            .orElseThrow()
            .getAnnotation(com.modcron.node.Field.class);
    assertThat(field.newNodeValue()).isEqualTo("" + JsFunction.BIG_ARRAYS_NEW_NODE_MB);
    assertThat(field.defaultValue()).isEqualTo("" + JsFunction.BIG_ARRAYS_UNSET_MB);
  }
}
