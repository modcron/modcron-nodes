// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.oracle.truffle.js.builtins.ArrayBufferPrototypeBuiltins;
import com.oracle.truffle.js.runtime.array.dyn.AbstractWritableArray;
import com.oracle.truffle.js.runtime.builtins.JSArrayBuffer;
import org.junit.jupiter.api.Test;

/**
 * The three GraalJS classes carried modified (third-party/graaljs-patched): they are the ones in use,
 * they were made for the GraalJS version in pom.xml, and a large block a script makes is asked of
 * the node's working memory first, so a node given little ends the script in words.
 */
class GraalJsModifiedTest {
  /** A working memory far below what the scripts below ask for at once. */
  static final long TINY = 4L << 20;

  /** What the script gives on a node whose working memory is {@link #TINY}: its words, or its payload. */
  static String run(String code) {
    long[] inUse = {0};
    var host = JsFunctionMemoryTest.host(code, TINY, inUse);
    try {
      var out = new JsFunction().onMessage((Message) TestMessage.of("{}"), host);
      return "result " + out.emissions().getFirst().message().payload();
    } catch (NodeError e) {
      return "words " + e.getMessage();
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  static String words(String code) {
    String said = run(code);
    assertThat(said).startsWith("words ");
    return said.substring("words ".length());
  }

  static tools.jackson.databind.JsonNode result(String code) {
    String said = run(code);
    assertThat(said).startsWith("result ");
    return Json.MAPPER.readTree(said.substring("result ".length()));
  }

  @Test
  void theModifiedClassesAreInUseAndMadeForThisGraalJs() {
    String version = System.getProperty("graalvm.version");
    assertThat(version).as("graalvm.version, set by pom.xml for the tests").isNotBlank();
    // on a GraalJS upgrade: take the three files from the new tag, apply the change again, then set
    // the version here (third-party/graaljs-patched/README.md)
    assertThat(marker(AbstractWritableArray.class)).endsWith("graaljs " + version);
    assertThat(marker(JSArrayBuffer.class)).endsWith("graaljs " + version);
    assertThat(marker(ArrayBufferPrototypeBuiltins.class)).endsWith("graaljs " + version);
  }

  /** The class's MODCRON_PATCH as loaded (read at run time: a constant would be compiled into this test). */
  static String marker(Class<?> c) {
    try {
      return (String) c.getField("MODCRON_PATCH").get(null);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(c.getName() + " is not the modified copy: it has no MODCRON_PATCH", e);
    }
  }

  @Test
  void anArrayGrowingPastATinyWorkingMemoryEndsInWords() {
    assertThat(words("const a = []; for (let i = 0; i < 4000000; i++) a.push(i * 0.5); return message;"))
        .startsWith("The script failed: RangeError: The array cannot grow to ")
        .contains(" of working memory at once (the new copy and the old one), more than the server can give this script now.");
  }

  @Test
  void aLargeTypedArrayPastATinyWorkingMemoryEndsInWords() {
    assertThat(words("const a = new Float64Array(2000000); a[0] = 1; return message;"))
        .startsWith("The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 15 MB at once,")
        .contains("more than the server can give this script now.");
  }

  @Test
  void aLargeArrayBufferPastATinyWorkingMemoryEndsInWords() {
    assertThat(words("const b = new ArrayBuffer(16 << 20); return message;"))
        .startsWith("The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 16 MB at once,");
  }

  /**
   * Blocks below {@link LargeBlocks#ASKED_FROM} (1 MB, or half a G1 region when that is less) are
   * not asked for: an array whose growth steps stay below it and a Float64Array just below it are
   * made on a tiny working memory.
   */
  @Test
  void blocksBelowTheAskedSizeAreNotAskedFor() {
    int numbers = LargeBlocks.ASKED_FROM / 8 - 1;
    int pushed = LargeBlocks.ASKED_FROM / 32;
    var m =
        result(
            "const a = []; for (let i = 0; i < " + pushed + "; i++) a.push(i * 0.5);"
                + " const f = new Float64Array(" + numbers + "); f[1] = 2;"
                + " message.payload = {n: a.length, f: f.length}; return message;");
    assertThat(m.path("n").asInt()).isEqualTo(pushed);
    assertThat(m.path("f").asInt()).isEqualTo(numbers);
  }

  @Test
  void blocksTheWorkingMemoryCanGiveAreMade() {
    var m =
        result(
            "const f = new Float64Array(300000); f[1] = 2; const b = new ArrayBuffer(1 << 20);"
                + " message.payload = {f: f.length, b: b.byteLength}; return message;");
    assertThat(m.path("f").asInt()).isEqualTo(300000);
    assertThat(m.path("b").asInt()).isEqualTo(1 << 20);
  }

  /**
   * The blocks a script made are held until it returns: two that fit the working memory one at a
   * time but not together end the script in words at the second.
   */
  @Test
  void blocksTheScriptHoldsTogetherPastTheWorkingMemoryEndInWords() {
    assertThat(
            words(
                "const f = new Float64Array(300000); f[1] = 2; const b = new ArrayBuffer(2 << 20);"
                    + " return message;"))
        .startsWith("The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 2.0 MB at once,");
  }

  /** The garbage collections the JVM has made so far, all collectors. */
  static long collections() {
    long n = 0;
    for (var b : java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()) n += Math.max(0, b.getCollectionCount());
    return n;
  }

  /**
   * A block the working memory gives only after a collection of its own: refused when asked without
   * a wait (its reading still counts what was let go of), given when asked with one (the server
   * asks for the collection and reads it while the ask waits). The script asks with a wait, so it
   * gets its block and gives its result; it makes no collection itself.
   */
  @Test
  void aBlockTheServerGivesAfterItsOwnCollectionIsAskedWithAWait() throws Exception {
    long[] inUse = {0};
    int[] refusals = {0};
    int[] waited = {0};
    var room = JsFunctionMemoryTest.only(64L << 20, inUse);
    var memory =
        new com.modcron.node.NodeMemory() {
          @Override
          public com.modcron.node.MemoryLease reserve(long n) throws com.modcron.node.Overloaded {
            if (n >= LargeBlocks.ASKED_FROM) {
              refusals[0]++;
              throw new com.modcron.node.Overloaded("No room until what was let go of is collected.");
            }
            return room.reserve(n);
          }

          @Override
          public com.modcron.node.MemoryLease reserve(long n, java.time.Duration wait)
              throws com.modcron.node.Overloaded {
            if (n >= LargeBlocks.ASKED_FROM) {
              waited[0]++;
              System.gc(); // the server's own collection, read before it answers
            }
            return room.reserve(n, wait);
          }

          @Override
          public long share() {
            return room.share();
          }
        };
    var host =
        new TestHost<>(
            new JsFunction.Config(
                "const f = new Float64Array(2000000); f[1] = 2; message.payload = {n: f.length}; return message;",
                null,
                null,
                JsTestLimits.GENEROUS_MILLIS,
                JsFunctionMemoryTest.NO_BIG_ARRAYS_LIMIT)) {
          @Override
          public com.modcron.node.NodeMemory memory() {
            return memory;
          }
        };
    var out = new JsFunction().onMessage((Message) TestMessage.of("{}"), host);
    assertThat(out.emissions().getFirst().message().payload().path("n").asInt()).isEqualTo(2000000);
    assertThat(waited[0]).as("asked with a wait").isEqualTo(1);
    assertThat(refusals[0]).as("never asked without one").isZero();
  }

  /**
   * Transfer of an ArrayBuffer to a larger length makes its new bytes as a new ArrayBuffer does
   * (ArrayBufferPrototypeBuiltins, carried modified): asked first, so on a tiny working memory it
   * ends the script in words, and a transfer the working memory can give is made.
   */
  @Test
  void aTransferToALargerLengthPastATinyWorkingMemoryEndsInWords() {
    assertThat(words("const b = new ArrayBuffer(1000).transfer(16 << 20); return message;"))
        .startsWith("The script failed: RangeError: The script cannot make a typed array or ArrayBuffer of 16 MB at once,")
        .contains("more than the server can give this script now.");
  }

  @Test
  void aTransferTheWorkingMemoryCanGiveIsMadeAndKeepsTheBytes() {
    var m =
        result(
            "const a = new Uint8Array(1000); a[999] = 7; const b = a.buffer.transfer(2 << 20);"
                + " const v = new Uint8Array(b); message.payload = {n: b.byteLength, last: v[999], old: a.length};"
                + " return message;");
    assertThat(m.path("n").asInt()).isEqualTo(2 << 20);
    assertThat(m.path("last").asInt()).isEqualTo(7);
    assertThat(m.path("old").asInt()).as("the old buffer is detached").isEqualTo(0);
  }
}
