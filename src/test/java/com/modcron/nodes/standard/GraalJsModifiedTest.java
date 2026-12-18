// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.oracle.truffle.js.runtime.array.dyn.AbstractWritableArray;
import com.oracle.truffle.js.runtime.builtins.JSArrayBuffer;
import org.junit.jupiter.api.Test;

/**
 * The two GraalJS classes carried modified (third-party/graaljs-patched): they are the ones in use,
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
    // on a GraalJS upgrade: take the two files from the new tag, apply the change again, then set
    // the version here (third-party/graaljs-patched/README.md)
    assertThat(marker(AbstractWritableArray.class)).endsWith("graaljs " + version);
    assertThat(marker(JSArrayBuffer.class)).endsWith("graaljs " + version);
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

  @Test
  void blocksBelowAMegabyteAreNotAskedFor() {
    var m =
        result(
            "const a = []; for (let i = 0; i < 100000; i++) a.push(i * 0.5);"
                + " const f = new Float64Array(100000); f[1] = 2;"
                + " message.payload = {n: a.length, f: f.length}; return message;");
    assertThat(m.path("n").asInt()).isEqualTo(100000);
    assertThat(m.path("f").asInt()).isEqualTo(100000);
  }

  @Test
  void blocksTheWorkingMemoryCanGiveAreMade() {
    var m =
        result(
            "const f = new Float64Array(300000); f[1] = 2; const b = new ArrayBuffer(2 << 20);"
                + " message.payload = {f: f.length, b: b.byteLength}; return message;");
    assertThat(m.path("f").asInt()).isEqualTo(300000);
    assertThat(m.path("b").asInt()).isEqualTo(2 << 20);
  }
}
