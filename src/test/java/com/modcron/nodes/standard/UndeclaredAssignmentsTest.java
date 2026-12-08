// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class UndeclaredAssignmentsTest {
  static List<String> in(String code) {
    return UndeclaredAssignments.in(code);
  }

  @Test
  void anAssignmentToANameNeverDeclaredIsFound() {
    assertThat(in("total = 0; return message;")).containsExactly("total");
    assertThat(in("count++; return message;")).containsExactly("count");
    assertThat(in("++count; return message;")).containsExactly("count");
    assertThat(in("seen += 1; return message;")).containsExactly("seen");
    assertThat(in("for (i = 0; i < 3; i++) {} return message;")).containsExactly("i");
    assertThat(in("if (message.payload) { y = 1 } return message;")).containsExactly("y");
    assertThat(in("function f(a, b) { a = 1; c = 2; } return message;")).containsExactly("c");
    assertThat(in("const f = (x, y) => { x = y; z ??= 1; }; return message;"))
        .containsExactly("z");
    assertThat(in("let a = 1\nb = 2\nreturn message;")).containsExactly("b");
    assertThat(in("var o = { a: b = 1 }; return message;")).containsExactly("b");
    assertThat(in("var t = `${q = 3}`; return message;")).containsExactly("q");
    assertThat(in("var a = 4 / 2; var b = a / 2 / 1; total = a; return message;"))
        .containsExactly("total");
    assertThat(in("JSON = 1; a = 1; a = 2; return message;")).containsExactly("JSON", "a");
  }

  @Test
  void aDeclaredNameAPropertyOrAParameterIsNot() {
    assertThat(in("let total = 0; total += 1; return message;")).isEmpty();
    assertThat(in("var a = 1, b = 2; b++; return message;")).isEmpty();
    assertThat(in("let a, b\nb = 1; return message;")).isEmpty();
    assertThat(in("for (let i = 0; i < 3; i++) {} return message;")).isEmpty();
    assertThat(in("for (const k of [1]) {} return message;")).isEmpty();
    assertThat(in("message.payload.x = 1; message = {payload: 1}; return message;")).isEmpty();
    assertThat(in("context = null; log = null; return message;")).isEmpty();
    assertThat(in("const {a, b: [c, d = 1]} = message.payload; return message;")).isEmpty();
    assertThat(in("try {} catch (e) { e = 1 } return message;")).isEmpty();
    assertThat(in("class A { m(p) { p = 1; this.k = 2; } } return message;")).isEmpty();
    assertThat(in("var f = x => x = 1; return message;")).isEmpty();
    assertThat(in("function g() {} g = null; return message;")).isEmpty();
    assertThat(in("({a = 1} = {}); return message;")).isEmpty();
    assertThat(in("var o = message?.payload; o.n = 1; return message;")).isEmpty();
    // a later declaration counts too (a var is hoisted; a let there is the script's own error)
    assertThat(in("n = 1; var n; return message;")).isEmpty();
  }

  @Test
  void stringsCommentsAndRegularExpressionsAreNotCode() {
    assertThat(
            in(
                "// n = 1\n/* m = 2 */ var s = 'x = 1' + \"y = 2\"; var r = /z = 3/g;"
                    + " var t = `w = 4`; return message;"))
        .isEmpty();
    assertThat(in("var r = /[/] = 1/; return message;")).isEmpty();
  }

  @Test
  void writesToABuiltInAreFound() {
    var globals = java.util.Set.of("Array", "Math", "JSON", "Object");
    assertThat(
            UndeclaredAssignments.builtInWrites(
                "Array.prototype.last = 1; Math.random = f; JSON.n++; ++Object.prototype.k;"
                    + " Math.PI += 1; var x = Math.random(); Math.max(1, 2) === 2;"
                    + " if (Array.isArray(x)) {} o.Math.random = 1;",
                globals))
        .containsExactly(
            "Array.prototype.last", "Math.random", "JSON.n", "Object.prototype.k", "Math.PI");
    assertThat(UndeclaredAssignments.builtInWrites("let Math = {}; Math.random = 1;", globals))
        .isEmpty();
    assertThat(UndeclaredAssignments.builtInWrites("Math = 1; x == Math.PI;", globals)).isEmpty();
  }

  @Test
  void aNewNameSetOnTheGlobalObjectIsUndeclaredNotABuiltIn() {
    var globals = java.util.Set.of("globalThis", "Math", "JSON");
    assertThat(UndeclaredAssignments.in("globalThis.gx = 1; window.wx++; return message;", globals))
        .containsExactly("gx", "wx");
    assertThat(UndeclaredAssignments.builtInWrites("globalThis.gx = 1; return message;", globals))
        .isEmpty();
    // a built-in reached through it is a built-in write, and o.globalThis.x a plain property
    assertThat(UndeclaredAssignments.in("globalThis.Math = 1; o.globalThis.y = 2;", globals))
        .isEmpty();
    assertThat(UndeclaredAssignments.builtInWrites("globalThis.Math = 1;", globals))
        .containsExactly("globalThis.Math");
    // a declared globalThis is the script's own
    assertThat(UndeclaredAssignments.in("var globalThis = {}; globalThis.z = 1;", globals))
        .isEmpty();
  }

  @Test
  void codeThatCannotBeScannedGivesNothing() {
    assertThat(in("var s = 'open; total = 1;")).isEmpty();
    assertThat(in("/* open total = 1;")).isEmpty();
  }
}
