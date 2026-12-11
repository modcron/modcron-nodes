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
}
