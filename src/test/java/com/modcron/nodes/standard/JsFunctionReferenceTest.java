// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.NodeType;
import java.util.ArrayList;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** The reference stays short, in the help subset, and says nothing the description does not. */
class JsFunctionReferenceTest {
  static final String TEXT = JsFunctionReference.TEXT;

  @Test
  void itIsAtMostTwentyFiveLinesAndUsesOnlyTheHelpSubset() {
    var lines = TEXT.stripTrailing().lines().toList();
    assertThat(lines.size()).isLessThanOrEqualTo(25);
    for (String line : lines) {
      assertThat(line.isBlank() || line.startsWith("## ") || line.startsWith("- ") || !line.startsWith("#"))
          .as(line)
          .isTrue();
      assertThat(line).doesNotContain("<").doesNotContain("](");
    }
    assertThat(TEXT).doesNotContain("\t").doesNotContain("|");
    assertThat(TEXT.chars().filter(c -> c == '`').count() % 2).as("backticks pair up").isZero();
  }

  @Test
  void itNamesTheArgumentsWhatToReturnAndWhereStateGoes() {
    assertThat(TEXT)
        .contains("`message`", "`context.node`", "`context.flow`", "`log`", "`store(name)`")
        .contains("[outputName, message]", "null, to send nothing", "keep state in `context.node`")
        .contains("Help tab");
  }

  @Test
  void everyNameInItIsInTheDescription() {
    String description = JsFunction.class.getAnnotation(NodeType.class).description();
    var names = new ArrayList<String>();
    var m = Pattern.compile("`([^`]+)`").matcher(TEXT);
    while (m.find()) {
      for (String word : m.group(1).split("[^A-Za-z0-9.]+")) {
        if (!word.isEmpty()) names.add(word.startsWith("message.") ? word.substring(8) : word);
      }
    }
    for (String name : names) {
      if (name.equals("node") || name.equals("flow")) continue; // parts of context.node, context.flow
      assertThat(description).as("the description says '" + name + "'").contains(name);
    }
    assertThat(description).contains("several workers").contains("update");
  }
}
