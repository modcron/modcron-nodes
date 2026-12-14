// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Field;
import java.util.List;
import org.junit.jupiter.api.Test;

/** File Read and CSV say page for what one read gives, never slice (time has slices too). */
class PageWordsTest {
  static String fromHelp(Class<? extends Record> config) {
    for (var component : config.getRecordComponents()) {
      if (component.getName().equals("from")) return component.getAnnotation(Field.class).help();
    }
    throw new AssertionError(config.getSimpleName() + " has no From field");
  }

  @Test
  void theFromHelpOfFileReadAndCsvSaysPageNotSlice() {
    for (Class<? extends Record> config : List.of(FileRead.Config.class, Csv.Config.class)) {
      assertThat(fromHelp(config))
          .as(config.getEnclosingClass().getSimpleName())
          .contains("page")
          .doesNotContain("slice");
    }
  }

  @Test
  void theOnePageHelpSaysPageNotSlice() {
    assertThat(Paging.ONE_PAGE_HELP).contains("page").doesNotContain("slice");
  }
}
