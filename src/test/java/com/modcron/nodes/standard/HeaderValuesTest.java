// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.TestMessage;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

class HeaderValuesTest {
  private static final String FILE = "attachment; filename=\"{{payload.name}}\"";

  private static Message named(String name) {
    ObjectNode p = Json.MAPPER.createObjectNode().put("name", name);
    return TestMessage.of(p.toString());
  }

  @Test
  void aQuoteOrBackslashInAValueCannotEndTheQuotedPart() {
    assertThat(HeaderValues.render(FILE, named("a\"b\\.txt")))
        .isEqualTo("attachment; filename=\"a\\\"b\\\\.txt\"");
  }

  /** The other side of the change: a value escaped by hand is now escaped twice. */
  @Test
  void aValueEscapedByHandIsEscapedAgain() {
    assertThat(HeaderValues.render(FILE, named("a\\\"b")))
        .isEqualTo("attachment; filename=\"a\\\\\\\"b\"");
  }

  @Test
  void outsideAQuotedParameterAValueGoesInAsItIs() {
    assertThat(HeaderValues.render("{{payload.name}}", named("\"v1\""))).isEqualTo("\"v1\"");
    assertThat(HeaderValues.render("a=\"x\"; b={{payload.name}}", named("\"")))
        .isEqualTo("a=\"x\"; b=\"");
  }

  @Test
  void answerHeadersUseTheSameRule() throws Exception {
    assertThat(
            HttpReplies.build(named("a\"b"), 200, Map.of("Content-Disposition", FILE), "x")
                .reply()
                .headers()
                .get("Content-Disposition"))
        .isEqualTo("attachment; filename=\"a\\\"b\"");
  }
}
