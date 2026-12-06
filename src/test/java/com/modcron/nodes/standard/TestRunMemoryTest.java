// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.NodeTester;
import org.junit.jupiter.api.Test;

/**
 * A test run (the form's Test button) gives a node working memory without counting it, and the
 * attachments a lease makes: CSV writing to an attachment must work there as on a server.
 */
class TestRunMemoryTest {
  @Test
  void csvWritesAnAttachmentInATestRun() {
    var r =
        NodeTester.run(
            Csv.class,
            "{\"direction\":\"write\",\"outputTo\":\"attachment\",\"attachmentName\":\"o.csv\"}",
            "[{\"a\":1,\"b\":\"x\"},{\"a\":2,\"b\":\"y\"}]");
    assertThat(r.error()).isNull();
    assertThat(r.crashed()).isFalse();
    assertThat(r.outputs()).hasSize(1);
    assertThat(r.outputs().getFirst().message().payload().get("rows").asLong()).isEqualTo(2);
  }

  @Test
  void csvParsesTextInATestRun() {
    var r =
        NodeTester.run(
            Csv.class,
            "{\"inputFrom\":\"payload-text\",\"emit\":\"all-rows\"}",
            "\"a,b\\n1,2\\n\"");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().toString())
        .isEqualTo("[{\"a\":\"1\",\"b\":\"2\"}]");
  }
}
