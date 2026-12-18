// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The check itself: it finds a value wherever a node shows it, and finds none where none is. */
class SecretSweepTest {
  /** ASCII: a header carries ISO-8859-1 on the wire, so a header test keeps to what it can hold. */
  static final String VALUE = "s3cr3t/~ &x=1";

  @Test
  void aBearerSecretReachesTheServerAndIsShownNowhere() throws Exception {
    try (var stub = new SecretSweep.Stub();
        NodeHarness h =
            NodeHarness.of(HttpRequestNode.class)
                .config(Map.of("method", "GET", "url", stub.base() + "/a", "bearerSecret", "api"))
                .secret("api", VALUE)
                .start()) {
      h.send("{}");
      Message out = h.next("out");
      assertThat(stub.requests).hasSize(1);
      assertThat(stub.requests.get(0).header("Authorization")).isEqualTo("Bearer " + VALUE);
      assertThat(SecretSweep.whereShown(h, VALUE, out)).isEmpty();
    }
  }

  @Test
  void aValueWrittenIntoTheMessageIsFound() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(Template.class).config(Map.of("text", "key {{payload.k}}")).start()) {
      h.send("{\"k\":\"" + VALUE.replace("\"", "\\\"") + "\"}");
      Message out = h.next("out");
      assertThat(SecretSweep.whereShown(h, VALUE, out)).anyMatch(w -> w.startsWith("message payload"));
    }
  }

  @Test
  void aValueInErrorWordsIsFoundEncodedToo() throws Exception {
    try (NodeHarness h =
        NodeHarness.of(HttpRequestNode.class)
            .config(Map.of("method", "GET", "url", "{{{payload.scheme}}}://127.0.0.1:9/{{payload.k}}"))
            .start()) {
      h.send("{\"scheme\":\"ftp\",\"k\":\"" + VALUE + "\"}");
      Message error = h.nextError();
      assertThat(SecretSweep.whereShown(h, VALUE, error)).anyMatch(w -> w.startsWith("message error:"));
    }
  }
}
