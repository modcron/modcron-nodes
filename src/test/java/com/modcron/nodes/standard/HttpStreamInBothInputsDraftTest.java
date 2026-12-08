// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * HTTP Request wired both by HTTP Stream In's message output and by its stream on 'body' would make
 * two requests, the message's with no body: the draft says so (a warning, from the engine), and
 * says nothing for the stream alone.
 */
class HttpStreamInBothInputsDraftTest {
  StreamInRig rig;

  @AfterEach
  void stop() throws Exception {
    if (rig != null) rig.close();
  }

  @Test
  void theDraftWarnsWhenHttpRequestGetsBothTheMessageAndTheBodyStream() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of()).wire("h", "out", "send");
    rig.engine.configure().putFlow(rig.flow());
    var warnings =
        rig.engine.configure().check().problems().stream()
            .filter(p -> p.severity().name().equals("WARNING"))
            .map(p -> p.message())
            .toList();
    assertThat(warnings)
        .anySatisfy(
            w ->
                assertThat(w)
                    .contains("gets both the message and the stream on 'body'")
                    .contains("two requests, the message's with no body")
                    .contains("connect only the stream"));
  }

  @Test
  void theDraftSaysNothingWhenOnlyTheStreamIsConnected() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of());
    rig.engine.configure().putFlow(rig.flow());
    assertThat(rig.engine.configure().check().problems())
        .noneMatch(p -> p.message().contains("gets both the message and the stream"));
  }

  @Test
  void aMessageThatGoesThroughAnotherNodeFirstIsNotWarned() throws Exception {
    rig = new StreamInRig(null, null);
    rig.proxiedUpload("/sink", Map.of())
        .node("mid", "delay", Map.of())
        .wire("h", "out", "mid")
        .wire("mid", "out", "send");
    rig.engine.configure().putFlow(rig.flow());
    assertThat(rig.engine.configure().check().problems())
        .noneMatch(p -> p.message().contains("gets both the message and the stream"));
  }
}
