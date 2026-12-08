// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.configuration.Connection;
import com.modcron.engine.configuration.Flow;
import com.modcron.engine.configuration.Node;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** A flow saved with a connection from 'more' (this build has none) is told so, in words, at the draft check. */
class RemovedOutputTest {
  @Test
  void aConnectionFromTheRemovedMoreOutputIsAProblemInWords() throws Exception {
    for (String type : List.of("csv", "file-read")) {
      Engine engine =
          Engine.builder()
              .classPathNodeTypes(false)
              .nodeTypes(
                  FilePagesFlowTest.Start.class, FilePagesFlowTest.Sink.class, Csv.class, FileRead.class)
              .build();
      try {
        engine.start();
        List<Node> nodes =
            List.of(
                FilePagesFlowTest.node("start", "pages-test-start", Map.of()),
                FilePagesFlowTest.node("p", type, Map.of()),
                FilePagesFlowTest.node("s", "pages-test-sink", Map.of("key", "x")));
        List<Connection> wires =
            List.of(
                FilePagesFlowTest.wire("start", "out", "p"),
                FilePagesFlowTest.wire("p", "more", "p"),
                FilePagesFlowTest.wire("p", "out", "s"));
        engine.configure().putFlow(new Flow("f", "default", "f", "", nodes, wires, List.of()));
        var problems = engine.configure().check().problems();
        assertThat(problems)
            .anyMatch(
                p ->
                    p.message().contains("has no output 'more' in this build")
                        && p.message()
                            .contains(type.equals("csv") ? "comes in a later build" : "Read as: stream, into Stream Buffer"));
      } finally {
        engine.close();
      }
    }
  }
}
