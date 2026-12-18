// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.SimulationRequest;
import com.modcron.engine.SimulationResult;
import com.modcron.node.Path;
import com.modcron.testing.NodeHarness;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

/**
 * What a node shows while simulating of a secret it would send or write, read by a path (Send,
 * Text path): {@code ‹secret name›}, never a preview of the value. A preview is cut, escaped or in
 * hex: forms of the value the engine's blanking (of the value as it is) does not find.
 */
class SecretPreviewsTest {
  /** Longer than a preview, with a line break (escaped in a preview) and a byte shown in hex. */
  static final String VALUE =
      "s3cr3t-line\none\u0001" + "x".repeat(NetworkNodes.PREVIEW_BYTES * 2);

  @TempDir java.nio.file.Path area;

  /** Any piece of the value a preview might show: its start, escaped or as it is, or in hex. */
  static List<String> pieces() {
    return List.of("s3cr3t-line", "73 33 63 72 33 74", "s3cr3t-line\\none");
  }

  /** Simulates the node on a message, through the engine (which fills the secret). */
  static SimulationResult simulate(NodeHarness h, String typeId, Map<String, Object> config) {
    return h.engine()
        .operate()
        .simulate(
            new SimulationRequest(
                typeId, JSON.valueToTree(config), null, JSON.readTree("{}"), null, null, null, false, false));
  }

  static final JsonMapper JSON = JsonMapper.builder().build();

  static void assertShownByName(SimulationResult r) {
    assertThat(r.error()).isNull();
    StringBuilder all = new StringBuilder();
    r.logLines().forEach(l -> all.append(l.text()).append('\n'));
    r.outputs().forEach(o -> all.append(o.message().payload()).append('\n'));
    for (String p : pieces()) assertThat(all.toString()).as(p).doesNotContain(p);
    assertThat(all.toString()).contains(Path.shownSecret("k"));
  }

  @Test
  void udpOutAndTcpOutPreviewASecretByItsName() throws Exception {
    for (var type : List.of(Map.entry(UdpOut.class, "udp-out"), Map.entry(TcpOut.class, "tcp-out"))) {
      Map<String, Object> config = Map.of("host", "127.0.0.1", "port", 9, "send", "secrets.k");
      try (NodeHarness h = NodeHarness.of(type.getKey()).config(config).secret("k", VALUE).start()) {
        assertShownByName(simulate(h, type.getValue(), config));
      }
    }
  }

  @Test
  void fileWriteShowsASecretsContentByItsName() throws Exception {
    Map<String, Object> config =
        Map.of("file", "files:k.txt", "contentFrom", "payload-text", "textPath", "secrets.k");
    try (NodeHarness h =
        NodeHarness.of(FileWrite.class).fileArea("files", area).config(config).secret("k", VALUE).start()) {
      SimulationResult r = simulate(h, "file-write", config);
      assertThat(r.outputs().getFirst().message().payload().path("file").path("contentStart").asString())
          .isEqualTo(Path.shownSecret("k"));
      assertShownByName(r);
      assertThat(area.resolve("k.txt")).doesNotExist();
    }
  }
}
