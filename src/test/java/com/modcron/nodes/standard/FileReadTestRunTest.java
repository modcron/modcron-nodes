// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.EngineBuilder;
import com.modcron.engine.NodeTester;
import com.modcron.engine.spi.FileAreas;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A test run (the form's Test button) gives a node working memory without counting it, and the
 * attachments a lease makes: File Read reading a file as one must work there as on a server.
 */
class FileReadTestRunTest {
  @TempDir Path area;

  @Test
  void fileReadReadsAFileAsAnAttachmentInATestRun() throws Exception {
    Files.write(area.resolve("in.csv"), "a,b\n1,2\n".getBytes(StandardCharsets.UTF_8));
    var r =
        NodeTester.of(FileRead.class)
            .setUp(
                new NodeTester.SetUp() {
                  @Override
                  public void configure(EngineBuilder b) {
                    b.fileAreas(
                        new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0));
                  }
                })
            .run("{\"file\":\"files:in.csv\"}", "{}");
    assertThat(r.error()).isNull();
    assertThat(r.crashed()).isFalse();
    assertThat(r.outputs()).hasSize(1);
    assertThat(r.outputs().getFirst().message().payload().get("size").asLong()).isEqualTo(8);
  }
}
