// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.EngineBuilder;
import com.modcron.engine.NodeTester;
import com.modcron.engine.SimulationResult;
import com.modcron.engine.spi.FileAreas;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The File node simulated: the same checks, nothing changed, the answer says what it would do. */
class FileOpsSimulateTest {
  @TempDir Path area;

  SimulationResult simulate(String config) {
    return NodeTester.of(FileOps.class)
        .setUp(
            new NodeTester.SetUp() {
              @Override
              public void configure(EngineBuilder b) {
                b.fileAreas(
                    new FileAreas(List.of(new FileAreas.Area("files", area, Set.of())), p -> 0));
              }
            })
        .run(config, "{}");
  }

  @Test
  void moveCopyAndDeleteChangeNothingAndSayWhatTheyWouldDo() throws Exception {
    Files.writeString(area.resolve("a.txt"), "abc");
    Files.writeString(area.resolve("b.txt"), "old");
    var move = simulate("{\"file\":\"files:a.txt\",\"to\":\"files:c/a.txt\"}");
    assertThat(move.error()).isNull();
    var f = move.outputs().getFirst().message().payload().get("file");
    assertThat(f.get("simulated").asBoolean()).isTrue();
    assertThat(f.get("operation").asString()).isEqualTo("move");
    assertThat(f.get("path").asString()).isEqualTo("c/a.txt");
    assertThat(f.get("from").get("path").asString()).isEqualTo("a.txt");

    var copy = simulate("{\"operation\":\"copy\",\"file\":\"files:a.txt\",\"to\":\"files:b.txt\",\"ifExists\":\"number\"}");
    f = copy.outputs().getFirst().message().payload().get("file");
    assertThat(f.get("operation").asString()).isEqualTo("copy");
    assertThat(f.get("path").asString()).isEqualTo("b (1).txt");

    var del = simulate("{\"operation\":\"delete\",\"file\":\"files:a.txt\"}");
    f = del.outputs().getFirst().message().payload().get("file");
    assertThat(f.get("operation").asString()).isEqualTo("delete");
    assertThat(f.get("simulated").asBoolean()).isTrue();

    assertThat(Files.readString(area.resolve("a.txt"))).isEqualTo("abc");
    assertThat(Files.readString(area.resolve("b.txt"))).isEqualTo("old");
    try (var s = Files.list(area)) {
      assertThat(s.map(p -> p.getFileName().toString())).containsExactlyInAnyOrder("a.txt", "b.txt");
    }
  }

  @Test
  void simulateRefusesWhatARealRunWouldRefuse() throws Exception {
    Files.writeString(area.resolve("a.txt"), "abc");
    Files.writeString(area.resolve("b.txt"), "old");
    var r = simulate("{\"file\":\"files:a.txt\",\"to\":\"files:b.txt\"}");
    assertThat(r.error()).isNotNull();
    var gone = simulate("{\"operation\":\"delete\",\"file\":\"files:gone.txt\"}");
    assertThat(gone.error()).isNotNull();
  }

  @Test
  void listListsAsUsualWhenSimulating() throws Exception {
    Files.writeString(area.resolve("a.txt"), "abc");
    var r = simulate("{\"operation\":\"list\",\"file\":\"files:\"}");
    assertThat(r.error()).isNull();
    assertThat(r.outputs().getFirst().message().payload().get("list").get("entries")).hasSize(1);
  }

  @Test
  void replaceSimulatedChangesNothingAndSaysWhatItWouldDo() throws Exception {
    Files.writeString(area.resolve("new.txt"), "new");
    Files.writeString(area.resolve("old.txt"), "old");
    for (String op : List.of("move", "copy")) {
      var r =
          simulate(
              "{\"operation\":\"" + op + "\",\"file\":\"files:new.txt\",\"to\":\"files:old.txt\",\"ifExists\":\"replace\"}");
      assertThat(r.error()).isNull();
      var f = r.outputs().getFirst().message().payload().get("file");
      assertThat(f.get("simulated").asBoolean()).isTrue();
      assertThat(f.get("operation").asString()).isEqualTo(op);
      assertThat(f.get("path").asString()).isEqualTo("old.txt");
    }
    assertThat(Files.readString(area.resolve("old.txt"))).isEqualTo("old");
    try (var s = Files.list(area)) {
      assertThat(s.map(p -> p.getFileName().toString())).containsExactlyInAnyOrder("new.txt", "old.txt");
    }
  }
}
