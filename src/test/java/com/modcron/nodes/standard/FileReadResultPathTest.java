// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** File Read's Result path: where the file's details go, and that a node saved without it is unchanged. */
class FileReadResultPathTest {
  @TempDir Path area;

  @BeforeEach
  void aFile() throws Exception {
    Files.writeString(area.resolve("a.txt"), "hello");
  }

  private Message read(Object... kv) {
    var config = FileReadTest.config(kv);
    config.put("file", "files:a.txt");
    try (var h = NodeHarness.of(FileRead.class).fileArea("files", area).config(config).start()) {
      h.send("{\"id\": 7}");
      return h.next("out");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"attachment", "text"})
  void aNodeSavedBeforeTheSettingStillReplacesThePayload(String readAs) {
    Message m = read("readAs", readAs);
    assertThat(m.payload().propertyNames()).doesNotContain("id").contains("area", "path", "size", "modified");
    assertThat(m.payload().get("path").asString()).isEqualTo("a.txt");
    assertThat(m.payload().has("text")).isEqualTo(readAs.equals("text"));
    assertThat(m.attachments().keySet())
        .isEqualTo(readAs.equals("text") ? java.util.Set.of() : java.util.Set.of("a.txt"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"attachment", "text"})
  void withAResultPathTheDetailsGoThereAndTheRestOfThePayloadStays(String readAs) {
    Message m = read("readAs", readAs, "resultPath", "payload.document");
    assertThat(m.payload().propertyNames()).containsExactlyInAnyOrder("id", "document");
    assertThat(m.payload().get("id").asInt()).isEqualTo(7);
    assertThat(m.payload().get("document").get("path").asString()).isEqualTo("a.txt");
    assertThat(m.payload().get("document").get("size").asInt()).isEqualTo(5);
    if (readAs.equals("text"))
      assertThat(m.payload().get("document").get("text").asString()).isEqualTo("hello");
    else assertThat(m.attachments()).containsOnlyKeys("a.txt");
  }

  @Test
  void theDraftCheckRefusesAResultPathOutsideThePayload() {
    for (String path : List.of("tags", "payload.[", "payload.document")) {
      var c =
          FactsTest.JSON.readValue(
              "{\"file\": \"files:a.txt\", \"resultPath\": \"" + path + "\"}", FileRead.Config.class);
      var fields = new FileRead().validate(c, null).stream().map(p -> p.field()).toList();
      if (path.equals("payload.document")) assertThat(fields).isEmpty();
      else assertThat(fields).as(path).containsExactly("resultPath");
    }
  }
}
