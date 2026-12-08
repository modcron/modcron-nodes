// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.DraftView;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * A node whose size limit is more than the server's working memory says so in the draft: a
 * warning, never an error; no warning when it fits, nor when the server's memory is not known (0).
 */
class CapacityWarningTest {
  static final long MIB = 1024 * 1024;
  static final JsonMapper JSON = JsonMapper.builder().build();

  static DraftView server(long workingMemory) {
    return new DraftView() {
      public long workingMemory() {
        return workingMemory;
      }

      public boolean secretExists(String n) {
        return false;
      }

      public boolean variableExists(String n) {
        return false;
      }

      public boolean outputWired(String o) {
        return false;
      }

      public boolean replyConnected() {
        return false;
      }

      public List<tools.jackson.databind.JsonNode> otherConfigs(String t) {
        return List.of();
      }

      public boolean reachableDownstream(String t) {
        return true;
      }

      public boolean reachableUpstream(String t) {
        return true;
      }
    };
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static List<Problem> validate(ProcessNode node, Class<?> config, Map<String, Object> values, long memory)
      throws Exception {
    Record c = (Record) JSON.convertValue(values, config);
    return node.validate(c, server(memory));
  }

  record Case(String name, ProcessNode<?> node, Class<?> config, Map<String, Object> big, Map<String, Object> small) {}

  static List<Case> cases() {
    return List.of(
        new Case("File Read", new FileRead(), FileRead.Config.class, Map.of("sizeLimitMib", 64), Map.of("sizeLimitMib", 8)),
        new Case("Stream Buffer", new StreamBuffer(), StreamBuffer.Config.class, Map.of("mode", "whole", "sizeLimitMib", 64), Map.of("mode", "whole", "sizeLimitMib", 8)),
        new Case("CSV", new Csv(), Csv.Config.class, Map.of("pageLimitMib", 64), Map.of("pageLimitMib", 8)),
        new Case("HTML Extract", new HtmlExtract(), HtmlExtract.Config.class, Map.of("maxMib", 64, "extractions", List.of(Map.of("name", "t", "selector", "title"))), Map.of("maxMib", 8, "extractions", List.of(Map.of("name", "t", "selector", "title")))),
        new Case("Zip", new Zip(), Zip.Config.class, Map.of("operation", "unzip", "maxUnpackedMib", 64), Map.of("operation", "unzip", "maxUnpackedMib", 8)));
  }

  @Test
  void aLimitOverTheWorkingMemoryIsAWarningNeverAnError() throws Exception {
    for (Case c : cases()) {
      List<Problem> problems = validate(c.node(), c.config(), c.big(), 16 * MIB);
      assertThat(problems).as(c.name()).anySatisfy(p -> {
        assertThat(p.severity()).isEqualTo(com.modcron.node.Severity.WARNING);
        assertThat(p.message()).contains("64 MiB").contains("more than the 16 MiB of working memory this server gives a node while others hold memory");
      });
      assertThat(problems).as(c.name() + ": no error").noneMatch(p -> p.severity() == com.modcron.node.Severity.ERROR);
    }
  }

  @Test
  void aLimitThatFitsOrAServerWhoseMemoryIsNotKnownGivesNoWarning() throws Exception {
    for (Case c : cases()) {
      assertThat(validate(c.node(), c.config(), c.small(), 16 * MIB)).as(c.name() + " fits").isEmpty();
      assertThat(validate(c.node(), c.config(), c.big(), 0)).as(c.name() + " unknown").isEmpty();
    }
  }

  @Test
  void xmlAndYamlWarnAboutTheirFixedLargestDocumentOnAServerTooSmallForIt() throws Exception {
    assertThat(validate(new Xml(), Xml.Config.class, Map.of(), 8 * MIB))
        .anySatisfy(p -> assertThat(p.message()).contains("16 MiB").contains("8 MiB of working memory"));
    assertThat(validate(new Yaml(), Yaml.Config.class, Map.of(), 8 * MIB))
        .anySatisfy(p -> assertThat(p.message()).contains("16 MiB").contains("8 MiB of working memory"));
    assertThat(validate(new Xml(), Xml.Config.class, Map.of(), 16 * MIB)).isEmpty();
    assertThat(validate(new Yaml(), Yaml.Config.class, Map.of(), 0)).isEmpty();
  }
}
