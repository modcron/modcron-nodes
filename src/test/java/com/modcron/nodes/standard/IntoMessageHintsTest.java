// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Field;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * The fields whose value is written into the message carry {@code @Field(intoMessage = true)}
 * (Node API 0.19), so the check warns when one names a secret: the rendered template or the value
 * a path reads ends up in the message (or in a name, a result, a link it carries). Fields whose
 * value is only sent out, compared, or used as a number or a key do not.
 */
class IntoMessageHintsTest {
  static final Set<String> INTO_MESSAGE =
      Set.of(
          "Template.text",
          "Change$SetRule.value",
          "HtmlExtract.baseUrl",
          "HtmlExtract.property",
          "FileRead.file",
          "FileWrite.file",
          "FileOps.file",
          "FileOps.to",
          "StreamNodeType.streamName",
          "Dns.name",
          "Ping.host",
          "Batch.valuePath",
          "Split.sourcePath",
          "Join.partPath",
          "Join.objectKeyPath",
          "Transform.sourcePath",
          "Attachments.to",
          "Attachments.valueAt",
          "Attachments.name",
          "Attachments.contentType",
          "Compress.property",
          "Regex.property",
          "Xml.property",
          "Yaml.property",
          "Csv.textPath");

  /** The fields whose value is kept in the node's context between messages. */
  static final Set<String> INTO_CONTEXT = Set.of("Filter.valuePath", "Filter.keyPath");

  @Test
  void exactlyTheFieldsThatKeepAValueInTheContextCarryThatHint() throws Exception {
    Set<String> found = new TreeSet<>();
    for (Class<?> c : configs())
      for (RecordComponent rc : c.getRecordComponents()) {
        Field f = rc.getAnnotation(Field.class);
        if (f != null && f.intoContext()) found.add(name(c) + "." + rc.getName());
      }
    assertThat(found).containsExactlyInAnyOrderElementsOf(INTO_CONTEXT);
  }

  @Test
  void exactlyTheFieldsThatWriteIntoTheMessageCarryTheHint() throws Exception {
    Set<String> found = new TreeSet<>();
    for (Class<?> c : configs()) {
      for (RecordComponent rc : c.getRecordComponents()) {
        Field f = rc.getAnnotation(Field.class);
        if (f != null && f.intoMessage()) found.add(name(c) + "." + rc.getName());
      }
    }
    assertThat(found).containsExactlyInAnyOrderElementsOf(INTO_MESSAGE);
  }

  private static String name(Class<?> config) {
    Class<?> outer = config.getEnclosingClass();
    return config.getSimpleName().equals("Config") ? outer.getSimpleName() : outer.getSimpleName() + "$" + config.getSimpleName();
  }

  /** Every record nested in a standard node type: its Config and its rows. */
  private static List<Class<?>> configs() throws Exception {
    List<Class<?>> all = new ArrayList<>();
    java.nio.file.Path dir =
        java.nio.file.Path.of(Template.class.getProtectionDomain().getCodeSource().getLocation().toURI())
            .resolve("com/modcron/nodes/standard");
    try (var files = java.nio.file.Files.list(dir)) {
      for (java.nio.file.Path p : files.toList()) {
        String f = p.getFileName().toString();
        if (!f.endsWith(".class") || !f.contains("$")) continue;
        Class<?> c = Class.forName("com.modcron.nodes.standard." + f.substring(0, f.length() - 6), false, Template.class.getClassLoader());
        if (c.isRecord() && c.getEnclosingClass() != null) all.add(c);
      }
    }
    assertThat(all).hasSizeGreaterThan(50);
    return all;
  }
}
