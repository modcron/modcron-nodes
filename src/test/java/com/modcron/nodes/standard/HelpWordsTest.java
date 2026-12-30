// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeType;
import java.lang.annotation.Annotation;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Words of the help a user reads that no behaviour test would see. */
class HelpWordsTest {
  private static final Pattern CONTRACTION =
      Pattern.compile("\\b\\w+(n't|'re|'ve|'ll)\\b|\\b(it|that|there)'s\\b", Pattern.CASE_INSENSITIVE);

  /** A field's label, quoted: its words are shared with other plugins and stay. */
  private static final Pattern QUOTED_LABEL = Pattern.compile("'Don't check[^']*'");

  /** The texts of a node type: its own annotation's and its config fields'. */
  private static List<String> texts(Class<?> type) throws Exception {
    List<String> out = new ArrayList<>();
    strings(type.getAnnotation(NodeType.class), out);
    for (Class<?> c : type.getDeclaredClasses())
      if (c.isRecord() && c.getSimpleName().equals("Config"))
        for (RecordComponent r : c.getRecordComponents()) {
          Field f = r.getAnnotation(Field.class);
          if (f != null) strings(f, out);
        }
    return out;
  }

  private static void strings(Annotation a, List<String> out) throws Exception {
    for (var m : a.annotationType().getDeclaredMethods())
      if (m.invoke(a) instanceof String s) out.add(s);
  }

  @Test
  void helpHasNoContractions() throws Exception {
    List<String> found = new ArrayList<>();
    List<String> all = new ArrayList<>();
    for (Class<?> t : List.of(Schedule.class, JsFunction.class, StreamNodeType.class))
      all.addAll(texts(t));
    all.add(JsFunctionReference.TEXT);
    for (String text : all) {
      var m = CONTRACTION.matcher(QUOTED_LABEL.matcher(text).replaceAll(""));
      while (m.find()) found.add(m.group());
    }
    assertThat(all).anyMatch(s -> s.contains("A disabled Schedule"));
    // the fields' texts are read too, not only the type's
    assertThat(all).anyMatch(s -> s.equals("Cron expression"));
    assertThat(found).isEmpty();
  }

  /**
   * Help is fixed text and cannot know this server's address, so it points to the address the form
   * shows with the field.
   */
  @Test
  void listenerHelpNamesNoMadeUpAddress() throws Exception {
    int seen = 0;
    for (Class<?> type : FactsTest.nodeTypes())
      for (Class<?> c : type.getDeclaredClasses())
        if (c.isRecord() && c.getSimpleName().equals("Config"))
          for (RecordComponent r : c.getRecordComponents()) {
            Field f = r.getAnnotation(Field.class);
            if (f == null || f.kind() != FieldKind.LISTENER) continue;
            seen++;
            assertThat(f.help())
                .as(type.getSimpleName())
                .doesNotContain("<host>")
                .contains("\"Reached at\"");
          }
    assertThat(seen).as("HTTP In, HTTP Stream In, WebSocket In").isEqualTo(3);
  }

  @Test
  void jsFunctionHelpSaysWhatToDoInsteadOfOneLargeText() throws Exception {
    assertThat(texts(JsFunction.class))
        .anyMatch(s -> s.contains("Instead of one large text, send large data on in smaller"));
  }

  @Test
  void webSocketInHelpNamesItsBusySettingByItsLabel() throws Exception {
    String label = null;
    for (Class<?> c : WebSocketIn.class.getDeclaredClasses())
      if (c.isRecord() && c.getSimpleName().equals("Config"))
        for (RecordComponent r : c.getRecordComponents())
          if (r.getName().equals("whenBusy")) label = r.getAnnotation(Field.class).label();
    assertThat(label).isEqualTo("When the flow has no room");
    String help = String.join("\n", texts(WebSocketIn.class));
    assertThat(help).contains("## " + label).contains("the setting '" + label + "' decides");
  }

  @Test
  void fileWatchHelpSaysTheFlowHasNoRoom() throws Exception {
    assertThat(texts(FileWatch.class))
        .anyMatch(s -> s.contains("When the flow has no room, the server"));
  }
}
