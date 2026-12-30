// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Which values from a message a file setting takes: a name in its folder, never a way out of it. */
class MessagePathTest {
  static Message message(String value) {
    return TestMessage.of(
        "{\"v\": \"" + value.replace("\\", "\\\\") + "\", \"dot\": \".\"}");
  }

  @ParameterizedTest(name = "{0} with {1}")
  @CsvSource({
    "files:out/{{payload.v}}, ../b.csv",
    "files:out/{{payload.v}}/a.csv, ..",
    "files:out/{{payload.v}}, a/../../b.csv",
    "files:out/{{payload.v}}, ..\\b.csv",
    "files:{{payload.v}}, ../b.csv",
    "files:.{{payload.v}}, ./b.csv",
    "' files:{{payload.v}}', ../b.csv",
    "files:{{payload.v}}, ..",
    "{{payload.v}}, files:../b.csv",
    "{{payload.v}}, files:in/../b.csv",
    "/mnt/out/{{payload.v}}, ../b.csv",
    "files:out/.{{payload.v}}/a.csv, .",
    "files:out/{{payload.v}}./a.csv, .",
    "files:out/{{{payload.v}}}, ../b.csv",
    "files:out/{{payload.v}}, '.. '",
    "' {{payload.v}}', ' ../b.csv'",
    "files:out/{{payload.v}}{{payload.v}}, .",
    "files:out/.{{payload.v}}., ''",
  })
  void aValueThatBringsDotsIsRefused(String setting, String value) {
    assertThatThrownBy(() -> MessagePath.check("File", setting, message(value), true))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("File is refused: the value of {{")
        .hasMessageContaining("brings a \"..\" into the path");
  }

  @ParameterizedTest(name = "{0} with {1}")
  @CsvSource({
    "files:out/../in/{{payload.v}}, b.csv",
    "files:out/{{payload.v}}/../a.csv, b",
    "files:out/{{payload.v}}, ..b.csv",
    "files:out/{{payload.v}}, b..csv",
    "files:out/{{payload.v}}, ...",
    "files:out/{{payload.v}}, b/c.csv",
    "{{payload.v}}, files:in/b.csv",
    "files:a:{{payload.v}}, ../b.csv",
    "files:out/{{payload.v}}, //host/b.csv",
    "files:out/{{payload.v}}, C:/b.csv",
    "files:out/{{payload.v}}/a.csv, ''",
    "files:out/a{{payload.v}}, ''",
    "files:out/\\{{{{payload.v}}, ''", // a file called {{, typed by the author
    "files:out/a{{payload.v}}, /",
    "files:out/{{payload.v}}, ' '",
    "'files: {{payload.v}}', ../b.csv",
    "files:{{payload.v}}, ' ../b.csv'",
    "files:out/{{payload.v}}/, b",
  })
  void whatTheAuthorTypedAndPlainNamesAreTaken(String setting, String value) {
    assertThatCode(() -> MessagePath.check("File", setting, message(value), false)).doesNotThrowAnyException();
  }

  /** With an empty name, files:out/{{name}} wrote a file called out. */
  @ParameterizedTest(name = "{0} with {1}")
  @CsvSource({
    "files:out/{{payload.v}}, ''",
    "files:out/{{payload.v}}, .",
    "files:out/{{payload.v}}, ./",
    "files:out/{{payload.v}}/, ''",
    "files:{{payload.v}}, ''",
    "/mnt/out/{{payload.v}}, ''",
  })
  void aValueThatLeavesTheEndEmptyIsRefusedUnlessAFolderMayBeNamed(String setting, String value) {
    assertThatThrownBy(() -> MessagePath.check("To", setting, message(value), false))
        .isInstanceOf(NodeError.class)
        .hasMessageStartingWith("To is refused: the value of {{payload.v}} ")
        .hasMessageContaining("leaves the end of the path empty");
    assertThatCode(() -> MessagePath.check("File", setting, message(value), true)).doesNotThrowAnyException();
  }

  @ParameterizedTest(name = "\"{0}\"")
  @ValueSource(strings = {"", "  "})
  void aPathThatIsEmptyOnceFilledInIsRefusedAlsoWhereAFolderMayBeNamed(String value) {
    for (boolean folder : new boolean[] {false, true})
      assertThatThrownBy(() -> MessagePath.check("File", "{{payload.v}}", message(value), folder))
          .isInstanceOf(NodeError.class)
          .hasMessage("File is empty once the message is filled in.");
  }

  /** The server's operator sets a secret, not the sender of the message. */
  @Test
  void dotsFromASecretAreTaken() {
    var in = ((TestMessage) message("b.csv")).withSecret("up", "..");
    assertThatCode(() -> MessagePath.check("File", "files:out/{{secrets.up}}/{{payload.v}}", in, false))
        .doesNotThrowAnyException();
  }
}
