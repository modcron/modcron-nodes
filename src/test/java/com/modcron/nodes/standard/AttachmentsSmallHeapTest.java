// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.ServerJvm;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The Attachments node on a server with 512 MB, G1 and the image's flags, exiting on running out of
 * memory: what it copies or builds is asked for first, so a large attachment is worked on or
 * refused in words, never an exit. Inputs: {@link AttachmentsSmallHeapMain}.
 */
class AttachmentsSmallHeapTest {
  static final long HEAP = 512L << 20;

  static List<String> run(String mode, int mib, int n) throws Exception {
    List<String> cmd =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx" + (HEAP >> 20) + "m"));
    cmd.addAll(ServerJvm.collectorFor(HEAP));
    cmd.addAll(
        List.of(
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            AttachmentsSmallHeapMain.class.getName(),
            mode,
            String.valueOf(mib),
            String.valueOf(n)));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = Fork.output(p);
    String what = mode + " " + mib + " MB x " + n + ", exit " + p.exitValue() + ": " + out;
    assertThat(p.exitValue()).as(what).isZero();
    List<String> said =
        out.lines().filter(l -> l.startsWith("result") || l.startsWith("refused") || l.startsWith("out of")).toList();
    System.out.println("SMALLHEAP attachments " + what);
    assertThat(said).as(what).hasSize(n).noneMatch(l -> l.startsWith("out of") || l.contains("nothing came out"));
    return said;
  }

  static void allResults(String attachmentOrText, List<String> said) {
    assertThat(said).allSatisfy(l -> assertThat(l).startsWith("result: ").contains(attachmentOrText));
  }

  static void resultOrMemoryWords(List<String> said) {
    assertThat(said)
        .allSatisfy(
            l -> {
              if (!l.startsWith("result: ")) assertThat(l).startsWith("refused: ").contains("memory");
            });
  }

  @Test
  void renameOfALargeAttachmentGivesItAloneAndTwiceAtOnce() throws Exception {
    allResults("attachment of " + (16 << 20), run("rename", 16, 2));
    allResults("attachment of " + (60 << 20), run("rename", 60, 1));
    resultOrMemoryWords(run("rename", 30, 2));
  }

  /**
   * 135 MB: as a rule the heap has no room for the copy, so the node refuses before it makes one. When
   * the heap happens to have the room, the server refuses the result, as it does at 100 MB, the figure
   * in the help: it refuses the result of any node that sends such a message on, because it counts the
   * message and the result together.
   */
  @Test
  void renameWithNoRoomIsRefusedInWordsByTheNodeOrByTheServer() throws Exception {
    assertThat(run("rename", 135, 1))
        .singleElement()
        .satisfies(
            l ->
                assertThat(l)
                    .matches(
                        "refused: (Attachments cannot rename 'in\\.bin' \\(135 MB\\) now: "
                            + "|Nothing of this result was delivered).*"));
    assertThat(run("rename", 100, 1))
        .singleElement()
        .satisfies(l -> assertThat(l).startsWith("refused: Nothing of this result was delivered"));
  }

  /**
   * Alone, each is given. Two at once ask for more than the working memory together, so one waits for
   * the other: it is given too, or refused in words when the other takes longer than the wait.
   */
  @Test
  void anAttachmentOfTheDefaultSizeLimitBecomesTextOrBase64() throws Exception {
    for (String as : List.of("text", "base64")) {
      allResults("text of ", run(as, Attachments.DEFAULT_SIZE_MIB, 1));
      resultOrMemoryWords(run(as, Attachments.DEFAULT_SIZE_MIB, 2));
    }
  }

  /** Lists of small records take most; lists of lists more; one long text is held in pieces. */
  @Test
  void anAttachmentReadAsJsonIsAValueOrRefusedInWordsWhateverItsShape() throws Exception {
    allResults("list of ", run("json", 4, 1));
    resultOrMemoryWords(run("json", 4, 2)); // one waits for the other, as above
    assertThat(run("json", Attachments.DEFAULT_SIZE_MIB, 1))
        .singleElement()
        .satisfies(
            l ->
                assertThat(l)
                    .startsWith("refused: Attachments cannot put 'in.bin' (16 MB) into the payload as a JSON value now"));
    resultOrMemoryWords(run("json-nested", 2, 2));
    resultOrMemoryWords(run("json-nested", Attachments.DEFAULT_SIZE_MIB, 1));
    resultOrMemoryWords(run("json-text", Attachments.DEFAULT_SIZE_MIB, 2));
  }
}
