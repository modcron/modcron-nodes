// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The first JS Function check or message after a server starts, on a busy one-core machine. Each
 * case is a JVM of its own (the engine's warm-up is once per JVM), told to use one processor, with
 * its busy threads and, where {@code taskset} exists, pinned to one core. Without the warm-up at
 * plugin load, the first check was refused and the first message failed on valid code.
 */
class JsColdStartTest {
  static final int BUSY_THREADS = 4;

  /** The line a fresh JVM printed for {@code what}, run busy and on one core. */
  static String run(String what, String code) throws Exception {
    return line(output(what, code), what.replace("-warm", "") + ": ");
  }

  static String line(String out, String prefix) {
    return out.lines()
        .filter(l -> l.startsWith(prefix))
        .findFirst()
        .orElse("no answer; output:\n" + out);
  }

  static String output(String what, String code) throws Exception {
    List<String> cmd = new ArrayList<>();
    if (new File("/usr/bin/taskset").canExecute()) {
      int last = Runtime.getRuntime().availableProcessors() - 1;
      cmd.addAll(List.of("/usr/bin/taskset", "-c", String.valueOf(last)));
    }
    cmd.addAll(
        List.of(
            System.getProperty("java.home") + File.separator + "bin" + File.separator + "java",
            "-XX:ActiveProcessorCount=1",
            "--enable-native-access=ALL-UNNAMED",
            "-cp",
            System.getProperty("java.class.path"),
            JsColdStartMain.class.getName(),
            what,
            String.valueOf(BUSY_THREADS),
            code));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(120, TimeUnit.SECONDS)).as("finished").isTrue();
    return out;
  }

  @Test
  void theFirstDeployAfterAStartIsAcceptedEveryTime() throws Exception {
    for (int i = 0; i < 5; i++) {
      // taken: no problem, or, if the check itself ran out of time, only the warning
      assertThat(run("deploy", "var total = " + i + "; return message;"))
          .as("start " + i)
          .doesNotContain("ERROR")
          .matches(
              "deploy: \\[(WARNING code: "
                  + java.util.regex.Pattern.quote(JsCheckTimeoutTest.WORDS)
                  + ")?\\]");
    }
  }

  @Test
  void theFirstMessageAfterAStartIsNotFailedByTheEnginesWarmUp() throws Exception {
    assertThat(run("message", "return message;")).isEqualTo("message: ok 1");
    String out = output("message", "message.payload.n = 2; return message;");
    assertThat(line(out, "message: ")).isEqualTo("message: ok 1");
    assertThat(line(out, "slept: ")).as("waited through the host's sleep").isEqualTo("slept: yes");
  }

  @Test
  void aRealSyntaxErrorIsStillRefusedOnTheFirstDeploy() throws Exception {
    assertThat(run("deploy-warm", "var = 1;"))
        .startsWith("deploy: [ERROR code: ")
        .doesNotContain("busy");
  }
}
