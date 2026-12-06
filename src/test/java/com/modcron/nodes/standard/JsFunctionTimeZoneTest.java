// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * In a JS Function, local-time methods of Date follow the server's time zone setting. Each case runs
 * in a JVM of its own whose own zone (Pacific/Kiritimati, +14:00) is far from the server's, so the
 * JVM's zone can never be what the script sees.
 */
class JsFunctionTimeZoneTest {
  /** Run by the forked JVM: prints the script's answer on one line. */
  public static final class Main {
    private Main() {}

    public static void main(String[] args) {
      try (NodeHarness h =
          NodeHarness.of(JsFunction.class)
              .config(Map.of("code", args[1]))
              .timeZone(args[0])
              .start()) {
        h.send("{}");
        System.out.println("v=" + h.next("out").payload().get("v").asString());
      }
    }
  }

  static String run(String serverZone, String code) throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        new ArrayList<>(
            List.of(
                java,
                "-Duser.timezone=Pacific/Kiritimati",
                "-cp",
                System.getProperty("java.class.path"),
                Main.class.getName(),
                serverZone,
                code));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    assertThat(p.waitFor(120, TimeUnit.SECONDS)).isTrue();
    return out.lines().filter(l -> l.startsWith("v=")).findFirst().orElse("(no answer: " + out + ")").substring(2);
  }

  static String script(String expression) {
    return "return {payload: {v: String(" + expression + ")}};";
  }

  @Test
  void getHoursFollowsTheServersZone() throws Exception {
    // 1 January 1970 00:00 UTC; Europe/London was on +01:00 all year then
    assertThat(run("Europe/London", script("new Date(0).getHours()"))).isEqualTo("1");
    assertThat(run("America/New_York", script("new Date(0).getHours()"))).isEqualTo("19");
    assertThat(run("UTC", script("new Date(0).getHours()"))).isEqualTo("0");
  }

  @Test
  void toStringAndTheOffsetFollowItToo() throws Exception {
    assertThat(run("Europe/London", script("new Date(1781524800000).toString()")))
        .startsWith("Mon Jun 15 2026 13:00:00 GMT+0100");
    assertThat(run("America/New_York", script("new Date(1781524800000).toString()")))
        .startsWith("Mon Jun 15 2026 08:00:00 GMT-0400");
    assertThat(run("Asia/Kolkata", script("new Date(1781524800000).getTimezoneOffset()")))
        .isEqualTo("-330");
  }

  @Test
  void intlFollowsItToo() throws Exception {
    assertThat(run("Europe/Paris", script("Intl.DateTimeFormat().resolvedOptions().timeZone")))
        .isEqualTo("Europe/Paris");
  }
}
