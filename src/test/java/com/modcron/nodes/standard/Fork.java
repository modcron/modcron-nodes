// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * What a test does with a JVM it started to check something at a small heap: its output is read
 * on a thread of its own, so the wait for its end has a bound. (Reading to the end first and
 * waiting after it leaves a stuck child without any bound, and a whole test run then ends only
 * when the build's own limit kills it.)
 */
final class Fork {
  private Fork() {}

  /** The time a forked JVM has: a slow machine is not a hang, but ten minutes is. */
  static final long LIMIT_MINUTES = 10;

  static String output(Process p) throws Exception {
    return output(p, LIMIT_MINUTES, TimeUnit.MINUTES);
  }

  /**
   * The whole output of the process (its standard error too, if it was merged into it) once it has
   * ended. If it has not ended within the time, it is killed and the test fails saying so, with
   * what it had printed.
   */
  static String output(Process p, long time, TimeUnit unit) throws Exception {
    ByteArrayOutputStream got = new ByteArrayOutputStream();
    Thread reader =
        Thread.ofPlatform()
            .daemon()
            .name("fork-output")
            .start(
                () -> {
                  try (var in = p.getInputStream()) {
                    byte[] b = new byte[8192];
                    for (int n; (n = in.read(b)) >= 0; ) {
                      synchronized (got) {
                        got.write(b, 0, n);
                      }
                    }
                  } catch (java.io.IOException e) {
                    // the pipe is closed when the process is killed
                  }
                });
    if (!p.waitFor(time, unit)) {
      p.destroyForcibly().waitFor();
      reader.join(5000);
      throw new AssertionError(
          "the forked JVM did not end within "
              + unit.toSeconds(time)
              + " s and was killed; what it printed:\n"
              + text(got));
    }
    reader.join(30_000);
    return text(got);
  }

  private static String text(ByteArrayOutputStream got) {
    synchronized (got) {
      return got.toString(StandardCharsets.UTF_8);
    }
  }
}
