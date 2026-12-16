// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@link FileWatchHeldTest} on the smallest heap (-Xmx128m, the JVM exiting on running out of
 * memory), the engine on the server's shares for that heap: the same words, the same bounded
 * stop, and nothing lost beyond what the help says.
 */
class FileWatchHeldSmallHeapTest {
  @Test
  void behindAHeldInboxOnTheSmallestHeap() throws Exception {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    List<String> cmd =
        List.of(
            java,
            "-Xmx128m",
            "-XX:+UseSerialGC",
            "-XX:TrimNativeHeapInterval=5000",
            "-XX:+ExitOnOutOfMemoryError",
            "-cp",
            System.getProperty("java.class.path"),
            FileWatchHeldSmallHeapMain.class.getName(),
            "smallest");
    FileWatchHeldTest.check(FileWatchHeldTest.fork(cmd));
  }
}
