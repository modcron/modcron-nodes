// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.nio.file.Files;

/**
 * Run in a JVM of its own by {@link FileWatchHeldTest} and, with the smallest heap and the
 * argument {@code smallest} (the engine on the server's shares for that heap), by {@link
 * FileWatchHeldSmallHeapTest}: {@link FileWatchHeld}. Prints its lines and ends the JVM, also when
 * a stop hung (which would keep it running), so a hang is a failed test, not a stuck build.
 */
public final class FileWatchHeldSmallHeapMain {
  private FileWatchHeldSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    for (String line : FileWatchHeld.run(Files.createTempDirectory("watch-held"), args.length > 0 && args[0].equals("smallest")))
      System.out.println(line);
    System.out.flush();
    System.exit(0);
  }
}
