// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own with a small heap by {@link ExecuteScriptSmallHeapTest}, with the node's
 * default limits: two Execute Script nodes run a script that prints 40 MiB on stdout and on stderr
 * at the same moment. Prints {@code result truncated=<bool> stdout=<chars>} or {@code refused:
 * <words>} for each, then {@code done}.
 */
public final class ExecuteScriptSmallHeapMain {
  private ExecuteScriptSmallHeapMain() {}

  public static void main(String[] args) throws Exception {
    try (ScriptFolders f = new ScriptFolders()) {
      f.script("flood.sh", "#!/bin/sh\nhead -c 41943040 /dev/zero | tr '\\0' 'x'\nhead -c 41943040 /dev/zero | tr '\\0' 'y' >&2\n").readOnly();
      int n = Integer.parseInt(args[0]);
      List<NodeHarness> hs = new ArrayList<>();
      for (int i = 0; i < n; i++)
        hs.add(NodeHarness.of(ExecuteScript.class).config(Map.of("folder", "tools", "script", "flood.sh")).scriptFolder("tools", f.tools).start());
      String[] said = new String[n];
      Thread[] t = new Thread[n];
      for (int i = 0; i < n; i++) {
        int k = i;
        t[i] = new Thread(() -> said[k] = answer(hs.get(k)));
        t[i].start();
      }
      for (Thread x : t) x.join();
      for (String s : said) System.out.println(s);
      System.out.println("done");
      hs.forEach(NodeHarness::close);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }

  static String answer(NodeHarness h) {
    try {
      h.send("{}");
      for (long end = System.nanoTime() + Duration.ofSeconds(120).toNanos(); System.nanoTime() < end; ) {
        Message out = h.poll("out", Duration.ofMillis(100));
        if (out != null)
          return "result truncated=" + out.payload().get("truncated").asBoolean() + " stdout=" + out.payload().get("stdout").asString().length();
        Message err = h.poll("error", Duration.ofMillis(100));
        if (err != null) return "refused: " + err.error().what();
      }
      return "refused: nothing came out within 120 s";
    } catch (OutOfMemoryError e) {
      return "out of memory";
    }
  }
}
