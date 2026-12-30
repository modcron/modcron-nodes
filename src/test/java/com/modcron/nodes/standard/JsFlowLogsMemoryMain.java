// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.NodeHarness;
import com.modcron.testing.ServerJvm;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own with a 512 MB heap and the image's collector by {@link
 * JsFlowLogsMemoryTest}, on the shares a server with that heap has. It prints the collector
 * ({@code collector: <names>}), then one line for each node: {@code result: <payload JSON>
 * written <n>} or {@code refused: <words>}.
 *
 * <p>{@code <mode> <n>}: {@code n} JS Functions at once, each on an engine of its own, each given a
 * large message ({@link #MESSAGE_MIB} MiB of text, which the script does not use), and a script that
 * writes to its log {@code big}:
 *
 * <ul>
 *   <li>{@code largest}: {@link #WRITES} entries each just under the most a log takes;
 *   <li>{@code over}: {@link #WRITES} entries each twice the most a script may hand over, each
 *       refused and caught, saying the last error's name.
 * </ul>
 */
public final class JsFlowLogsMemoryMain {
  private JsFlowLogsMemoryMain() {}

  static final int MESSAGE_MIB = 4;

  static final int WRITES = 200;

  static String code(String mode) {
    return switch (mode) {
      case "largest" ->
          "const l = flowLog('big'), pad = 'x'.repeat(" + (ScriptFlowLogs.MAX_ENTRY_BYTES - 64) + ");"
              + " for (let i = 0; i < " + WRITES + "; i++) l.write({ i: i, pad: pad });"
              + " return {payload: {written: " + WRITES + "}};";
      case "over" ->
          "const l = flowLog('big'), pad = 'x'.repeat(" + (2 * ScriptFlowLogs.MAX_GIVEN_CHARS) + ");"
              + " let refused = 0, name = null;"
              + " for (let i = 0; i < " + WRITES + "; i++) {"
              + "   try { l.write({ pad: pad }); } catch (e) { refused++; name = e.name; } }"
              + " return {payload: {refused: refused, name: name}};";
      default -> throw new IllegalArgumentException(mode);
    };
  }

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    String mode = args[0];
    int n = Integer.parseInt(args[1]);
    Map<String, Object> config =
        Map.of(
            "code", code(mode), "flowLogs", List.of("big"), "timeoutMillis", JsTestLimits.GENEROUS_MILLIS);
    List<NodeHarness> hs = new ArrayList<>();
    try {
      for (int i = 0; i < n; i++) {
        hs.add(NodeHarness.of(JsFunction.class).config(config).serverMemory().start());
      }
      var payload = Json.MAPPER.createObjectNode();
      payload.put("text", TransformSmallHeapMain.lines((int) (MESSAGE_MIB * Sizes.MIB), true));
      List<String> said = new ArrayList<>();
      List<Thread> ts = new ArrayList<>();
      for (NodeHarness h : hs) {
        Thread t =
            new Thread(
                () -> {
                  String r = JsStoresSmallHeapMain.answer(h, payload);
                  if (r.startsWith("result: ")) r += " written " + h.flowLog("big").size();
                  synchronized (said) {
                    said.add(r);
                  }
                });
        t.start();
        ts.add(t);
      }
      for (Thread t : ts) t.join();
      said.forEach(System.out::println);
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    } finally {
      for (NodeHarness h : hs) h.close();
    }
  }

}
