// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.testing.ServerJvm;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Run in a JVM of its own with the smallest server's heap and collector by {@link
 * JsFunctionSmallHeapTest}, on the smallest server's shares. It prints the collector ({@code
 * collector: <names>}), then one line for each message: {@code result: <what>} or {@code refused:
 * <words>}.
 *
 * <p>{@code <text|ascii|json> <MiB> [n]}: {@code n} JS Functions (default 1), each given at once a
 * message whose {@code payload.text} is that size in UTF-8: lines ({@code text}: one character
 * outside Latin-1 a line, so Java holds it at 2 bytes a character; {@code ascii}: plain ASCII), or
 * ({@code json}) a list of small records {@code [{"i":1,"v":"ab"},…]}. The script sets {@code
 * payload.n} to the text's (or list's) length and returns the message.
 */
public final class JsFunctionSmallHeapMain {
  private JsFunctionSmallHeapMain() {}

  static final String CODE = "message.payload.n = message.payload.text.length; return message;";

  public static void main(String[] args) throws Exception {
    ServerJvm.requireImageCollector();
    List<String> gcs = new ArrayList<>();
    for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) gcs.add(b.getName());
    System.out.println("collector: " + String.join(", ", gcs));
    String mode = args[0];
    if (!List.of("text", "ascii", "json").contains(mode)) throw new IllegalArgumentException(mode);
    double mib = Double.parseDouble(args[1]);
    int n = args.length > 2 ? Integer.parseInt(args[2]) : 1;
    Map<String, Object> config =
        Map.of("code", CODE, "timeoutMillis", JsTestLimits.GENEROUS_MILLIS);
    try {
      int size = (int) (mib * Sizes.MIB);
      var payload = Json.MAPPER.createObjectNode();
      if (mode.equals("json")) payload.set("text", Json.MAPPER.readTree(TransformSmallHeapMain.json(size)));
      else payload.put("text", TransformSmallHeapMain.lines(size, mode.equals("ascii")));
      TransformSmallHeapMain.many(
          JsFunction.class, config, n, h -> h.send(h.message("{}").withPayload(payload)));
    } catch (OutOfMemoryError e) {
      System.out.println("out of memory");
    }
  }
}
