// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.lang.management.ManagementFactory;
import java.util.List;
import tools.jackson.databind.JsonNode;

/**
 * Run in a JVM of its own (Serial) by {@link JsReturnedEstimateTest}: for each shape of returned
 * JSON it measures what reading it and the engine's two copies of it really hold, with the text,
 * and prints {@code <shape> measured <bytes> asked <bytes>}, what JS Function asks for it.
 */
public final class JsReturnedEstimateMain {
  private JsReturnedEstimateMain() {}

  static Object keep;

  /** Live heap after a full collection, the least of three readings. */
  static long live() {
    long best = Long.MAX_VALUE;
    for (int i = 0; i < 3; i++) {
      System.gc();
      best = Math.min(best, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
    }
    return best;
  }

  /** Records of two texts of about 80 characters a record in all. */
  static String records(int n) {
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; i < n; i++) {
      b.append(i == 0 ? "" : ",")
          .append("{\"id\":\"rec-")
          .append(String.format("%08d", i))
          .append("\",\"text\":\"lorem ipsum dolor sit amet consectetur adipiscing ")
          .append(i % 1000)
          .append("\"}");
    }
    return b.append(']').toString();
  }

  /** Records of numbers, a true, a list of three numbers and an object of one number. */
  static String numbers(int n) {
    StringBuilder b = new StringBuilder("[");
    for (int i = 0; i < n; i++) {
      b.append(i == 0 ? "" : ",")
          .append("{\"a\":")
          .append(i)
          .append(",\"b\":")
          .append(i * 0.5)
          .append(",\"c\":true,\"d\":[")
          .append(i)
          .append(',')
          .append(i + 1)
          .append(',')
          .append(i + 2)
          .append("],\"e\":{\"f\":")
          .append(-i)
          .append("}}");
    }
    return b.append(']').toString();
  }

  static String shape(String name) {
    return switch (name) {
      case "records" -> records(51_600);
      case "tiny" -> TransformSmallHeapMain.json(4 << 20);
      case "numbers" -> numbers(40_000);
      default -> throw new IllegalArgumentException(name);
    };
  }

  public static void main(String[] args) {
    for (String name : args) {
      String json = shape(name);
      long before = live();
      JsonNode value = Json.MAPPER.readTree(json);
      // the engine's copies of the result share its texts and numbers, as deep copies do
      keep = List.of(value, value.deepCopy(), value.deepCopy());
      long measured = live() - before + LargeText.held(json.length(), LargeText.wide(json));
      long asked = JsFunction.held(new JsFunction.Returned(json, List.of(), json.length(), 0));
      keep = null;
      System.out.println(name + " measured " + measured + " asked " + asked);
    }
  }
}
