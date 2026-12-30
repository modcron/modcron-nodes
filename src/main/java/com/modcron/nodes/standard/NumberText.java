// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Logger;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import tools.jackson.databind.JsonNode;

/**
 * Which numbers may become numbers. One past a 64-bit float's range has a short spelling and an
 * exact decimal that addition or subtraction writes out digit by digit: hundreds of millions of
 * them, on a thread no time limit can stop. The same holds for one far too small, which counts as
 * zero, as JSON readers commonly take it.
 */
final class NumberText {

  private static final int SHOWN = 40;

  private NumberText() {}

  /**
   * Whether a 64-bit float can hold the number other than as infinity.
   *
   * @param number a number in JSON's spelling
   */
  static boolean fitsDouble(String number) {
    return !Double.isInfinite(Double.parseDouble(number));
  }

  /**
   * A node's limit on that log line, so a feed with such a number in every message does not flood
   * the log: at most one a minute, the next one counting the numbers left out. Each node holds its
   * own.
   */
  static final class KeptLog {
    private static final Duration EVERY = Duration.ofMinutes(1);

    private Instant written;
    private long unlogged;

    /**
     * @param now the host's clock
     * @param count the numbers one message kept as text, at least 1
     */
    void note(Logger log, Instant now, long count, String first) {
      String line;
      synchronized (this) {
        if (written != null && !now.isBefore(written) && now.isBefore(written.plus(EVERY))) {
          unlogged += count;
          return;
        }
        line =
            keptAsText(count, first)
                + (unlogged == 0
                    ? ""
                    : " (and " + Sizes.count(unlogged) + " more since the last line)");
        written = now;
        unlogged = 0;
      }
      log.warn(line);
    }
  }

  /**
   * The log line for numbers kept as text; {@link KeptLog} limits how often it is written.
   *
   * @param first the first of them, shortened here: it may be as long as the message
   */
  static String keptAsText(long count, String first) {
    return "Kept as text, too large for a decimal value: "
        + (count == 1 ? "1 number, " : Sizes.count(count) + " numbers, the first ")
        + (first.length() <= SHOWN ? first : first.substring(0, SHOWN) + "...");
  }

  /**
   * The number as a decimal that is safe to add and subtract, or null when it has none: infinity,
   * not-a-number, or a decimal past a 64-bit float's range. A decimal too small for one is zero.
   * Whole numbers are taken as they are: their digits are already held.
   */
  static BigDecimal forArithmetic(JsonNode n) {
    if ((n.isDouble() || n.isFloat()) && !Double.isFinite(n.doubleValue())) return null;
    BigDecimal d = n.decimalValue();
    if (n.isIntegralNumber()) return d;
    // a zero can carry an exponent that addition cannot take
    if (d.signum() == 0) return BigDecimal.ZERO;
    long exponent = (long) d.precision() - d.scale() - 1;
    if (exponent < -324) return BigDecimal.ZERO;
    return exponent <= 308 ? d : null;
  }
}
