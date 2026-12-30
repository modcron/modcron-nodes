// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.math.BigDecimal;
import tools.jackson.databind.JsonNode;

/**
 * Which numbers may become numbers. One outside a 64-bit float's range has a short spelling and an
 * exact decimal that addition or subtraction writes out digit by digit: hundreds of millions of
 * them, on a thread no time limit can stop.
 */
final class NumberText {

  private NumberText() {}

  /**
   * Whether a 64-bit float can hold the number: not as infinity, and as zero only when it is written
   * as zero.
   *
   * @param number a number in JSON's spelling
   */
  static boolean fitsDouble(String number) {
    double d = Double.parseDouble(number);
    if (Double.isInfinite(d)) return false;
    if (d != 0) return true;
    for (int i = 0; i < number.length(); i++) {
      char c = number.charAt(i);
      if (c == 'e' || c == 'E') break;
      if (c >= '1' && c <= '9') return false;
    }
    return true;
  }

  /**
   * The number as a decimal that is safe to add and subtract, or null when it has none: infinity,
   * not-a-number, or a decimal outside a 64-bit float's range. Whole numbers are taken as they are:
   * their digits are already held.
   */
  static BigDecimal forArithmetic(JsonNode n) {
    if ((n.isDouble() || n.isFloat()) && !Double.isFinite(n.doubleValue())) return null;
    BigDecimal d = n.decimalValue();
    if (n.isIntegralNumber()) return d;
    // a zero can carry an exponent that addition cannot take
    if (d.signum() == 0) return BigDecimal.ZERO;
    long exponent = (long) d.precision() - d.scale() - 1;
    return exponent >= -324 && exponent <= 308 ? d : null;
  }
}
