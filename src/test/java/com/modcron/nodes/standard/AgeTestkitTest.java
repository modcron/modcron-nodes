// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Stream;
import java.util.zip.InflaterInputStream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The age format against the official test vectors (C2SP CCTV, {@code age/testdata}; see the
 * README beside them): each file decrypts as its {@code expect} says, the plaintext released
 * before a failure is exactly what the vector says, and a failure is of the right kind.
 */
class AgeTestkitTest {
  static final String FOLDER = "age-testkit/";

  record Vector(
      int number,
      String name,
      String expect,
      String payloadSha256,
      List<String> identities,
      List<String> passphrases,
      byte[] file) {
    /** A neutral label for test names: its number in the index and the outcome expected. */
    @Override
    public String toString() {
      String outcome =
          switch (expect) {
            case "success" -> "decrypts";
            case "no match" -> "refused, another key";
            case "HMAC failure" -> "refused, header MAC";
            case "header failure" -> "refused, header";
            case "payload failure" -> "refused, payload";
            case "armor failure" -> "refused, armor";
            default -> expect;
          };
      return "vector " + number + ": " + outcome;
    }
  }

  static Stream<Vector> vectors() throws Exception {
    String index = new String(resource("INDEX").readAllBytes(), StandardCharsets.US_ASCII);
    List<String> names = index.lines().filter(l -> !l.isBlank()).toList();
    return java.util.stream.IntStream.range(0, names.size()).mapToObj(i -> load(i + 1, names.get(i)));
  }

  static InputStream resource(String name) {
    InputStream in = AgeTestkitTest.class.getResourceAsStream(FOLDER + name);
    if (in == null) throw new AssertionError("missing test vector " + name);
    return in;
  }

  static Vector load(int number, String name) {
    try {
      byte[] all = resource(name).readAllBytes();
      int split = 0;
      while (!(all[split] == '\n' && all[split + 1] == '\n')) split++;
      String head = new String(all, 0, split, StandardCharsets.UTF_8);
      byte[] file = java.util.Arrays.copyOfRange(all, split + 2, all.length);
      String expect = null, payload = null;
      boolean zlib = false;
      List<String> ids = new ArrayList<>(), pass = new ArrayList<>();
      for (String l : head.lines().toList()) {
        int c = l.indexOf(": ");
        String k = l.substring(0, c), v = l.substring(c + 2);
        switch (k) {
          case "expect" -> expect = v;
          case "payload" -> payload = v;
          case "identity" -> ids.add(v);
          case "passphrase" -> pass.add(v);
          case "compressed" -> zlib = v.equals("zlib");
          default -> {}
        }
      }
      if (zlib) file = new InflaterInputStream(new ByteArrayInputStream(file)).readAllBytes();
      return new Vector(number, name, expect, payload, ids, pass, file);
    } catch (Exception e) {
      throw new AssertionError("vector " + number, e);
    }
  }

  static final Age.Memory NO_COUNT = bytes -> () -> {};

  static List<Age.Identity> identities(Vector v) throws Exception {
    List<Age.Identity> out = new ArrayList<>();
    for (String i : v.identities()) out.add(new Age.X25519Identity(Age.parseSecretKey(i, "The identity")));
    for (String p : v.passphrases())
      out.add(new Age.ScryptIdentity(p.getBytes(StandardCharsets.UTF_8), 20, NO_COUNT));
    return out;
  }

  /** Named by number and outcome; the vectors' own file names stay in the files (see INDEX). */
  @ParameterizedTest(name = "{0}")
  @MethodSource("vectors")
  void eachVectorEndsAsItsExpectSays(Vector v) throws Exception {
    ByteArrayOutputStream released = new ByteArrayOutputStream();
    Age.Failed failed = null;
    try (InputStream plain = Age.decrypt(new ByteArrayInputStream(v.file()), identities(v))) {
      byte[] buf = new byte[1000];
      for (int n; (n = plain.read(buf)) >= 0; ) released.write(buf, 0, n);
    } catch (Age.Failed e) {
      failed = e;
    }
    String said = failed == null ? "success" : failed.kind + ": " + failed.getMessage();
    switch (v.expect()) {
      case "success" -> assertThat(said).as(v.toString()).isEqualTo("success");
      case "no match" -> assertThat(failed).as(said).isNotNull().extracting(f -> f.kind).isEqualTo(Age.Kind.NO_MATCH);
      case "HMAC failure" -> assertThat(failed).as(said).isNotNull().extracting(f -> f.kind).isEqualTo(Age.Kind.CHANGED);
      case "header failure", "armor failure" ->
          assertThat(failed).as(said).isNotNull().extracting(f -> f.kind).isNotEqualTo(Age.Kind.NO_MATCH);
      case "payload failure" ->
          assertThat(failed).as(said).isNotNull().extracting(f -> f.kind).isIn(Age.Kind.CHANGED, Age.Kind.CUT_SHORT);
      default -> throw new AssertionError("unknown expect " + v.expect());
    }
    if (failed != null) assertThat(failed.getMessage()).as(v.toString()).isNotBlank().doesNotContain("null");
    if (v.payloadSha256() != null && (failed == null || v.expect().equals("payload failure")))
      assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(released.toByteArray())))
          .as(v + ": what was released")
          .isEqualTo(v.payloadSha256());
  }
}
