// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeError;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.interfaces.ECKey;
import java.security.interfaces.RSAKey;
import java.time.Instant;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * JSON Web Signature in its compact form (RFC 7515) as a JSON Web Token (RFC 7519), with the JDK
 * only. The algorithm is always the node's, never the token's.
 */
final class Jws {
  private Jws() {}

  /** The algorithms: HMAC with a shared secret, RSASSA-PKCS1-v1_5 and ECDSA P-256 with a key. */
  enum Alg {
    HS256("HmacSHA256"),
    HS384("HmacSHA384"),
    HS512("HmacSHA512"),
    RS256("SHA256withRSA"),
    ES256("SHA256withECDSAinP1363Format");

    final String jdk;

    Alg(String jdk) {
      this.jdk = jdk;
    }

    /** The shortest shared secret RFC 7518 section 3.2 allows: as long as the hash output. */
    int minSecretBytes() {
      return switch (this) {
        case HS256 -> 32;
        case HS384 -> 48;
        case HS512 -> 64;
        default -> 0;
      };
    }

    boolean shared() {
      return name().startsWith("HS");
    }

    static Alg of(String name) throws NodeError {
      for (Alg a : values()) {
        if (a.name().equals(name)) {
          return a;
        }
      }
      throw new NodeError("Unknown token algorithm: " + name);
    }
  }

  static final int DEFAULT_MAX_TOKEN_SIZE = 8192;
  static final int DEFAULT_LEEWAY_SECONDS = 60;

  private static final Base64.Encoder B64 = Base64.getUrlEncoder().withoutPadding();

  /** The compact token for these claims, signed with the key the service holds. */
  static String sign(Alg alg, ObjectNode claims, SecretKey key) throws NodeError {
    String header = "{\"alg\":\"" + alg.name() + "\",\"typ\":\"JWT\"}";
    String input;
    try {
      input =
          B64.encodeToString(header.getBytes(StandardCharsets.UTF_8))
              + "."
              + B64.encodeToString(Json.MAPPER.writeValueAsBytes(claims));
    } catch (JacksonException e) {
      throw new NodeError("The claims cannot be written as JSON: " + e.getOriginalMessage());
    }
    byte[] sig = signature(alg, input.getBytes(StandardCharsets.US_ASCII), key);
    return input + "." + B64.encodeToString(sig);
  }

  /** The signature over the input (the JWS signing input), in the form a token carries it. */
  static byte[] signature(Alg alg, byte[] input, SecretKey key) throws NodeError {
    try {
      if (alg.shared()) {
        return mac(alg.jdk, secretFor(alg, key), input);
      }
      PrivateKey k = key.privateKey();
      checkKeyFits(alg, k);
      Signature s = Signature.getInstance(alg.jdk);
      s.initSign(k);
      s.update(input);
      return s.sign();
    } catch (GeneralSecurityException e) {
      throw new NodeError("The key cannot sign with " + alg.name());
    }
  }

  /**
   * The claims of a token that has the node's algorithm, a good signature and is valid now.
   *
   * @throws NodeError saying in words what is wrong; the token and the key are never in it
   */
  static ObjectNode verify(
      String token,
      Alg alg,
      SecretKey key,
      Instant now,
      int leewaySeconds,
      String issuer,
      String audience,
      int maxTokenSize)
      throws NodeError {
    // The size limit comes before anything is parsed.
    int size = token.length() > maxTokenSize ? token.length() : utf8Length(token);
    if (size > maxTokenSize) {
      throw new NodeError(
          "The token is larger than Max token size ("
              + maxTokenSize
              + " bytes) and was not read: it has "
              + size
              + " bytes");
    }
    String[] parts = token.split("\\.", -1);
    if (parts.length == 5) {
      throw new NodeError("The token is an encrypted token (JWE), which this node does not read");
    }
    if (parts.length != 3) {
      throw new NodeError(
          "The text is not a signed token: it needs three parts separated by dots (header,"
              + " claims, signature), and it has "
              + parts.length);
    }
    for (String part : parts) {
      if (!part.matches("[A-Za-z0-9_-]*")) {
        throw new NodeError(
            "The token has characters that are not base64url (letters, digits, - and _)");
      }
    }
    JsonNode header = json(parts[0], "header");
    if (!header.isObject()) {
      throw new NodeError("The token's header is not a JSON object");
    }
    JsonNode algNode = header.get("alg");
    if (algNode == null || !algNode.isString()) {
      throw new NodeError("The token's header names no algorithm (alg)");
    }
    String named = algNode.asString();
    if (named.equalsIgnoreCase("none")) {
      throw new NodeError(
          "The token is unsigned (its header says alg none), which is never accepted");
    }
    if (!named.equals(alg.name())) {
      throw new NodeError(
          "The token's header names the algorithm "
              + shown(named)
              + ", but this node accepts only "
              + alg.name());
    }
    if (header.has("crit")) {
      throw new NodeError(
          "The token's header lists critical extensions (crit), which this node does not support");
    }
    byte[] sig;
    try {
      sig = Base64.getUrlDecoder().decode(parts[2]);
    } catch (IllegalArgumentException e) {
      throw new NodeError("The token's signature is not valid base64url");
    }
    byte[] input = (parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII);
    if (!signatureMatches(alg, input, sig, key)) {
      throw new NodeError("The token's signature does not match: it was not signed with this key");
    }
    // Only a token with a good signature is read further.
    JsonNode claims = json(parts[1], "claims");
    if (!(claims instanceof ObjectNode object)) {
      throw new NodeError("The token's claims are not a JSON object");
    }
    checkTimes(object, now, leewaySeconds);
    if (issuer != null && !issuer.isEmpty()) {
      JsonNode iss = object.get("iss");
      if (iss == null || !iss.isString() || !iss.asString().equals(issuer)) {
        throw new NodeError("The token's issuer (iss) is not the expected one: " + issuerText(iss));
      }
    }
    if (audience != null && !audience.isEmpty() && !hasAudience(object.get("aud"), audience)) {
      throw new NodeError("The token's audience (aud) does not include the expected one");
    }
    return object;
  }

  private static boolean signatureMatches(Alg alg, byte[] input, byte[] sig, SecretKey key)
      throws NodeError {
    try {
      if (alg.shared()) {
        // Constant time.
        return MessageDigest.isEqual(mac(alg.jdk, secretFor(alg, key), input), sig);
      }
      PublicKey k = key.publicKey();
      checkKeyFits(alg, k);
      if (alg == Alg.ES256 && sig.length != 64) {
        return false;
      }
      Signature s = Signature.getInstance(alg.jdk);
      s.initVerify(k);
      s.update(input);
      return s.verify(sig);
    } catch (GeneralSecurityException e) {
      return false;
    }
  }

  private static void checkTimes(ObjectNode claims, Instant now, int leewaySeconds)
      throws NodeError {
    double nowSeconds = now.toEpochMilli() / 1000.0;
    JsonNode exp = claims.get("exp");
    if (exp != null) {
      if (!exp.isNumber()) {
        throw new NodeError("The token's expiry (exp) is not a number");
      }
      if (nowSeconds - leewaySeconds >= exp.asDouble()) {
        throw new NodeError(
            "The token has expired: it was valid until "
                + time(exp)
                + " (leeway "
                + leewaySeconds
                + " s)");
      }
    }
    JsonNode nbf = claims.get("nbf");
    if (nbf != null) {
      if (!nbf.isNumber()) {
        throw new NodeError("The token's not-before time (nbf) is not a number");
      }
      if (nowSeconds + leewaySeconds < nbf.asDouble()) {
        throw new NodeError(
            "The token is not valid yet: it is valid from "
                + time(nbf)
                + " (leeway "
                + leewaySeconds
                + " s)");
      }
    }
  }

  private static boolean hasAudience(JsonNode aud, String expected) {
    if (aud == null) {
      return false;
    }
    if (aud.isString()) {
      return aud.asString().equals(expected);
    }
    if (aud.isArray()) {
      for (JsonNode a : aud) {
        if (a.isString() && a.asString().equals(expected)) {
          return true;
        }
      }
    }
    return false;
  }

  private static String issuerText(JsonNode iss) {
    return iss == null || !iss.isString() ? "it has none" : "it is " + shown(iss.asString());
  }

  private static String time(JsonNode seconds) {
    double s = seconds.asDouble();
    if (Double.isNaN(s) || Math.abs(s) > 1e11) {
      return String.valueOf(s);
    }
    return Instant.ofEpochSecond((long) s).toString();
  }

  /** Something from a token, cut and cleaned to go into a refusal. */
  private static String shown(String text) {
    StringBuilder b = new StringBuilder("'");
    text.codePoints()
        .limit(40)
        .forEach(c -> b.append(Character.isISOControl(c) ? '?' : new String(Character.toChars(c))));
    if (text.codePointCount(0, text.length()) > 40) {
      b.append('…');
    }
    return b.append('\'').toString();
  }

  private static JsonNode json(String part, String what) throws NodeError {
    try {
      return Json.MAPPER.readTree(Base64.getUrlDecoder().decode(part));
    } catch (IllegalArgumentException | JacksonException e) {
      throw new NodeError("The token's " + what + " is not valid base64url JSON");
    }
  }

  private static int utf8Length(String s) {
    return s.getBytes(StandardCharsets.UTF_8).length;
  }

  static byte[] mac(String jdk, byte[] secret, byte[] input) throws GeneralSecurityException {
    Mac mac = Mac.getInstance(jdk);
    mac.init(new SecretKeySpec(secret, jdk));
    return mac.doFinal(input);
  }

  private static byte[] secretFor(Alg alg, SecretKey key) throws NodeError {
    byte[] secret = key.sharedSecret();
    if (secret.length < alg.minSecretBytes()) {
      throw new NodeError(
          alg.name()
              + " needs a secret of at least "
              + alg.minSecretBytes()
              + " bytes (RFC 7518); the Secret key has "
              + secret.length);
    }
    return secret;
  }

  private static void checkKeyFits(Alg alg, java.security.Key k) throws NodeError {
    boolean fits =
        switch (alg) {
          case RS256 -> k instanceof RSAKey rsa && rsa.getModulus().bitLength() >= 2048;
          case ES256 -> k instanceof ECKey ec && isP256(ec);
          default -> true;
        };
    if (!fits) {
      throw new NodeError(
          alg == Alg.RS256
              ? "RS256 needs an RSA key of at least 2048 bits, and the Secret key holds "
                  + describe(k)
              : "ES256 needs an EC key on the P-256 curve, and the Secret key holds "
                  + describe(k));
    }
  }

  private static final java.math.BigInteger P256_ORDER =
      new java.math.BigInteger(
          "ffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551", 16);

  /** True for the curve P-256 itself, not just any curve of that size. */
  private static boolean isP256(ECKey ec) {
    return ec.getParams().getOrder().equals(P256_ORDER)
        && ec.getParams().getCurve().getField().getFieldSize() == 256;
  }

  /** What a key is, for a refusal: its kind and size, never its value. */
  private static String describe(java.security.Key k) {
    if (k instanceof RSAKey rsa) {
      return "a " + rsa.getModulus().bitLength() + "-bit RSA key";
    }
    if (k instanceof ECKey ec) {
      return isP256(ec) ? "an EC key" : "an EC key on another curve than P-256";
    }
    return "a key of another kind";
  }

  /** The token algorithms, as the form lists them. */
  static final java.util.List<String> NAMES =
      java.util.Arrays.stream(Alg.values()).map(Enum::name).toList();
}
