// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "hash",
    name = "Hash",
    category = "logic",
    icon = "hash",
    simulateSafe = true,
    description =
        """
        Hashes, signs and checks, in four operations: hash, hmac, jwt-sign and jwt-verify. The \
        key of hmac and the tokens comes from a Secret key service, so it is never in the \
        flow.

        ## What it does

        Operations:

        - hash: a digest of text or of an attachment; SHA-256, SHA-384, SHA-512, and SHA-1 and \
        MD5 for checksums only.
        - hmac: a keyed digest; with 'Compare with' it is a constant-time check that gives \
        `{valid: true|false}`.
        - jwt-sign: a signed JSON Web Token from the claims; HS256, HS384, HS512, RS256, ES256.
        - jwt-verify: checks a token and gives its claims.

        The token algorithm is the node's setting, never the token's; a token that names \
        another algorithm, or none, is refused.

        ## Errors

        These leave by the error output, with the message unchanged and the reason in words:

        - the input is missing or is not text;
        - the attachment is missing;
        - the text cannot be written in the chosen encoding;
        - the Secret key is missing, empty or of the wrong kind for the operation;
        - for jwt-verify: the token is larger than Max token size, is not a signed token, \
        names another algorithm or none, has a signature that does not match, has expired, is \
        not valid yet, or has another issuer or audience.

        A comparison that fails is not an error: it gives `{valid: false}`.

        ## Good to know

        No secret is ever in an error, a log or a preview.

        It is safe to simulate.""")
public class Hash implements ProcessNode<Hash.Config> {

  static final String HASH_ONLY = "operation=hash|hmac";
  static final String JWT_ONLY = "operation=jwt-sign|jwt-verify";

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              required = true,
              defaultValue = "\"hash\"",
              options = {"hash", "hmac", "jwt-sign", "jwt-verify"},
              help =
                  "What to do.\n\n"
                  + "- hash: a digest of text or of an attachment.\n"
                  + "- hmac: a keyed digest, with the key from a Secret key service; "
                  + "with 'Compare with' it checks a given value instead.\n"
                  + "- jwt-sign: makes a signed JSON Web Token from the claims "
                  + "object at Property.\n"
                  + "- jwt-verify: checks the token at Property and gives its claims.")
          String operation,
      @Field(
              label = "Algorithm",
              kind = FieldKind.SELECT,
              options = {"SHA-256", "SHA-384", "SHA-512", "SHA-1", "MD5"},
              defaultValue = "\"SHA-256\"",
              showWhen = HASH_ONLY,
              help =
                  "The digest. SHA-256 is the default. SHA-1 and MD5 are broken as security"
                      + " functions: use them for checksums only, to match something that already"
                      + " uses them.")
          String hashAlgorithm,
      @Field(
              label = "Token algorithm",
              kind = FieldKind.SELECT,
              options = {"HS256", "HS384", "HS512", "RS256", "ES256"},
              defaultValue = "\"HS256\"",
              showWhen = JWT_ONLY,
              help =
                  "The algorithm of the token.\n\n"
                  + "- HS256, HS384 and HS512 use a shared secret (kind text or "
                  + "base64 in the Secret key).\n"
                  + "- RS256 (RSA) and ES256 (ECDSA on P-256) use a PEM key: a "
                  + "private key to sign, a public key to check.\n\n"
                  + "When checking, the token's own header is never trusted for "
                  + "this: a token that names another algorithm, or none, is refused.")
          String jwtAlgorithm,
      @Field(
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the input is. A path such as payload.token.\n\n"
                  + "- hash and hmac: the text to hash (not used when an attachment "
                  + "name is set).\n"
                  + "- jwt-sign: the claims, an object.\n"
                  + "- jwt-verify: the token, a text.")
          String property,
      @Field(
              label = "Attachment",
              kind = FieldKind.TEXT,
              showWhen = HASH_ONLY,
              help =
                  "The name of an attachment to hash instead of text. Leave empty to hash the text"
                      + " at Property.")
          String attachmentName,
      @Field(
              label = "Encoding",
              kind = FieldKind.TEXT,
              options = {"UTF-8", "ISO-8859-1", "Windows-1252", "UTF-16BE", "UTF-16LE"},
              defaultValue = "\"UTF-8\"",
              showWhen = HASH_ONLY,
              help =
                  "How the text at Property is turned into bytes before it is hashed. The names"
                      + " offered are common ones: any other character set name Java knows"
                      + " (such as UTF-32) works too. Not used for an attachment, whose bytes are"
                      + " taken as they are. A character that the encoding cannot write is an"
                      + " error.")
          String encoding,
      @Field(
              label = "Output",
              kind = FieldKind.SELECT,
              options = {"hex", "base64"},
              defaultValue = "\"hex\"",
              showWhen = HASH_ONLY,
              help =
                  "How the digest is written: hex (lower case, the default) or base64 (standard"
                      + " alphabet, with padding). 'Compare with' is read in the same form.")
          String output,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the result is written: the digest or the token as text, {valid: ...} for a"
                      + " comparison, the claims object for jwt-verify. Only payload, tags and"
                      + " priority can be written.")
          String resultPath,
      @Field(
              label = "Secret key",
              kind = FieldKind.SERVICE,
              serviceType = "secret-key",
              showWhen = "operation!=hash",
              help =
                  "The Secret key service that holds the key. The key is never in the flow, and"
                      + " never shown. Needed by every operation but hash.")
          String secretKey,
      @Field(
              label = "Compare with",
              kind = FieldKind.PATH,
              showWhen = "operation=hmac",
              help =
                  "Where a given digest is, in the form of Output. When set, hmac "
                  + "does not give the digest but checks it: the result is {valid: "
                  + "true} or {valid: false}, and the comparison takes the same time "
                  + "whatever the values.\n\n"
                  + "A value that is not valid hex or base64 is {valid: false}. "
                  + "Leave empty to get the digest.")
          String compareWith,
      @Field(
              label = "Issuer (iss)",
              kind = FieldKind.TEXT,
              showWhen = JWT_ONLY,
              help =
                  "jwt-sign: written as the claim iss. jwt-verify: the token must have this iss."
                      + " Leave empty for none.")
          String issuer,
      @Field(
              label = "Audience (aud)",
              kind = FieldKind.TEXT,
              showWhen = JWT_ONLY,
              help =
                  "jwt-sign: written as the claim aud. jwt-verify: the token's aud (a text or a"
                      + " list) must include this. Leave empty for none.")
          String audience,
      @Field(
              label = "Valid for (s)",
              kind = FieldKind.NUMBER,
              showWhen = "operation=jwt-sign",
              help =
                  "Seconds from now until the token expires: written as the claim exp, replacing"
                      + " an exp in the claims. Leave empty to leave exp as the claims have it.")
          Integer validForSeconds,
      @Field(
              label = "Add issued-at (iat)",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              showWhen = "operation=jwt-sign",
              help = "On: the claim iat is set to now (seconds), replacing an iat in the claims.")
          Boolean addIssuedAt,
      @Field(
              label = "Leeway (s)",
              kind = FieldKind.NUMBER,
              defaultValue = "60",
              showWhen = "operation=jwt-verify",
              help =
                  "Seconds of clock difference allowed when checking exp and nbf: a token is still"
                      + " good this long after exp, and good this long before nbf. 0 for none."
                      + " Default 60.")
          Integer leewaySeconds,
      @Field(
              label = "Max token size",
              kind = FieldKind.NUMBER,
              defaultValue = "8192",
              showWhen = "operation=jwt-verify",
              help =
                  "The largest token in bytes. A larger token is refused before it is read. Default"
                      + " 8192 (8 KiB); at most 1048576.")
          Integer maxTokenSize) {}

  static final Set<String> OPERATIONS = Set.of("hash", "hmac", "jwt-sign", "jwt-verify");
  static final int MAX_TOKEN_SIZE_LIMIT = 1_048_576;

  private static final Map<String, String> DIGESTS =
      Map.of(
          "SHA-256", "SHA-256",
          "SHA-384", "SHA-384",
          "SHA-512", "SHA-512",
          "SHA-1", "SHA-1",
          "MD5", "MD5");
  private static final Map<String, String> MACS =
      Map.of(
          "SHA-256", "HmacSHA256",
          "SHA-384", "HmacSHA384",
          "SHA-512", "HmacSHA512",
          "SHA-1", "HmacSHA1",
          "MD5", "HmacMD5");

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String op = c.operation() == null || c.operation().isBlank() ? "hash" : c.operation();
    if (!OPERATIONS.contains(op)) {
      throw new NodeError("Unknown operation: " + op);
    }
    String property = blank(c.property()) ? "payload" : c.property();
    String resultPath = blank(c.resultPath()) ? "payload" : c.resultPath();
    JsonNode result =
        switch (op) {
          case "hash" -> digest(in, c, property);
          case "hmac" -> hmac(in, c, property, SecretKey.of(host, c.secretKey()));
          case "jwt-sign" -> jwtSign(in, c, property, SecretKey.of(host, c.secretKey()), host);
          default -> jwtVerify(in, c, property, SecretKey.of(host, c.secretKey()), host);
        };
    try {
      return Outputs.to("out", Path.parse(resultPath).write(in, result));
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the result to " + resultPath + ": " + e.getMessage(), e);
    }
  }

  // ---- hash and HMAC

  private static JsonNode digest(Message in, Config c, String property) throws NodeError {
    Signatures.Data input = input(in, c, property);
    String name = DIGESTS.get(algorithm(c));
    MessageDigest d;
    try {
      d = MessageDigest.getInstance(name);
    } catch (GeneralSecurityException e) {
      throw new NodeError("This server cannot compute " + name);
    }
    feed(input, d::update, in, c, property);
    return text(encode(d.digest(), c));
  }

  /** What takes the input's bytes a piece at a time: a digest or a MAC. */
  private interface Sink {
    void update(byte[] b, int off, int len);
  }

  /** Feeds the input to a digest or MAC; a text the encoding cannot hold is refused in words. */
  private static void feed(Signatures.Data input, Sink sink, Message in, Config c, String property) throws NodeError {
    try {
      input.writeTo(
          new java.io.OutputStream() {
            @Override
            public void write(int b) {
              sink.update(new byte[] {(byte) b}, 0, 1);
            }

            @Override
            public void write(byte[] b, int off, int len) {
              sink.update(b, off, len);
            }
          });
    } catch (CharacterCodingException e) {
      throw new NodeError("The text at " + property + " cannot be written in " + encodingName(c));
    } catch (java.io.IOException e) {
      throw new NodeError("The text at " + property + " could not be read: " + Why.of(e), e);
    }
  }

  private static JsonNode hmac(Message in, Config c, String property, SecretKey key)
      throws NodeError {
    Signatures.Data input = input(in, c, property);
    String name = MACS.get(algorithm(c));
    Mac m;
    try {
      m = Mac.getInstance(name);
      m.init(new SecretKeySpec(key.sharedSecret(), name));
    } catch (GeneralSecurityException e) {
      throw new NodeError("This server cannot compute " + name + " with this key");
    }
    feed(input, m::update, in, c, property);
    byte[] mac = m.doFinal();
    if (blank(c.compareWith())) {
      return text(encode(mac, c));
    }
    JsonNode given = Path.parse(c.compareWith()).read(in);
    if (given == null || given.isNull()) {
      throw new NodeError("There is no value to compare with at " + c.compareWith());
    }
    if (!given.isString()) {
      throw new NodeError("The value to compare with at " + c.compareWith() + " is not text");
    }
    byte[] expected = decode(given.asString().strip(), c);
    // MessageDigest.isEqual takes the same time whatever the bytes are.
    boolean valid = expected != null && MessageDigest.isEqual(mac, expected);
    return JsonNodeFactory.instance.objectNode().put("valid", valid);
  }

  private static String algorithm(Config c) throws NodeError {
    String a = blank(c.hashAlgorithm()) ? "SHA-256" : c.hashAlgorithm();
    if (!DIGESTS.containsKey(a)) {
      throw new NodeError("Unknown algorithm: " + a);
    }
    return a;
  }

  /**
   * The bytes hashed: an attachment's, or a text's in the encoding, turned into bytes a piece at a
   * time as they are hashed, so no copy of the text is made.
   */
  private static Signatures.Data input(Message in, Config c, String property) throws NodeError {
    if (!blank(c.attachmentName())) {
      Attachment a = in.attachments().get(c.attachmentName());
      if (a == null) {
        throw new NodeError("The message has no attachment named " + c.attachmentName());
      }
      return Signatures.Data.of(a.bytesDoNotModify());
    }
    JsonNode value = Path.parse(property).read(in);
    if (value == null || value.isNull()) {
      throw new NodeError("There is no value at " + property);
    }
    if (!value.isString()) {
      throw new NodeError("The value at " + property + " is not text (it is " + kind(value) + ")");
    }
    String name = encodingName(c);
    Charset charset;
    try {
      charset = Charset.forName(name);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Unknown encoding: " + name);
    }
    String text = value.asString();
    return out -> LargeText.write(text, charset, true, out);
  }

  private static String encodingName(Config c) {
    return blank(c.encoding()) ? "UTF-8" : c.encoding();
  }

  private static String encode(byte[] bytes, Config c) {
    return "base64".equals(c.output())
        ? Base64.getEncoder().encodeToString(bytes)
        : HexFormat.of().formatHex(bytes);
  }

  /** The bytes of a digest as written by {@link #encode}, or null if the text is not that form. */
  private static byte[] decode(String text, Config c) {
    try {
      if ("base64".equals(c.output())) {
        return Base64.getDecoder().decode(text);
      }
      return HexFormat.of().parseHex(text);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  // ---- JSON Web Token

  private static JsonNode jwtSign(
      Message in, Config c, String property, SecretKey key, NodeHost<Config> host)
      throws NodeError {
    JsonNode claims = Path.parse(property).read(in);
    if (claims == null || claims.isNull()) {
      throw new NodeError("There are no claims at " + property);
    }
    if (!(claims instanceof ObjectNode object)) {
      throw new NodeError(
          "The claims at " + property + " are not an object (they are " + kind(claims) + ")");
    }
    ObjectNode copy = object.deepCopy();
    long now = host.now().getEpochSecond();
    if (Boolean.TRUE.equals(c.addIssuedAt())) {
      copy.put("iat", now);
    }
    if (c.validForSeconds() != null) {
      copy.put("exp", now + c.validForSeconds());
    }
    if (!blank(c.issuer())) {
      copy.put("iss", c.issuer());
    }
    if (!blank(c.audience())) {
      copy.put("aud", c.audience());
    }
    return text(Jws.sign(Jws.Alg.of(jwtAlgorithm(c)), copy, key));
  }

  private static JsonNode jwtVerify(
      Message in, Config c, String property, SecretKey key, NodeHost<Config> host)
      throws NodeError {
    JsonNode token = Path.parse(property).read(in);
    if (token == null || token.isNull()) {
      throw new NodeError("There is no token at " + property);
    }
    if (!token.isString()) {
      throw new NodeError("The value at " + property + " is not text (it is " + kind(token) + ")");
    }
    int max = c.maxTokenSize() == null ? Jws.DEFAULT_MAX_TOKEN_SIZE : c.maxTokenSize();
    int leeway = c.leewaySeconds() == null ? Jws.DEFAULT_LEEWAY_SECONDS : c.leewaySeconds();
    return Jws.verify(
        token.asString().strip(),
        Jws.Alg.of(jwtAlgorithm(c)),
        key,
        host.now(),
        leeway,
        c.issuer(),
        c.audience(),
        max);
  }

  private static String jwtAlgorithm(Config c) {
    return blank(c.jwtAlgorithm()) ? "HS256" : c.jwtAlgorithm();
  }

  // ---- helpers

  private static JsonNode text(String s) {
    return JsonNodeFactory.instance.stringNode(s);
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  private static String kind(JsonNode v) {
    if (v.isObject()) return "an object";
    if (v.isArray()) return "an array";
    if (v.isNumber()) return "a number";
    if (v.isBoolean()) return "a boolean";
    return "not text";
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    String op = c.operation();
    if (blank(op)) {
      problems.add(Problem.error("operation", "An operation is required."));
    } else if (!OPERATIONS.contains(op)) {
      problems.add(Problem.error("operation", "Unknown operation: " + op));
    }
    if (!blank(c.property())) {
      Paths.checkPath("property", c.property(), problems);
    }
    if (!blank(c.resultPath())) {
      Paths.checkPath("resultPath", c.resultPath(), problems);
      if (Path.isValid(c.resultPath())
          && !Set.of("payload", "tags", "priority").contains(Path.parse(c.resultPath()).root())) {
        problems.add(
            Problem.error(
                "resultPath", "Only payload, tags and priority can be written: " + c.resultPath()));
      }
    }
    if (op != null && !op.equals("hash") && OPERATIONS.contains(op) && blank(c.secretKey())) {
      problems.add(Problem.error("secretKey", SecretKey.MOVED));
    }
    if (!blank(c.hashAlgorithm()) && !DIGESTS.containsKey(c.hashAlgorithm())) {
      problems.add(Problem.error("hashAlgorithm", "Unknown algorithm: " + c.hashAlgorithm()));
    }
    if (!blank(c.jwtAlgorithm()) && !Jws.NAMES.contains(c.jwtAlgorithm())) {
      problems.add(Problem.error("jwtAlgorithm", "Unknown token algorithm: " + c.jwtAlgorithm()));
    }
    if (!blank(c.compareWith())) {
      Paths.checkPath("compareWith", c.compareWith(), problems);
    }
    if (c.validForSeconds() != null && c.validForSeconds() <= 0) {
      problems.add(Problem.error("validForSeconds", "Valid for must be more than 0 seconds."));
    }
    if (c.leewaySeconds() != null && c.leewaySeconds() < 0) {
      problems.add(Problem.error("leewaySeconds", "Leeway cannot be negative."));
    }
    if (c.maxTokenSize() != null
        && (c.maxTokenSize() < 1 || c.maxTokenSize() > MAX_TOKEN_SIZE_LIMIT)) {
      problems.add(
          Problem.error(
              "maxTokenSize", "Max token size is from 1 to " + MAX_TOKEN_SIZE_LIMIT + " bytes."));
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
