// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.ServiceType;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Base64;

/**
 * The service type {@code secret-key}: one secret for the Hash node. Either a shared secret (text,
 * or base64) for HMAC and the HS algorithms of a JSON Web Token, or a PEM key for RS256 and ES256.
 * The secret is kept in the server's encrypted secrets file; this record never prints it.
 */
@ServiceType(
    id = "secret-key",
    name = "Secret key",
    icon = "key",
    description =
        """
        A secret for signing and checking: a shared secret (text or base64) for HMAC and \
        HS256, HS384 and HS512 tokens, or a PEM private or public key for RS256 and ES256 \
        tokens.

        ## Good to know

        The secret is kept in the server's encrypted secrets file. It is never shown again \
        after saving, and never appears in the configuration, an error, a log or a preview. To \
        change it, enter a new one.""")
public record SecretKey(
    @Field(
            label = "Kind",
            kind = FieldKind.SELECT,
            options = {"text", "base64", "pem"},
            defaultValue = "\"text\"",
            help =
                "What the secret is.\n\n"
                + "- text: a shared secret written as text (used as its UTF-8 bytes).\n"
                + "- base64: a shared secret of arbitrary bytes, in base64 (the "
                + "base64url alphabet and missing padding are accepted).\n"
                + "- pem: a PEM key, for RS256 and ES256: a private key (-----BEGIN "
                + "PRIVATE KEY----- or -----BEGIN RSA PRIVATE KEY-----) to sign and "
                + "a public key (-----BEGIN PUBLIC KEY----- or -----BEGIN RSA PUBLIC "
                + "KEY-----) to check tokens. Encrypted keys are not supported.")
        String kind,
    @Field(
            label = "Secret",
            kind = FieldKind.SECRET,
            help =
                "The shared secret or the PEM key, as chosen in Kind. It is kept in the server's"
                    + " encrypted secrets file, never in the configuration, and is never shown again after saving."
                    + " For a PEM key paste the whole text, including the BEGIN and END lines.")
        String secret) {

  static final String TEXT = "text";
  static final String BASE64 = "base64";
  static final String PEM = "pem";

  static final String MOVED =
      "This node takes its key from a service: add a Secret key service and choose it here.";

  /** Never prints the secret, whatever logs a record. */
  @Override
  public String toString() {
    return "SecretKey[kind=" + kindOrDefault() + ", secret=hidden]";
  }

  String kindOrDefault() {
    return kind == null || kind.isBlank() ? TEXT : kind.strip();
  }

  /** The service a node names, checked: it must hold a secret. */
  static SecretKey of(NodeHost<?> host, String name) throws NodeError {
    if (name == null || name.isBlank()) {
      throw new NodeError(MOVED);
    }
    SecretKey k = host.service(name.strip(), SecretKey.class);
    if (k == null || k.secret == null || k.secret.isBlank()) {
      throw new NodeError("The Secret key service " + name.strip() + " holds no secret");
    }
    return k;
  }

  /** The bytes of a shared secret (kind text or base64). */
  byte[] sharedSecret() throws NodeError {
    byte[] bytes = sharedBytes();
    if (bytes.length == 0) {
      throw new NodeError("The Secret key's secret is empty");
    }
    return bytes;
  }

  private byte[] sharedBytes() throws NodeError {
    return switch (kindOrDefault()) {
      case TEXT -> secret.getBytes(StandardCharsets.UTF_8);
      case BASE64 -> {
        String s = secret.replaceAll("\\s+", "");
        try {
          yield Base64.getUrlDecoder()
              .decode(s.replace('+', '-').replace('/', '_').replaceAll("=+$", ""));
        } catch (IllegalArgumentException e) {
          throw new NodeError(
              "The Secret key is of kind base64 but its secret is not valid base64");
        }
      }
      case PEM ->
          throw new NodeError(
              "This needs a shared secret, but the Secret key is of kind pem: choose a service of"
                  + " kind text or base64");
      default -> throw new NodeError("The Secret key has an unknown kind: " + kind);
    };
  }

  /** The private key of a PEM secret. */
  PrivateKey privateKey() throws NodeError {
    requirePem("private key");
    try {
      return Pem.privateKey(secret);
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage());
    }
  }

  /** The public key of a PEM secret. */
  PublicKey publicKey() throws NodeError {
    requirePem("public key");
    try {
      return Pem.publicKey(secret);
    } catch (IllegalArgumentException e) {
      throw new NodeError(e.getMessage());
    }
  }

  private void requirePem(String what) throws NodeError {
    if (!PEM.equals(kindOrDefault())) {
      throw new NodeError(
          "This needs a PEM " + what + ", but the Secret key is of kind " + kindOrDefault());
    }
  }
}
