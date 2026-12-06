// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.ByteArrayOutputStream;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * PEM keys, read by hand with the JDK's key factories: PKCS#8 private keys (RSA and EC), PKCS#1 RSA
 * private keys, X.509 public keys and PKCS#1 RSA public keys. Every refusal is a fixed sentence:
 * nothing of the key text is ever put in one.
 */
final class Pem {
  private Pem() {}

  private static final Pattern BLOCK =
      Pattern.compile("-----BEGIN ([A-Z0-9 ]+)-----(.*?)-----END \\1-----", Pattern.DOTALL);

  // OID 1.2.840.113549.1.1.1 (rsaEncryption) and NULL, as the AlgorithmIdentifier of an RSA key.
  private static final byte[] RSA_ALGORITHM =
      der(
          0x30,
          new byte[] {
            0x06,
            0x09,
            0x2A,
            (byte) 0x86,
            0x48,
            (byte) 0x86,
            (byte) 0xF7,
            0x0D,
            0x01,
            0x01,
            0x01,
            0x05,
            0x00
          });

  /** The private key in a PEM text. */
  static PrivateKey privateKey(String pem) {
    String[] block = block(pem);
    byte[] der;
    switch (block[0]) {
      case "PRIVATE KEY" -> der = decode(block[1]);
      case "RSA PRIVATE KEY" ->
          der =
              der(0x30, new byte[] {0x02, 0x01, 0x00}, RSA_ALGORITHM, der(0x04, decode(block[1])));
      case "ENCRYPTED PRIVATE KEY" -> throw new IllegalArgumentException(ENCRYPTED);
      case "EC PRIVATE KEY" ->
          throw new IllegalArgumentException(
              "An EC PRIVATE KEY (SEC1) is not supported: convert it to a PRIVATE KEY (PKCS#8), for"
                  + " example with openssl pkcs8 -topk8 -nocrypt");
      case "PUBLIC KEY", "RSA PUBLIC KEY" ->
          throw new IllegalArgumentException(
              "The key is a public key, but a private key is needed to sign");
      default ->
          throw new IllegalArgumentException(
              "The PEM block is a " + shown(block[0]) + ", not a private key");
    }
    for (String algorithm : new String[] {"RSA", "EC"}) {
      try {
        return KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(der));
      } catch (java.security.GeneralSecurityException | RuntimeException e) {
        // not this algorithm: try the next
      }
    }
    throw new IllegalArgumentException(
        "The private key is not a valid RSA or EC key in PKCS#8 or PKCS#1 form");
  }

  /** The public key in a PEM text. */
  static PublicKey publicKey(String pem) {
    String[] block = block(pem);
    byte[] der;
    switch (block[0]) {
      case "PUBLIC KEY" -> der = decode(block[1]);
      case "RSA PUBLIC KEY" ->
          der = der(0x30, RSA_ALGORITHM, der(0x03, new byte[] {0}, decode(block[1])));
      case "PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY", "ENCRYPTED PRIVATE KEY" ->
          throw new IllegalArgumentException(
              "The key is a private key, but a public key is needed to check a token: give the"
                  + " service the matching PUBLIC KEY");
      default ->
          throw new IllegalArgumentException(
              "The PEM block is a " + shown(block[0]) + ", not a public key");
    }
    for (String algorithm : new String[] {"RSA", "EC"}) {
      try {
        return KeyFactory.getInstance(algorithm).generatePublic(new X509EncodedKeySpec(der));
      } catch (java.security.GeneralSecurityException | RuntimeException e) {
        // not this algorithm: try the next
      }
    }
    throw new IllegalArgumentException(
        "The public key is not a valid RSA or EC key in X.509 (PUBLIC KEY) or PKCS#1 form");
  }

  private static final String ENCRYPTED =
      "The private key is encrypted, which is not supported: remove the passphrase first, for"
          + " example with openssl pkcs8 -topk8 -nocrypt";

  /** The label and the base64 body of the first PEM block. */
  private static String[] block(String pem) {
    // Tolerate a key pasted with its line breaks written as \n or lost.
    String text = pem.replace("\\r", "").replace("\\n", "\n").strip();
    Matcher m = BLOCK.matcher(text);
    if (!m.find()) {
      throw new IllegalArgumentException(
          "The secret is not a PEM key: it needs the -----BEGIN ...----- and -----END ...-----"
              + " lines");
    }
    String body = m.group(2);
    if (body.contains(":")) {
      throw new IllegalArgumentException(ENCRYPTED);
    }
    return new String[] {m.group(1), body};
  }

  private static byte[] decode(String base64) {
    try {
      return Base64.getMimeDecoder().decode(base64.replaceAll("\\s+", ""));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("The PEM key's body is not valid base64");
    }
  }

  /** A PEM label, cut and cleaned so a refusal stays short. */
  private static String shown(String label) {
    return label.length() > 40 ? label.substring(0, 40) + "…" : label;
  }

  /** A DER element: the tag, the length of the parts together, then the parts. */
  private static byte[] der(int tag, byte[]... parts) {
    int length = 0;
    for (byte[] p : parts) {
      length += p.length;
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream(length + 6);
    out.write(tag);
    if (length < 0x80) {
      out.write(length);
    } else if (length < 0x100) {
      out.write(0x81);
      out.write(length);
    } else if (length < 0x10000) {
      out.write(0x82);
      out.write(length >> 8);
      out.write(length);
    } else {
      out.write(0x83);
      out.write(length >> 16);
      out.write(length >> 8);
      out.write(length);
    }
    for (byte[] p : parts) {
      out.writeBytes(p);
    }
    return out.toByteArray();
  }
}
