// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.ActionLevel;
import com.modcron.node.ControlAction;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.NotWhenSimulating;
import com.modcron.node.Outputs;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.PublicKey;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "sign",
    name = "Sign",
    category = "security",
    icon = "signature",
    simulateSafe = true,
    description =
        """
        Signs data, or checks a signature, with detached signatures: on messages, of text at a \
        path or of an attachment. Keys: Ed25519 (the default) or RSA, from a Signing key \
        service; to check, the public key may also be given as text or `{{path}}` (an OpenSSH \
        line or PEM).

        ## What it does

        - sign writes the signature at Result path.
        - verify writes `{valid, reason}` at Verdict path: a signature that does not match the \
        data or the key is a verdict, valid false, never an error.

        Formats:

        - Format raw: the signature's bytes as base64 (Ed25519, or RSA-PSS with SHA-256).
        - Format ssh: an SSH signature (-----BEGIN SSH SIGNATURE-----, with a namespace) that \
        `ssh-keygen -Y verify` checks; SSH signatures with an RSA key use rsa-sha2-512 (PKCS#1 \
        v1.5), as ssh-keygen does; raw signatures use RSA-PSS.

        ## Limits

        Ed25519 in format raw holds the data twice while it signs or checks (the JDK's own \
        copy): on a 128 MB server, use Format ssh (which signs a hash) for data over about 14 \
        MB.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Errors

        These go to the error output with the message unchanged and the reason in words:

        - the input or the signature is missing;
        - a signature or a public key that cannot be read;
        - no key yet (Generate key).

        ## Good to know

        No private key is ever in an error, a log or a simulated result.

        Right-click the node › Generate key makes the Signing key's key and writes its public \
        key to the node log (Replace key, Show public key).

        It changes nothing outside the message, so it is safe to simulate; simulating \
        generates no key.""")
public class Sign implements ProcessNode<Sign.Config> {
  static final Set<String> OPERATIONS = Set.of("sign", "verify");

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"sign", "verify"},
              defaultValue = "\"sign\"",
              help = "sign: make a signature of the data. verify: check a signature of the data.")
          String operation,
      @Field(
              label = "Signing key",
              kind = FieldKind.SERVICE,
              serviceType = "signing-key",
              help =
                  "The Signing key service. sign: its private key signs. verify: its public key"
                      + " checks, unless Public key is given. Right-click the node › Generate key to"
                      + " make its key.")
          String signingKey,
      @Field(
              label = "Public key",
              kind = FieldKind.MULTILINE,
              templates = true,
              showWhen = "operation=verify",
              help =
                  "verify: the public key to check with, instead of the Signing "
                  + "key's: an OpenSSH line (ssh-ed25519 AAAA… or ssh-rsa AAAA…) or "
                  + "a PEM PUBLIC KEY, as text or {{path}}.\n\n"
                  + "Empty: the Signing key's public key.")
          String publicKey,
      @Field(
              label = "Format",
              kind = FieldKind.SELECT,
              options = {"raw", "ssh"},
              defaultValue = "\"raw\"",
              help =
                  "Which signature.\n\n"
                  + "- raw: the signature's bytes as base64 (Ed25519, or RSA-PSS "
                  + "with SHA-256).\n"
                  + "- ssh: an SSH signature (-----BEGIN SSH SIGNATURE-----) that "
                  + "ssh-keygen -Y verify checks; with an RSA key it uses "
                  + "rsa-sha2-512 (PKCS#1 v1.5), as ssh-keygen does.")
          String format,
      @Field(
              label = "Namespace",
              kind = FieldKind.TEXT,
              defaultValue = "\"file\"",
              showWhen = "format=ssh",
              help =
                  "ssh: what the signature is for, as ssh-keygen -n names it (file, email, or your"
                      + " own, such as example.com/invoices). A signature for one namespace never"
                      + " checks for another. Default file.")
          String namespace,
      @Field(
              label = "Input",
              kind = FieldKind.SELECT,
              options = {"text", "attachment"},
              defaultValue = "\"text\"",
              help = "What is signed or checked: the text at Property (as UTF-8), or an attachment.")
          String input,
      @Field(
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.text\"",
              showWhen = "input=text",
              help = "Where the text is, such as payload.text.")
          String property,
      @Field(
              label = "Attachment",
              kind = FieldKind.TEXT,
              showWhen = "input=attachment",
              help = "The name of the attachment. Empty: the message's only attachment.")
          String attachmentName,
      @Field(
              label = "Signature",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.signature\"",
              showWhen = "operation=verify",
              help = "verify: where the signature to check is, as text (raw base64, or an SSH signature).")
          String signaturePath,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.signature\"",
              showWhen = "operation=sign",
              help = "sign: where the signature is written, as text.")
          String resultPath,
      @Field(
              label = "Verdict path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload.verified\"",
              showWhen = "operation=verify",
              help =
                  "verify: where {valid, reason} is written: valid true or false, and why in words"
                      + " (such as the namespace or the key that did not match).")
          String verdictPath) {}

  // ---------------------------------------------------------------- actions

  private volatile NodeHost<Config> host;

  @Override
  public void start(NodeHost<Config> host) {
    this.host = host;
    Config c = host.config();
    boolean needsKey = !verifying(c) || blank(c.publicKey());
    if (needsKey && !blank(c.signingKey()) && !host.simulating()) {
      try {
        SigningKey k = host.service(c.signingKey().strip(), SigningKey.class);
        if (k != null && !k.hasKey(host, c.signingKey())) host.alarm(SigningKey.noKey(c.signingKey()));
      } catch (NodeError | RuntimeException e) {
        // said again, in words, by the first message that needs the key
      }
    }
  }

  @Override
  public void stop(NodeHost<Config> host) {
    this.host = null;
  }

  @ControlAction(
      value = "generate-key",
      level = ActionLevel.CREDENTIAL_UPKEEP,
      label = "Generate key",
      description =
          "Generate the key of this node's Signing key service, of its Algorithm (refused if it has"
              + " one), and write its public key to the node log in OpenSSH and PEM form.")
  public void generateKey() {
    keyAction(false);
  }

  @ControlAction(
      value = "replace-key",
      level = ActionLevel.CREDENTIAL_UPKEEP,
      label = "Replace key",
      description =
          "Replace the generated key of this node's Signing key service with a new one and write"
              + " the new public key to the node log. Signatures made with the old key no longer"
              + " check against the new one.")
  public void replaceKey() {
    keyAction(true);
  }

  @ControlAction(
      value = "show-public-key",
      label = "Show public key",
      description = "Write the public key of this node's Signing key service to the node log, in OpenSSH and PEM form.")
  public void showPublicKey() {
    NodeHost<Config> h = host;
    if (h == null) return;
    String name = h.config().signingKey();
    if (blank(name)) refuse(h, "This node names no Signing key service.");
    try {
      SigningKey k = SigningKey.of(h, name);
      if (!k.hasKey(h, name)) {
        h.log().info(SigningKey.noKey(name));
        return;
      }
      h.log().info("The public key of Signing key '" + name.strip() + "': " + shown(k.pair(h, name).publicKey(), name));
    } catch (NodeError e) {
      refuse(h, Why.of(e));
    }
  }

  /** The public key in both forms, for the node log. */
  private static String shown(PublicKey key, String service) {
    return SigningKeys.openSshPublic(key, "modcron-" + service.strip()) + "\n" + SigningKeys.publicPem(key);
  }

  /** Generate and Replace read, make and keep a key as one step: two clicks at once make one key. */
  private static final Object KEY_ACTIONS = new Object();

  private void keyAction(boolean replace) {
    synchronized (KEY_ACTIONS) {
      keyActionLocked(replace);
    }
  }

  private void keyActionLocked(boolean replace) {
    NodeHost<Config> h = host;
    if (h == null || h.simulating()) return;
    String name = h.config().signingKey();
    if (blank(name)) refuse(h, "This node names no Signing key service.");
    SigningKeys.Pair pair;
    try {
      SigningKey k = SigningKey.of(h, name);
      if (!blank(k.importedKey()))
        refuse(h, "The Signing key '" + name.strip() + "' uses an imported key: clear Import private key in the service first.");
      var space = h.ownSecrets(name.strip());
      if (!replace && space.get(SigningKey.NAME).isPresent())
        refuse(h, "The Signing key '" + name.strip() + "' has a key already; right-click the node › Replace key to make a new one.");
      pair = SigningKeys.generate(k.algorithmOrDefault());
      space.put(SigningKey.NAME, SigningKeys.privatePem(pair.privateKey()));
    } catch (NotWhenSimulating e) {
      return;
    } catch (NodeError e) {
      refuse(h, "Could not keep a key for Signing key '" + name.strip() + "': " + Why.of(e));
      return;
    }
    h.log()
        .info(
            (replace ? "Replaced the key" : "Generated an " + (pair.algorithm().equals(SigningKeys.RSA) ? "RSA" : "Ed25519") + " key")
                + " of Signing key '"
                + name.strip()
                + "'"
                + (replace ? " (signatures made with the old key no longer check against it)" : "")
                + ". Its public key, for whoever checks your signatures: "
                + shown(pair.publicKey(), name));
    h.clearAlarm();
  }

  private static void refuse(NodeHost<?> h, String words) {
    h.log().warn(words);
    throw new IllegalStateException(words);
  }

  // ---------------------------------------------------------------- messages

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    // what is held besides the message, asked for first in one lease (left open: given back when
    // the handler returns)
    MemoryLease lease = new FirstReserve(host.memory(), "A smaller input, or Format ssh (which signs a hash), asks for less.");
    Input data = data(in, c);
    boolean ssh = "ssh".equals(c.format());
    String namespace = blank(c.namespace()) ? "file" : c.namespace().strip();
    JsonNode result;
    String to;
    if (!verifying(c)) {
      if (blank(c.signingKey())) throw new NodeError("Choose the Signing key whose private key signs.");
      SigningKeys.Pair pair = pair(host, c.signingKey());
      Signatures.Data d = data.of(lease, ssh, pair.algorithm());
      String sig = ssh ? Signatures.signSsh(pair, namespace, d) : Signatures.signRaw(pair, d);
      result = host.json().stringNode(sig);
      to = blank(c.resultPath()) ? "payload.signature" : c.resultPath().strip();
    } else {
      String sigPath = blank(c.signaturePath()) ? "payload.signature" : c.signaturePath().strip();
      JsonNode s = read(in, sigPath, "Signature");
      if (s == null || s.isMissingNode() || s.isNull()) throw new NodeError("There is no signature at " + sigPath + ".");
      if (!s.isString()) throw new NodeError("The signature at " + sigPath + " is not text.");
      PublicKey key = publicKey(in, c, host);
      String sig = s.asString();
      Signatures.Verdict v;
      if (ssh || Signatures.isSsh(sig)) {
        if (!Signatures.isSsh(sig)) throw new NodeError("The signature at " + sigPath + " is not an SSH signature: it does not start with " + Signatures.SSH_BEGIN + ".");
        v = Signatures.verifySsh(key, data.of(lease, true, SigningKeys.algorithmOf(key)), sig, namespace);
      } else {
        v = Signatures.verifyRaw(key, data.of(lease, false, SigningKeys.algorithmOf(key)), sig);
      }
      ObjectNode o = host.json().objectNode();
      o.put("valid", v.valid());
      int bits = SigningKeys.rsaBits(key);
      o.put(
          "reason",
          bits > 0 && bits < SigningKey.MIN_RSA_BITS
              ? v.reason() + " (but the key is RSA of only " + bits + " bits; at least " + SigningKey.MIN_RSA_BITS + " are considered safe)"
              : v.reason());
      result = o;
      to = blank(c.verdictPath()) ? "payload.verified" : c.verdictPath().strip();
    }
    try {
      return Outputs.to("out", Path.parse(to).write(in, result));
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the result to " + to + ": " + e.getMessage(), e);
    }
  }

  /**
   * What is signed or checked: an attachment's bytes, or a text, turned into UTF-8 a piece at a
   * time as it is signed (no copy of it).
   */
  private record Input(byte[] bytes, String text) {
    /**
     * The data, for this format and key, after asking for what is held besides the message.
     * Ed25519 on the data itself (raw format) reads it twice, so the JDK holds a copy of it while it
     * signs or checks, and a copy to make it from: a text is turned into UTF-8 in an array of its
     * exact size first. SSH signatures sign a hash, and RSA-PSS hashes as it goes: neither holds a
     * copy, and a text is fed to them a piece at a time.
     */
    Signatures.Data of(MemoryLease lease, boolean ssh, String algorithm) throws NodeError {
      boolean copied = !ssh && SigningKeys.ED25519.equals(algorithm);
      if (bytes != null) {
        if (copied && bytes.length >= SMALL) lease.grow(2 * MemoryEstimate.bytes(bytes.length));
        return Signatures.Data.of(bytes);
      }
      if (!copied) return out -> LargeText.write(text, StandardCharsets.UTF_8, false, out);
      try {
        long length = LargeText.encodedLength(text, StandardCharsets.UTF_8, false);
        if (length >= SMALL) lease.grow(3 * MemoryEstimate.bytes(length));
        return Signatures.Data.of(LargeText.encode(text, StandardCharsets.UTF_8, false, length));
      } catch (IOException e) {
        throw new NodeError("The text could not be turned into UTF-8: " + Why.of(e), e);
      }
    }
  }

  /** Under this, what a node holds besides the message is not asked for. */
  static final int SMALL = 64 * 1024;

  /** The last key read, by its text: RSA keys are slow to read, so not on every message. */
  private record Cached(String text, SigningKeys.Pair pair) {
    @Override
    public String toString() {
      return "Cached[hidden]";
    }
  }

  private volatile Cached cached;

  private SigningKeys.Pair pair(NodeHost<?> host, String name) throws NodeError {
    SigningKey k = SigningKey.of(host, name);
    String text = k.keyText(host, name);
    Cached c = cached;
    if (c != null && c.text().equals(text)) return c.pair();
    SigningKeys.Pair p = k.parse(text, name);
    cached = new Cached(text, p);
    return p;
  }

  private PublicKey publicKey(Message in, Config c, NodeHost<?> host) throws NodeError {
    if (!blank(c.publicKey())) {
      String text;
      try {
        text = Path.render(c.publicKey(), in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Public key: " + e.getMessage(), e);
      }
      if (blank(text)) throw new NodeError("Public key gives no key for this message.");
      return SigningKeys.readPublic(text, "The public key");
    }
    if (blank(c.signingKey())) throw new NodeError("Choose the Signing key, or give the Public key to check with.");
    return pair(host, c.signingKey()).publicKey();
  }

  private static Input data(Message in, Config c) throws NodeError {
    if ("attachment".equals(c.input())) {
      Map<String, Attachment> all = in.attachments();
      if (!blank(c.attachmentName())) {
        Attachment a = all.get(c.attachmentName().strip());
        if (a == null) throw new NodeError("The message has no attachment named '" + Unpacking.shown(c.attachmentName().strip()) + "'.");
        return new Input(a.bytesDoNotModify(), null);
      }
      if (all.isEmpty()) throw new NodeError("The message has no attachment to " + (verifying(c) ? "verify" : "sign") + ".");
      if (all.size() > 1)
        throw new NodeError("The message has " + all.size() + " attachments (" + String.join(", ", all.keySet()) + "): name the one in Attachment.");
      return new Input(all.values().iterator().next().bytesDoNotModify(), null);
    }
    String path = blank(c.property()) ? "payload.text" : c.property().strip();
    JsonNode v = read(in, path, "Property");
    if (v == null || v.isMissingNode() || v.isNull()) throw new NodeError("There is no text at " + path + " in the message.");
    if (!v.isString()) throw new NodeError(path + " is not text (it is " + v.getNodeType().name().toLowerCase() + ").");
    return new Input(null, v.asString());
  }

  private static JsonNode read(Message in, String path, String field) throws NodeError {
    try {
      return Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError(field + ": " + e.getMessage(), e);
    }
  }

  static boolean verifying(Config c) {
    return "verify".equals(c.operation());
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.operation() != null && !OPERATIONS.contains(c.operation())) problems.add(Problem.error("operation", "Choose sign or verify."));
    if (c.format() != null && !List.of("raw", "ssh").contains(c.format())) problems.add(Problem.error("format", "Choose raw or ssh."));
    if (c.input() != null && !List.of("text", "attachment").contains(c.input())) problems.add(Problem.error("input", "Choose text or attachment."));
    if (blank(c.signingKey()) && (!verifying(c) || blank(c.publicKey())))
      problems.add(
          Problem.error(
              "signingKey",
              verifying(c) ? "Choose the Signing key, or give the Public key to check with." : "Choose the Signing key whose private key signs."));
    if (verifying(c) && !blank(c.publicKey())) {
      if (c.publicKey().contains("{{")) Paths.checkTemplate("publicKey", c.publicKey(), problems);
      else {
        try {
          SigningKeys.readPublic(c.publicKey(), "The public key");
        } catch (NodeError e) {
          problems.add(Problem.error("publicKey", e.getMessage()));
        }
      }
    }
    if ("ssh".equals(c.format()) && c.namespace() != null && c.namespace().isBlank())
      problems.add(Problem.error("namespace", "Give the namespace, such as file."));
    for (var f : List.of(Map.entry("property", c.property() == null ? "" : c.property()),
        Map.entry("signaturePath", c.signaturePath() == null ? "" : c.signaturePath()),
        Map.entry("resultPath", c.resultPath() == null ? "" : c.resultPath()),
        Map.entry("verdictPath", c.verdictPath() == null ? "" : c.verdictPath())))
      if (!f.getValue().isBlank()) Paths.checkPath(f.getKey(), f.getValue(), problems);
    for (var f : List.of(Map.entry("resultPath", c.resultPath() == null ? "" : c.resultPath()),
        Map.entry("verdictPath", c.verdictPath() == null ? "" : c.verdictPath())))
      if (!f.getValue().isBlank() && Path.isValid(f.getValue().strip())
          && !Set.of("payload", "tags", "priority").contains(Path.parse(f.getValue().strip()).root()))
        problems.add(Problem.error(f.getKey(), "Only payload, tags and priority can be written: " + f.getValue()));
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
