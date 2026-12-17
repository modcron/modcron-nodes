// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.ActionLevel;
import com.modcron.node.ControlAction;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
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
import com.modcron.node.StreamFailed;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamInfo;
import com.modcron.node.StreamNode;
import com.modcron.node.StreamOuts;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

@NodeType(
    id = "encrypt",
    name = "Encrypt",
    category = "security",
    icon = "lock",
    simulateSafe = true,
    streamInputs = {"in"},
    streamOutputs = {"stream"},
    description =
        """
        Encrypts and decrypts data in the age format (age-encryption.org/v1), which the age \
        and rage command-line tools read and write: on messages (an attachment, or text) and \
        on streams of any size, in 64 KB chunks each sealed with ChaCha20-Poly1305.

        ## What it does

        It encrypts to the public key of an Age key pair service and to public keys (`age1…`) \
        given in Recipients, or to a passphrase from a Secret key service (scrypt; a \
        passphrase is never mixed with keys, as age does).

        Encrypting text gives ASCII armor (-----BEGIN AGE ENCRYPTED FILE-----), which fits in \
        JSON or a mail; an attachment or a stream is binary unless Armor says armor. \
        Decrypting reads either.

        ## Limits

        A passphrase needs working memory for scrypt: 32 MB at the default work factor, 256 MB \
        for files from `age -p`. A small server may refuse in words; key pairs need none and \
        are the better choice for flows.

        """
            + WorkWait.PARAGRAPH
            + """


        ## Streams

        On a stream, each 64 KB chunk is passed on only once it has been checked, and a chunk \
        that fails its check, or a stream that ends before its last chunk, fails the stream in \
        words and never ends it cleanly, so File Write after it keeps no file. Act on the \
        result only when the stream ends cleanly; File Write already does.

        ## Errors

        These go to the error output with the message unchanged and the reason in words (on a \
        stream, they fail it):

        - this was encrypted for another key;
        - the data is not age data;
        - the data was changed or cut short;
        - a passphrase mixed with other recipients;
        - a passphrase's work factor above Largest work factor;
        - no key yet (Generate key);
        - a public key that is not one;
        - the input is missing;
        - decrypted data asked for as text that is not valid UTF-8;
        - no working memory for scrypt or the result.

        ## Good to know

        No key or passphrase is ever in an error, a log or a simulated result.

        Right-click the node › Generate key makes the Age key pair's key and writes its public \
        key to the node log (Replace key, Show public key).

        It changes nothing outside the message, so it is safe to simulate; simulating opens no \
        stream and generates no key.""")
public class Encrypt implements ProcessNode<Encrypt.Config>, StreamNode<Encrypt.Config> {
  static final Set<String> OPERATIONS = Set.of("encrypt", "decrypt");
  static final int DEFAULT_WORK_FACTOR = 15;
  static final int DEFAULT_LARGEST_WORK_FACTOR = 20;
  static final int MIN_WORK_FACTOR = 10;
  static final int MAX_WORK_FACTOR = 20;
  static final String AGE_TYPE = "application/octet-stream";
  static final String ARMOR_TYPE = "text/plain";

  public record Config(
      @Field(
              label = "Operation",
              kind = FieldKind.SELECT,
              options = {"encrypt", "decrypt"},
              defaultValue = "\"encrypt\"",
              help = "encrypt: data in, age data out. decrypt: age data in (binary or armor), the data out.")
          String operation,
      @Field(
              label = "Key",
              kind = FieldKind.SELECT,
              options = {"key-pair", "passphrase"},
              defaultValue = "\"key-pair\"",
              help =
                  "Where the key comes from.\n\n"
                  + "- key-pair: an Age key pair service; encrypt uses its public "
                  + "key, decrypt its secret key.\n"
                  + "- passphrase: a passphrase in a Secret key service (kind text "
                  + "or base64), with scrypt, as age -p does.")
          String keyFrom,
      @Field(
              label = "Age key pair",
              kind = FieldKind.SERVICE,
              serviceType = "age-key-pair",
              showWhen = "keyFrom=key-pair",
              help =
                  "The Age key pair service. Encrypt: its public key is a recipient (may be left"
                      + " empty when Recipients are given). Decrypt: its secret key opens the data."
                      + " Right-click the node › Generate key to make its key.")
          String keyPair,
      @Field(
              label = "Passphrase",
              kind = FieldKind.SERVICE,
              serviceType = "secret-key",
              showWhen = "keyFrom=passphrase",
              help =
                  "The Secret key service holding the passphrase (kind text: its UTF-8 bytes; kind"
                      + " base64: the bytes). Never shown, logged or in an error.")
          String passphrase,
      @Field(
              label = "Recipients",
              kind = FieldKind.LIST,
              templates = true,
              showWhen = "operation=encrypt",
              help =
                  "Encrypt: more public keys to encrypt to, age1… each, so anyone's key can be used"
                      + " without a service. An entry may be {{path}}: a text there may hold"
                      + " several keys (separated by spaces, commas or lines), a list one per item."
                      + " Each recipient can decrypt the result alone. Not with a passphrase.")
          List<String> recipients,
      @Field(
              label = "Armor",
              kind = FieldKind.SELECT,
              options = {"binary", "armor"},
              defaultValue = "\"binary\"",
              showWhen = "operation=encrypt",
              help =
                  "binary (the default): age's binary format. armor: ASCII armor (-----BEGIN AGE"
                      + " ENCRYPTED FILE-----), text that fits in JSON or a mail. Encrypting text at"
                      + " a path always gives armor.")
          String armor,
      @Field(
              label = "Input",
              kind = FieldKind.SELECT,
              options = {"attachment", "text"},
              defaultValue = "\"attachment\"",
              help =
                  "For messages: where the data is, and the result goes to the "
                  + "same kind.\n\n"
                  + "- attachment: an attachment of the message; the result is an "
                  + "attachment.\n"
                  + "- text: the text at Property (decrypt: age armor); the result "
                  + "is text at Result path (encrypt: armor; decrypt: the text, "
                  + "which must be valid UTF-8).\n\n"
                  + "A stream on the stream input needs no setting.")
          String input,
      @Field(
              label = "Attachment",
              kind = FieldKind.TEXT,
              showWhen = "input=attachment",
              help =
                  "The name of the attachment to read. Empty: the message's only attachment. It"
                      + " leaves the message, replaced by the result.")
          String attachmentName,
      @Field(
              label = "Result name",
              kind = FieldKind.TEXT,
              showWhen = "input=attachment",
              help =
                  "The name of the attachment made. Empty: encrypt adds .age to the attachment's"
                      + " name; decrypt takes .age off it (or adds .out).")
          String resultName,
      @Field(
              label = "Property",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "input=text",
              help = "Where the text is, such as payload or payload.secret.")
          String property,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "input=text",
              help = "Where the text result is written, such as payload or payload.sealed.")
          String resultPath,
      @Field(
              label = "Work factor (log2)",
              kind = FieldKind.NUMBER,
              defaultValue = "15",
              showWhen = "keyFrom=passphrase",
              help =
                  "Encrypt with a passphrase: scrypt's cost as a power of two, 10 "
                  + "to 20; default 15, which needs 32 MB of working memory and so "
                  + "works on the smallest server. Each step doubles the time and "
                  + "the memory.\n\n"
                  + "18 (256 MB), what age -p uses, is the stronger choice when the "
                  + "server has room. A key pair needs no such memory and is the "
                  + "better choice for flows.")
          Integer workFactor,
      @Field(
              label = "Largest work factor (log2)",
              kind = FieldKind.NUMBER,
              defaultValue = "20",
              showWhen = "keyFrom=passphrase",
              help =
                  "Decrypt with a passphrase: the highest scrypt cost accepted, as "
                  + "a power of two, 10 to 20; default 20, as age does. Data whose "
                  + "passphrase asks for more is refused in words before any work.\n\n"
                  + "The memory is 1 KB times 2 to this power: a file from age -p "
                  + "(18) needs 256 MB of working memory, which a small server "
                  + "refuses in words. A key pair needs no such memory and is the "
                  + "better choice for flows.")
          Integer largestWorkFactor) {}

  // ---------------------------------------------------------------- actions

  private volatile NodeHost<Config> host;

  @Override
  public void start(NodeHost<Config> host) throws NodeError {
    this.host = host;
    Config c = host.config();
    if (!passphrase(c) && !blank(c.keyPair()) && !host.simulating()) {
      try {
        AgeKeyPair k = host.service(c.keyPair().strip(), AgeKeyPair.class);
        if (k != null && !k.hasKey(host, c.keyPair()) && (decrypting(c) || blankList(c.recipients())))
          host.alarm(AgeKeyPair.noKey(c.keyPair()));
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
          "Generate the key of this node's Age key pair service (refused if it has one) and write"
              + " its public key (age1…) to the node log, to give to whoever encrypts for you.")
  public void generateKey() {
    keyAction(false);
  }

  @ControlAction(
      value = "replace-key",
      level = ActionLevel.CREDENTIAL_UPKEEP,
      label = "Replace key",
      description =
          "Replace the generated key of this node's Age key pair service with a new one and write"
              + " the new public key to the node log. Data encrypted to the old key can no longer"
              + " be decrypted.")
  public void replaceKey() {
    keyAction(true);
  }

  @ControlAction(
      value = "show-public-key",
      label = "Show public key",
      description = "Write the public key (age1…) of this node's Age key pair service to the node log.")
  public void showPublicKey() {
    NodeHost<Config> h = host;
    if (h == null) return;
    String name = h.config().keyPair();
    if (blank(name)) refuse(h, "This node names no Age key pair service.");
    try {
      AgeKeyPair k = AgeKeyPair.of(h, name);
      if (!k.hasKey(h, name)) {
        h.log().info(AgeKeyPair.noKey(name));
        return;
      }
      h.log().info("The public key of Age key pair '" + name.strip() + "': " + Age.publicKeyText(Age.publicKey(k.secretKey(h, name))));
    } catch (NodeError e) {
      refuse(h, Why.of(e));
    }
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
    String name = h.config().keyPair();
    if (blank(name)) refuse(h, "This node names no Age key pair service.");
    String publicKey;
    try {
      AgeKeyPair k = AgeKeyPair.of(h, name);
      if (k.importedKey() != null && !k.importedKey().isBlank())
        refuse(h, "The Age key pair '" + name.strip() + "' uses an imported key: clear Import secret key in the service first.");
      var space = h.ownSecrets(name.strip());
      if (!replace && space.get(AgeKeyPair.NAME).isPresent())
        refuse(
            h,
            "The Age key pair '"
                + name.strip()
                + "' has a key already; right-click the node › Replace key to make a new one.");
      String secret = Age.newSecretKey();
      space.put(AgeKeyPair.NAME, secret);
      publicKey = Age.publicKeyText(Age.publicKey(Age.parseSecretKey(secret, "The new key")));
    } catch (NotWhenSimulating e) {
      return;
    } catch (NodeError e) {
      refuse(h, "Could not keep a key for Age key pair '" + name.strip() + "': " + Why.of(e));
      return;
    }
    h.log()
        .info(
            (replace ? "Replaced the key" : "Generated a key")
                + " of Age key pair '"
                + name.strip()
                + "'. Its public key, for whoever encrypts for you: "
                + publicKey
                + (replace ? " (data encrypted to the old key can no longer be decrypted)" : ""));
    h.clearAlarm();
  }

  /** A refused key action: said in the node log, and to the caller. */
  private static void refuse(NodeHost<?> h, String words) {
    h.log().warn(words);
    throw new IllegalStateException(words);
  }

  // ---------------------------------------------------------------- messages

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    boolean text = "text".equals(c.input());
    Attachment a = text ? null : attachment(in, c);
    String path = blank(c.property()) ? "payload" : c.property().strip();
    String what = a != null ? "the attachment " + Unpacking.shown(a.name()) : "the text at " + path;
    // text is encrypted as it is turned into UTF-8, a piece at a time: no copy of it is made
    String plainText = a == null ? textAt(in, path) : null;
    byte[] data = a != null ? a.bytesDoNotModify() : null;
    // the result is asked for once scrypt (if any) is done with its own memory: see Buffer
    MemoryLease lease =
        new FirstReserve(host.memory(), "A smaller input asks for less.");
    Buffer out;
    try {
      if (decrypting(c)) {
        InputStream sealed = data != null ? new ByteArrayInputStream(data) : new Latin1(plainText);
        out = new Buffer(lease, data != null ? data.length : plainText.length());
        try (InputStream plain = Age.decrypt(sealed, identities(c, host))) {
          // a binary file's plaintext is known exactly once its header is read: no copy at the end
          out.expect(Age.plainLeft(plain));
          plain.transferTo(out);
        }
      } else {
        long plainBytes = plainText != null ? LargeText.encodedLength(plainText, StandardCharsets.UTF_8, false) : data.length;
        out = new Buffer(lease, sealedSize(plainBytes, text || armored(c)));
        try (OutputStream sealer = Age.encrypt(out, recipients(in, c, host), text || armored(c), plainBytes)) {
          if (plainText != null) LargeText.write(plainText, StandardCharsets.UTF_8, false, sealer);
          else sealer.write(data);
        }
      }
    } catch (Age.Failed e) {
      throw new NodeError(about(e, what), e);
    } catch (Unpacking.GrowRefused e) {
      throw e.error;
    } catch (IOException e) {
      throw new NodeError("The data could not be read: " + Why.of(e) + " (" + what + ")", e);
    }
    if (text) {
      String value;
      if (decrypting(c)) {
        value = utf8(out, what, lease);
      } else {
        // the armor is ASCII: one byte a character, made from the result's bytes in place
        lease.grow(LargeText.held(out.size(), false));
        value = out.ascii();
      }
      String to = blank(c.resultPath()) ? "payload" : c.resultPath().strip();
      try {
        return Outputs.to("out", Path.parse(to).write(in, host.json().stringNode(value)));
      } catch (IllegalArgumentException e) {
        throw new NodeError("Cannot write the result to " + to + ": " + e.getMessage(), e);
      }
    }
    byte[] result = out.take();
    String name = !blank(c.resultName()) ? c.resultName().strip() : resultName(a.name(), decrypting(c));
    Message m = in.withoutAttachment(a.name());
    if (m.attachments().containsKey(name))
      throw new NodeError(
          "The message already has an attachment named '" + Unpacking.shown(name) + "': set Result name to another name.");
    String type = decrypting(c) ? FileNodes.contentType(name) : armored(c) ? ARMOR_TYPE : AGE_TYPE;
    // the result leaves without a copy: the engine counts it as held until the message is sent
    return Outputs.to("out", m.withAttachment(lease.attachment(name, type, result)));
  }

  /** The most an age file of this much plaintext takes: header, nonce, tags, and armor. */
  static long sealedSize(long plain, boolean armor) {
    long chunks = Math.max(1, (plain + Age.CHUNK - 1) / Age.CHUNK);
    long binary = 4096 + 16 + plain + chunks * Age.TAG;
    return armor ? binary * 4 / 3 + binary / 48 + 128 : binary;
  }

  /**
   * The result's bytes, asked for from working memory on the first write (so scrypt, which runs
   * before, is alone), sized from the exact size when it is known by then ({@link Age.Sized}), else
   * from the estimate, growing by doubling.
   */
  private static final class Buffer extends OutputStream implements Age.Sized {
    private final MemoryLease lease;
    private long estimate;
    private Unpacking.Bytes bytes;

    Buffer(MemoryLease lease, long estimate) {
      this.lease = lease;
      this.estimate = estimate;
    }

    @Override
    public void expect(long exact) {
      if (bytes == null && exact >= 0) estimate = exact;
    }

    @Override
    public void write(int b) {
      write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      try {
        if (bytes == null) bytes = new Unpacking.Bytes(estimate, Integer.MAX_VALUE - 64, lease);
      } catch (NodeError e) {
        throw new Unpacking.GrowRefused(e);
      }
      bytes.write(b, off, len);
    }

    int size() {
      return bytes == null ? 0 : bytes.size();
    }

    /** The bytes as ASCII text, made from the buffer as it is (no exact copy of the bytes first). */
    String ascii() {
      return bytes == null ? "" : bytes.toString(StandardCharsets.US_ASCII);
    }

    /** The bytes as a stream, read from the buffer as it is. */
    InputStream read() {
      return bytes == null ? InputStream.nullInputStream() : bytes.read();
    }

    byte[] take() throws NodeError {
      if (bytes == null) return new byte[0];
      return bytes.take();
    }
  }

  /** Decrypted bytes as text, built in two passes over them (see {@link LargeText}). */
  private static String utf8(Buffer out, String what, MemoryLease lease) throws NodeError {
    try {
      LargeText.Measure m = LargeText.measure(strictUtf8(out.read()));
      lease.grow(m.building());
      return LargeText.build(strictUtf8(out.read()), m);
    } catch (CharacterCodingException e) {
      throw new NodeError(
          "The decrypted data of " + what + " is not valid UTF-8 text: set Input to attachment to get it as it is.", e);
    } catch (IOException e) {
      throw new NodeError("The decrypted data of " + what + " could not be read as text: " + Why.of(e), e);
    }
  }

  private static java.io.Reader strictUtf8(InputStream in) {
    return new java.io.InputStreamReader(
        in,
        StandardCharsets.UTF_8
            .newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT));
  }

  /**
   * Age text to decrypt, read as bytes without a copy: armor is ASCII, so a character is a byte; one
   * beyond Latin-1 is read as '?', which no armor has, so it is refused as armor would be.
   */
  private static final class Latin1 extends InputStream {
    private final String text;
    private int at;

    Latin1(String text) {
      this.text = text;
    }

    @Override
    public int read() {
      if (at >= text.length()) return -1;
      char ch = text.charAt(at++);
      return ch > 0xFF ? '?' : ch;
    }

    @Override
    public int read(byte[] b, int off, int len) {
      if (len == 0) return 0;
      if (at >= text.length()) return -1;
      int n = Math.min(len, text.length() - at);
      for (int i = 0; i < n; i++) {
        char ch = text.charAt(at++);
        b[off + i] = (byte) (ch > 0xFF ? '?' : ch);
      }
      return n;
    }

    @Override
    public int available() {
      return text.length() - at;
    }
  }

  private static String textAt(Message in, String path) throws NodeError {
    JsonNode v;
    try {
      v = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Property: " + e.getMessage(), e);
    }
    if (v == null || v.isMissingNode() || v.isNull()) throw new NodeError("There is no text at " + path + " in the message.");
    if (!v.isString()) throw new NodeError(path + " is not text (it is " + v.getNodeType().name().toLowerCase() + ").");
    return v.asString();
  }

  private static Attachment attachment(Message in, Config c) throws NodeError {
    Map<String, Attachment> all = in.attachments();
    String op = decrypting(c) ? "decrypt" : "encrypt";
    if (!blank(c.attachmentName())) {
      Attachment a = all.get(c.attachmentName().strip());
      if (a == null)
        throw new NodeError(
            "The message has no attachment named '"
                + Unpacking.shown(c.attachmentName().strip())
                + "'"
                + (all.isEmpty() ? "." : " (it has: " + String.join(", ", all.keySet()) + ")."));
      return a;
    }
    if (all.isEmpty())
      throw new NodeError("The message has no attachment to " + op + ". Set Input to text to " + op + " text.");
    if (all.size() > 1)
      throw new NodeError(
          "The message has "
              + all.size()
              + " attachments ("
              + String.join(", ", all.keySet())
              + "): name the one to "
              + op
              + " in Attachment.");
    return all.values().iterator().next();
  }

  /** a.pdf.age is a.pdf; a.pdf is a.pdf.age; a name without .age gets .out when decrypted. */
  static String resultName(String name, boolean decrypting) {
    if (!decrypting) return name + ".age";
    if (name.endsWith(".age") && name.length() > 4) return name.substring(0, name.length() - 4);
    return name + ".out";
  }

  // ---------------------------------------------------------------- keys

  /** Who to encrypt to: the key pair's public key, the Recipients, or the passphrase. */
  static List<Age.Recipient> recipients(Message in, Config c, NodeHost<?> host) throws NodeError {
    List<Age.Recipient> out = new ArrayList<>();
    List<String> keys = in == null ? List.of() : recipientKeys(in, c);
    if (passphrase(c)) {
      if (!keys.isEmpty())
        throw new NodeError(
            "A passphrase cannot be mixed with other recipients (as age does): empty Recipients, or use a key pair.");
      out.add(new Age.ScryptRecipient(passphraseBytes(c, host), workFactor(c), memory(host, "A lower Work factor asks for less.")));
      return out;
    }
    if (!blank(c.keyPair())) {
      AgeKeyPair k = AgeKeyPair.of(host, c.keyPair());
      out.add(new Age.X25519Recipient(Age.publicKey(k.secretKey(host, c.keyPair()))));
    }
    for (String key : keys) out.add(new Age.X25519Recipient(Age.parsePublicKey(key)));
    if (out.isEmpty())
      throw new NodeError("There is nobody to encrypt to: choose an Age key pair, or give public keys in Recipients.");
    return out;
  }

  private static final Pattern ONE_PATH = Pattern.compile("^\\s*\\{\\{\\s*([^{}]+?)\\s*\\}\\}\\s*$");

  /** The public keys Recipients give for this message, in order, each once. */
  static List<String> recipientKeys(Message in, Config c) throws NodeError {
    LinkedHashSet<String> keys = new LinkedHashSet<>();
    if (c.recipients() == null) return List.of();
    for (String entry : c.recipients()) {
      if (blank(entry)) continue;
      Matcher m = ONE_PATH.matcher(entry);
      if (m.matches()) {
        JsonNode v;
        try {
          v = Path.parse(m.group(1)).read(in);
        } catch (IllegalArgumentException e) {
          throw new NodeError("Recipients: " + e.getMessage(), e);
        }
        if (v == null || v.isMissingNode() || v.isNull())
          throw new NodeError("Recipients: there is no public key at " + m.group(1) + ".");
        if (v.isArray()) {
          for (JsonNode item : v) {
            if (!item.isString()) throw new NodeError("Recipients: an item at " + m.group(1) + " is not text.");
            split(item.asString(), keys);
          }
          continue;
        }
        if (!v.isString()) throw new NodeError("Recipients: the value at " + m.group(1) + " is not text or a list.");
        split(v.asString(), keys);
        continue;
      }
      String rendered;
      try {
        rendered = Path.render(entry, in);
      } catch (IllegalArgumentException e) {
        throw new NodeError("Recipients: " + e.getMessage(), e);
      }
      split(rendered, keys);
    }
    return new ArrayList<>(keys);
  }

  private static void split(String text, Set<String> keys) {
    for (String k : text.split("[\\s,]+")) if (!k.isBlank()) keys.add(k.strip());
  }

  /** What opens the data: the key pair's secret key, or the passphrase. */
  static List<Age.Identity> identities(Config c, NodeHost<?> host) throws NodeError {
    if (passphrase(c))
      return List.of(
          new Age.ScryptIdentity(passphraseBytes(c, host), largestWorkFactor(c), memory(host, "A lower Largest work factor asks for less.")));
    if (blank(c.keyPair())) throw new NodeError("Choose the Age key pair whose secret key decrypts the data.");
    AgeKeyPair k = AgeKeyPair.of(host, c.keyPair());
    return List.of(new Age.X25519Identity(k.secretKey(host, c.keyPair())));
  }

  private static byte[] passphraseBytes(Config c, NodeHost<?> host) throws NodeError {
    if (blank(c.passphrase())) throw new NodeError("Choose the Secret key service that holds the passphrase.");
    SecretKey k = SecretKey.of(host, c.passphrase());
    return k.sharedSecret();
  }

  /** scrypt's memory, asked for from the server's working memory, waiting for room. */
  private static Age.Memory memory(NodeHost<?> host, String hint) {
    return bytes -> WorkWait.reserve(host.memory(), bytes, hint);
  }

  // ---------------------------------------------------------------- streams

  @Override
  public void onStream(StreamIn in, StreamOuts outs, StreamHost<Config> host) throws Exception {
    Config c = host.config();
    StreamInfo info = in.info();
    String name = info == null ? null : info.name();
    try {
      if (decrypting(c)) {
        InputStream plain = Age.decrypt(in.body(), identities(c, host));
        String outName = name == null ? null : resultName(name, true);
        OutputStream out = outs.open("stream", new StreamInfo(outName, outName == null ? null : FileNodes.contentType(outName), -1));
        plain.transferTo(out);
      } else {
        OutputStream out =
            outs.open("stream", new StreamInfo(name == null ? null : name + ".age", armored(c) ? ARMOR_TYPE : AGE_TYPE, -1));
        try (OutputStream sealer = Age.encrypt(out, recipients(in.origin(), c, host), armored(c))) {
          in.body().transferTo(sealer);
        }
      }
    } catch (StreamFailed e) {
      throw e;
    } catch (Age.Failed e) {
      throw new NodeError(about(e, "the stream"), e);
    }
  }

  // ---------------------------------------------------------------- shared

  /** A failure's words with what failed: "... cut short (the attachment a.age)." */
  static String about(Age.Failed e, String what) {
    String m = e.getMessage();
    if (m.endsWith(".")) m = m.substring(0, m.length() - 1);
    return m + " (" + what + ").";
  }

  static boolean decrypting(Config c) {
    return "decrypt".equals(c.operation());
  }

  static boolean passphrase(Config c) {
    return "passphrase".equals(c.keyFrom());
  }

  private static boolean armored(Config c) {
    return "armor".equals(c.armor());
  }

  static int workFactor(Config c) {
    return c.workFactor() == null ? DEFAULT_WORK_FACTOR : c.workFactor();
  }

  static int largestWorkFactor(Config c) {
    return c.largestWorkFactor() == null ? DEFAULT_LARGEST_WORK_FACTOR : c.largestWorkFactor();
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  private static boolean blankList(List<String> l) {
    return l == null || l.stream().allMatch(Encrypt::blank);
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (c.operation() != null && !OPERATIONS.contains(c.operation()))
      problems.add(Problem.error("operation", "Choose encrypt or decrypt."));
    if (c.keyFrom() != null && !List.of("key-pair", "passphrase").contains(c.keyFrom()))
      problems.add(Problem.error("keyFrom", "Choose key-pair or passphrase."));
    if (c.armor() != null && !List.of("binary", "armor").contains(c.armor()))
      problems.add(Problem.error("armor", "Choose binary or armor."));
    if (c.input() != null && !List.of("attachment", "text").contains(c.input()))
      problems.add(Problem.error("input", "Choose attachment or text."));
    if (passphrase(c)) {
      if (blank(c.passphrase()))
        problems.add(Problem.error("passphrase", "Choose the Secret key service that holds the passphrase."));
      if (!decrypting(c) && !blankList(c.recipients()))
        problems.add(
            Problem.error(
                "recipients", "A passphrase cannot be mixed with other recipients (as age does): empty Recipients, or use a key pair."));
    } else if (blank(c.keyPair()) && (decrypting(c) || blankList(c.recipients()))) {
      problems.add(
          Problem.error(
              "keyPair",
              decrypting(c)
                  ? "Choose the Age key pair whose secret key decrypts the data."
                  : "Choose an Age key pair, or give public keys in Recipients."));
    }
    if (!decrypting(c) && c.recipients() != null) {
      for (String r : c.recipients()) {
        if (blank(r)) continue;
        if (r.contains("{{")) Paths.checkTemplate("recipients", r, problems);
        else
          for (String k : r.split("[\\s,]+")) {
            if (k.isBlank()) continue;
            try {
              Age.parsePublicKey(k);
            } catch (NodeError e) {
              problems.add(Problem.error("recipients", e.getMessage()));
            }
          }
      }
    }
    if ("text".equals(c.input())) {
      if (!blank(c.property())) Paths.checkPath("property", c.property(), problems);
      if (!blank(c.resultPath())) {
        Paths.checkPath("resultPath", c.resultPath(), problems);
        if (Path.isValid(c.resultPath().strip())
            && !Set.of("payload", "tags", "priority").contains(Path.parse(c.resultPath().strip()).root()))
          problems.add(Problem.error("resultPath", "Only payload, tags and priority can be written: " + c.resultPath()));
      }
    } else if (!blank(c.resultName())) {
      String bad = Unpacking.badName(c.resultName().strip());
      if (bad != null) problems.add(Problem.error("resultName", "The name is refused because " + bad + "."));
    }
    for (var f : List.of(Map.entry("workFactor", c.workFactor() == null ? DEFAULT_WORK_FACTOR : c.workFactor()),
        Map.entry("largestWorkFactor", c.largestWorkFactor() == null ? DEFAULT_LARGEST_WORK_FACTOR : c.largestWorkFactor()))) {
      if (f.getValue() < MIN_WORK_FACTOR || f.getValue() > MAX_WORK_FACTOR)
        problems.add(Problem.error(f.getKey(), "The work factor is " + MIN_WORK_FACTOR + " to " + MAX_WORK_FACTOR + "."));
      else if (passphrase(c) && (f.getKey().equals("workFactor") != decrypting(c)) && draft != null) {
        long needs = Scrypt.memory(1L << f.getValue(), 8);
        long memory = draft.workingMemory();
        if (memory > 0 && needs > memory)
          problems.add(
              Problem.warning(
                  f.getKey(),
                  "scrypt at 2^"
                      + f.getValue()
                      + " needs "
                      + Sizes.words(Scrypt.arrayBytes(1L << f.getValue(), 8))
                      + ", more than the "
                      + Sizes.words(memory)
                      + " of working memory this server gives a node while others hold memory:"
                      + " it runs only when nothing else is using it, or is refused in words."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.none();
  }
}
