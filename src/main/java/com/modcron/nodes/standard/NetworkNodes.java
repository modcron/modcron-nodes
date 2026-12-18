// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.Framing;
import com.modcron.node.Message;
import com.modcron.node.Network;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.TcpConnection;
import com.modcron.node.TcpOptions;
import com.modcron.node.TlsTrust;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;

/**
 * What TCP Out, TCP Request and UDP Out share: the settings of a device and its framing, the bytes
 * to send taken from a message, the connection a node keeps, and what a simulated run shows.
 */
final class NetworkNodes {
  /**
   * One header at a headers object. Set-Cookie is always a list of its values, each kept whole (a
   * joined text cannot be taken apart again when a value holds a comma, as a cookie's date does);
   * every other header is text, its repeats joined with ", ".
   */
  static void putHeader(
      tools.jackson.databind.node.ObjectNode headers, String name, java.util.List<String> values) {
    if (name.equalsIgnoreCase("set-cookie")) {
      var list = headers.putArray(name);
      values.forEach(list::add);
    } else {
      headers.put(name, String.join(", ", values));
    }
  }

  static final String ENCODING_UTF_8 = "UTF-8";
  static final List<String> ENCODINGS =
      List.of(ENCODING_UTF_8, "ISO-8859-1", "Windows-1252", "US-ASCII", "UTF-16");

  static final String FRAMING_LINES = "lines";
  static final String FRAMING_DELIMITER = "delimiter";
  static final String FRAMING_FIXED = "fixed length";
  static final String FRAMING_PREFIX = "length prefix";
  static final String FRAMING_WHATEVER = "whatever arrives";
  static final List<String> FRAMINGS =
      List.of(FRAMING_LINES, FRAMING_DELIMITER, FRAMING_FIXED, FRAMING_PREFIX, FRAMING_WHATEVER);

  /** How much of what would be sent a simulated run shows. */
  static final int PREVIEW_BYTES = 200;

  static final int DEFAULT_MAX_FRAME_KIB = 1024;
  static final int MAX_FRAME_KIB = 16 * 1024;

  /**
   * A listening node's default largest frame, and what a socket allows unless the operator raised
   * it.
   */
  static final int SOCKET_FRAME_KIB = 64;

  static final double DEFAULT_CONNECT_SECONDS = 10;
  static final double DEFAULT_READ_SECONDS = 30;
  static final double DEFAULT_WRITE_SECONDS = 30;
  static final double DEFAULT_QUIET_SECONDS = 0.5;

  // Help shared by the three node types.
  static final String HOST_HELP =
      "The device's name or address, as fixed text such as plc.local or 192.168.1.20 (no {{path}}:"
          + " the deploy counts the connection from it).";
  static final String PORT_HELP = "The device's TCP port, 1 to 65535.";
  static final String UDP_PORT_HELP = "The device's UDP port, 1 to 65535.";
  static final String TLS_HELP =
      "Speak TLS. The device's certificate is checked against the authorities this "
      + "server trusts (Java's own, or one in modcron.tls.extra-certificates) and "
      + "its name against Host.\n\n"
      + "So a device with a self-signed certificate is refused until its certificate "
      + "is put there, or 'Don't check the server's certificate' is on.";
  static final String SKIP_TLS_HELP =
      "Off (the default): the device's certificate is checked, as TLS says. On: it is not checked"
          + " at all (any issuer, self-signed, expired, any name), for a device whose certificate"
          + " cannot be put in the server's trusted authorities. Anyone on the network path could"
          + " then read or change what is sent and answered. The draft check and the node log say"
          + " so.";
  static final String SEND_HELP =
      "Where the data to send is in the message; payload by default.\n\n"
      + "- A string is sent as text in Encoding.\n"
      + "- An attachment (attachments.name) or an object {bytes: <base64 text>} is "
      + "sent as raw bytes.\n"
      + "- Any other value is sent as its JSON text.\n\n"
      + "A missing value is an error.";
  static final String ENCODING_HELP =
      "How text is turned into bytes (and, for an answer, bytes into text): UTF-8, ISO-8859-1,"
          + " Windows-1252, US-ASCII or UTF-16 (big-endian, no byte order mark). A character the"
          + " encoding cannot hold is an error.";
  static final String FRAMING_HELP =
      "How the stream is cut into frames. The frame never includes the framing's "
      + "own end or length.\n\n"
      + "- lines: a text protocol where each message is a line, such as 'PING' "
      + "answered by 'PONG' (LF is added on sending; on reading a CR before the LF "
      + "is dropped).\n"
      + "- delimiter: frames ending in chosen bytes, such as hex 03 (ETX) or the "
      + "text \\r\\n.\n"
      + "- fixed length: every frame the same size, such as an 8-byte reading; "
      + "nothing is added on sending.\n"
      + "- length prefix: the frame starts with its length in 1, 2 or 4 bytes "
      + "(big-endian), as a typical industrial device does with 2: the bytes 00 05 "
      + "then 5 bytes of data.\n"
      + "- whatever arrives: for a stream with no framing of its own, one frame is a "
      + "burst of bytes, ended when the device has been quiet for Quiet time; on "
      + "sending the bytes go as they are.";
  static final String DELIMITER_HELP =
      "The bytes that end a frame, for example ETX. Not part of the data on "
      + "reading; added on sending.\n\n"
      + "As text: \\r, \\n, \\t, \\0 and \\\\ stand for themselves, and the text is "
      + "encoded in Encoding. As hex: pairs of digits, such as 03 or 0d 0a.";
  static final String DELIMITER_AS_HELP = "Whether Delimiter is written as text or as hex digits.";
  static final String FIXED_HELP = "The exact size of every frame, in bytes.";
  static final String PREFIX_BYTES_HELP =
      "How many bytes the length takes at the start of a frame: 1, 2 or 4 (big-endian, such as"
          + " 00 05 for five bytes of data in 2). The data is what follows the length.";
  static final String PREFIX_INCLUDES_HELP =
      "Switch on when the length counts its own bytes too (00 07 for five bytes of data in 2).";
  static final String QUIET_HELP =
      "For 'whatever arrives': how long the device must be quiet, in seconds, before what has"
          + " arrived counts as one frame.";
  static final String MAX_FRAME_HELP =
      "The largest frame, in KB: 1024 (1 MB) by default, at most 16384 (16 MB). A device that"
          + " sends more without ending a frame is cut off and the connection closed; a frame to"
          + " send that is larger goes to the error output.";
  static final String CLOSE_HELP =
      "Close the connection after each message. Off: it stays open between messages, and is made"
          + " again on the next message after it is lost.";
  static final String CONNECT_HELP = "How long making the connection may take, in seconds.";
  static final String READ_HELP =
      "How long to wait for a whole frame, in seconds, from the start of the request.";
  static final String WRITE_HELP = "How long writing may wait for a slow device, in seconds.";

  private NetworkNodes() {}

  // ---------------------------------------------------------------- text

  static Charset charset(String name) {
    if (name == null || name.isBlank()) return StandardCharsets.UTF_8;
    return switch (name) {
      case ENCODING_UTF_8 -> StandardCharsets.UTF_8;
      case "ISO-8859-1" -> StandardCharsets.ISO_8859_1;
      case "Windows-1252" -> Charset.forName("windows-1252");
      case "US-ASCII" -> StandardCharsets.US_ASCII;
      case "UTF-16" -> StandardCharsets.UTF_16BE;
      default ->
          throw new IllegalArgumentException(
              "Unknown encoding '"
                  + name
                  + "': choose one of "
                  + String.join(", ", ENCODINGS)
                  + ".");
    };
  }

  static String encodingProblem(String name) {
    if (name == null || name.isBlank() || ENCODINGS.contains(name)) return null;
    return "Choose one of " + String.join(", ", ENCODINGS) + ".";
  }

  static byte[] encode(String text, String encoding) throws NodeError {
    Charset cs = charset(encoding);
    try {
      ByteBuffer b =
          cs.newEncoder()
              .onMalformedInput(CodingErrorAction.REPORT)
              .onUnmappableCharacter(CodingErrorAction.REPORT)
              .encode(CharBuffer.wrap(text));
      byte[] out = new byte[b.remaining()];
      b.get(out);
      return out;
    } catch (CharacterCodingException e) {
      throw new NodeError(
          "The text has a character that "
              + (encoding == null || encoding.isBlank() ? ENCODING_UTF_8 : encoding)
              + " cannot hold: "
              + e.getMessage(),
          e);
    }
  }

  /** Bytes as text; bytes that are not valid in the encoding are replaced, and counted. */
  static String decode(byte[] bytes, String encoding, int[] replaced) {
    var decoder =
        charset(encoding)
            .newDecoder()
            .onMalformedInput(CodingErrorAction.REPLACE)
            .onUnmappableCharacter(CodingErrorAction.REPLACE);
    try {
      String s = decoder.decode(ByteBuffer.wrap(bytes)).toString();
      if (replaced != null) {
        int n = 0;
        for (int i = 0; i < s.length(); i++) if (s.charAt(i) == '\uFFFD') n++;
        replaced[0] = n;
      }
      return s;
    } catch (CharacterCodingException e) {
      throw new IllegalStateException(e);
    }
  }

  // ------------------------------------------------------- data to send

  /** What a message sends: the bytes, and whether they began as text. */
  record Outgoing(byte[] bytes, boolean text) {}

  private static final Pattern ATTACHMENT_PATH =
      Pattern.compile("attachments(?:\\.([A-Za-z_][A-Za-z0-9_-]*)|\\[\"([^\"]+)\"\\])");

  static void checkSend(String path, List<Problem> problems) {
    Paths.checkPath("send", path == null || path.isBlank() ? "payload" : path, problems);
  }

  static Outgoing outgoing(Message in, String sendPath, String encoding) throws NodeError {
    String path = sendPath == null || sendPath.isBlank() ? "payload" : sendPath.strip();
    Matcher m = ATTACHMENT_PATH.matcher(path);
    if (m.matches()) {
      String name = m.group(1) != null ? m.group(1) : m.group(2);
      Attachment a = in.attachments().get(name);
      if (a == null) throw new NodeError("The message has no attachment named " + name + ".");
      return new Outgoing(a.copyBytes(), false);
    }
    JsonNode value;
    try {
      value = Path.parse(path).read(in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad Send path: " + e.getMessage(), e);
    }
    if (value == null || value.isNull()) throw new NodeError("There is no value at " + path + ".");
    if (value.isString()) return new Outgoing(encode(value.asString(), encoding), true);
    if (value.isObject() && value.size() == 1 && value.get("bytes") != null) {
      JsonNode b = value.get("bytes");
      if (!b.isString()) throw new NodeError("{bytes} at " + path + " must be base64 text.");
      try {
        return new Outgoing(Base64.getMimeDecoder().decode(b.asString()), false);
      } catch (IllegalArgumentException e) {
        throw new NodeError("{bytes} at " + path + " is not valid base64: " + e.getMessage(), e);
      }
    }
    return new Outgoing(encode(value.toString(), encoding), true);
  }

  // ----------------------------------------------------------- the device

  /** The host as the config gives it, trimmed. */
  static String hostOf(String host) {
    return host == null ? "" : host.strip();
  }

  static void checkHost(String host, List<Problem> problems) {
    String h = hostOf(host);
    if (h.isEmpty()) {
      problems.add(Problem.error("host", "A host is required."));
      return;
    }
    if (h.contains("{{")) {
      problems.add(
          Problem.error(
              "host",
              "The host is fixed text: {{path}} does not work here, because the deploy counts the"
                  + " connection from it."));
    } else if (h.chars().anyMatch(Character::isWhitespace) || h.contains("/")) {
      problems.add(Problem.error("host", "A host is a name or an address, such as plc.local."));
    } else if (h.indexOf(':') >= 0 && h.indexOf(':') == h.lastIndexOf(':')) {
      problems.add(Problem.error("host", "Write the port in Port, not in Host."));
    }
  }

  static void checkPort(Integer port, List<Problem> problems) {
    if (port == null || port < 1 || port > 65535) {
      problems.add(Problem.error("port", "A port is required: 1 to 65535."));
    }
  }

  static boolean deviceFits(String host, Integer port) {
    List<Problem> p = new java.util.ArrayList<>();
    checkHost(host, p);
    checkPort(port, p);
    return p.isEmpty();
  }

  /** Where it connects, as the error words say it: host:port. */
  static String target(String host, int port) {
    return hostOf(host) + ":" + port;
  }

  // ------------------------------------------------------------- TCP

  /** The TCP side of a node's settings, as the config gives them (null: the default). */
  record Tcp(
      String host,
      Integer port,
      Boolean tls,
      Boolean skipTlsChecks,
      String encoding,
      String framing,
      String delimiter,
      String delimiterAs,
      Integer fixedBytes,
      String prefixBytes,
      Boolean prefixIncludesHeader,
      Double quietSeconds,
      Integer maxFrameKib,
      Double connectSeconds,
      Double readSeconds,
      Double writeSeconds) {

    boolean tlsOn() {
      return Boolean.TRUE.equals(tls);
    }

    /** For a simulated run's line: "", " with TLS", or " with TLS, not checking its certificate". */
    String tlsWords() {
      if (!tlsOn()) return "";
      return trust() == TlsTrust.UNVERIFIED
          ? " with TLS, not checking its certificate"
          : " with TLS";
    }

    /** Whether the device's certificate is checked: unless the option is on, with TLS. */
    TlsTrust trust() {
      return tlsOn() && Boolean.TRUE.equals(skipTlsChecks)
          ? TlsTrust.UNVERIFIED
          : TlsTrust.VERIFIED;
    }

    String framingName() {
      return framing == null || framing.isBlank() ? FRAMING_LINES : framing;
    }

    int maxFrameBytes() {
      return (maxFrameKib == null ? DEFAULT_MAX_FRAME_KIB : maxFrameKib) * 1024;
    }

    int headerBytes() {
      return prefixBytes == null || prefixBytes.isBlank() ? 2 : Integer.parseInt(prefixBytes);
    }

    void check(List<Problem> problems, boolean reads) {
      checkHost(host, problems);
      checkPort(port, problems);
      checkFraming(problems, reads);
    }

    /** The encoding, the framing and the largest frame, without the device. */
    void checkFraming(List<Problem> problems, boolean reads) {
      String e = encodingProblem(encoding);
      if (e != null) problems.add(Problem.error("encoding", e));
      if (!FRAMINGS.contains(framingName())) {
        problems.add(
            Problem.error("framing", "Choose one of " + String.join(", ", FRAMINGS) + "."));
      }
      if (maxFrameKib != null && (maxFrameKib < 1 || maxFrameKib > MAX_FRAME_KIB)) {
        problems.add(
            Problem.error("maxFrameKib", "The largest frame is 1 to " + MAX_FRAME_KIB + " KB."));
      }
      switch (framingName()) {
        case FRAMING_DELIMITER -> {
          try {
            delimiterBytes();
          } catch (IllegalArgumentException ex) {
            problems.add(Problem.error("delimiter", ex.getMessage()));
          }
        }
        case FRAMING_FIXED -> {
          if (fixedBytes == null || fixedBytes < 1) {
            problems.add(
                Problem.error("fixedBytes", "A frame length of at least 1 byte is required."));
          } else if (fixedBytes > maxFrameBytes()) {
            problems.add(
                Problem.error(
                    "fixedBytes", "A fixed frame cannot be larger than the largest frame."));
          }
        }
        case FRAMING_PREFIX -> {
          if (prefixBytes != null
              && !prefixBytes.isBlank()
              && !List.of("1", "2", "4").contains(prefixBytes)) {
            problems.add(Problem.error("prefixBytes", "The length takes 1, 2 or 4 bytes."));
          }
        }
        case FRAMING_WHATEVER -> {
          if (reads && quietSeconds != null && quietSeconds <= 0) {
            problems.add(Problem.error("quietSeconds", "The quiet time is above 0 seconds."));
          }
        }
        default -> {}
      }
      limit("connectSeconds", connectSeconds, problems);
      limit("writeSeconds", writeSeconds, problems);
      if (reads) limit("readSeconds", readSeconds, problems);
    }

    private static void limit(String field, Double v, List<Problem> problems) {
      if (v != null && !(v > 0)) {
        problems.add(Problem.error(field, "A time limit is above 0 seconds."));
      }
    }

    byte[] delimiterBytes() {
      String d = delimiter == null ? "" : delimiter;
      if (d.isEmpty()) throw new IllegalArgumentException("A delimiter is required.");
      if ("hex".equals(delimiterAs)) return parseHex(d);
      try {
        byte[] b = encode(unescape(d), encoding);
        if (b.length == 0) throw new IllegalArgumentException("A delimiter is required.");
        return b;
      } catch (NodeError ex) {
        throw new IllegalArgumentException(ex.getMessage());
      }
    }

    /** Throws {@link IllegalArgumentException} naming what is wrong with the settings. */
    Framing framingValue() {
      return switch (framingName()) {
        case FRAMING_DELIMITER -> Framing.delimiter(delimiterBytes());
        case FRAMING_FIXED -> {
          if (fixedBytes == null) throw new IllegalArgumentException("A frame length is required.");
          yield Framing.fixed(fixedBytes);
        }
        case FRAMING_PREFIX ->
            Framing.lengthPrefix(headerBytes(), true, Boolean.TRUE.equals(prefixIncludesHeader));
        case FRAMING_WHATEVER ->
            Framing.whateverArrives(
                seconds(quietSeconds == null ? DEFAULT_QUIET_SECONDS : quietSeconds));
        default -> Framing.lines();
      };
    }

    TcpOptions options() throws NodeError {
      try {
        return new TcpOptions(
            tlsOn(),
            seconds(connectSeconds == null ? DEFAULT_CONNECT_SECONDS : connectSeconds),
            seconds(readSeconds == null ? DEFAULT_READ_SECONDS : readSeconds),
            seconds(writeSeconds == null ? DEFAULT_WRITE_SECONDS : writeSeconds),
            framingValue(),
            maxFrameBytes());
      } catch (IllegalArgumentException e) {
        throw new NodeError("The settings cannot be used: " + e.getMessage(), e);
      }
    }

    List<ConnectionNeed> needs() {
      return deviceFits(host, port)
          ? List.of(ConnectionNeed.tcp(hostOf(host), port, tlsOn()))
          : List.of();
    }

    /** The data as it goes on the wire: with the framing's own end, or its length in front. */
    byte[] frame(byte[] body) throws NodeError {
      Framing f;
      try {
        f = framingValue();
      } catch (IllegalArgumentException e) {
        throw new NodeError("The settings cannot be used: " + e.getMessage(), e);
      }
      ByteArrayOutputStream out = new ByteArrayOutputStream(body.length + 8);
      long limit = maxFrameBytes();
      if (body.length > limit) {
        throw new NodeError(
            "The data to send is "
                + Sizes.words(body.length)
                + ", more than the largest frame of "
                + Sizes.words(limit)
                + ".");
      }
      switch (f) {
        case Framing.Lines l -> {
          out.writeBytes(body);
          out.write('\n');
        }
        case Framing.Delimiter d -> {
          out.writeBytes(body);
          out.writeBytes(d.delimiter());
        }
        case Framing.Fixed x -> {
          // a frame of another size would put the device out of step for every later frame
          if (body.length != x.bytes()) {
            throw new NodeError(
                "Fixed length is "
                    + Sizes.words(x.bytes())
                    + "; this message has "
                    + body.length
                    + ".");
          }
          out.writeBytes(body);
        }
        case Framing.LengthPrefix p -> {
          long length = body.length + (p.includesHeader() ? p.headerBytes() : 0);
          long max = p.headerBytes() == 4 ? Integer.MAX_VALUE : (1L << (8 * p.headerBytes())) - 1;
          if (length > max) {
            throw new NodeError(
                "The data to send ("
                    + Sizes.words(body.length)
                    + ") is too long for a length of "
                    + p.headerBytes()
                    + (p.headerBytes() == 1 ? " byte" : " bytes")
                    + ".");
          }
          for (int i = p.headerBytes() - 1; i >= 0; i--)
            out.write((int) (length >> (8 * i)) & 0xFF);
          out.writeBytes(body);
        }
        case Framing.WhateverArrives w -> out.writeBytes(body);
      }
      return out.toByteArray();
    }

    /** The framing in words, for the preview. */
    String describeFraming() {
      try {
        return switch (framingValue()) {
          case Framing.Lines l -> "lines";
          case Framing.Delimiter d -> "delimiter " + hex(d.delimiter());
          case Framing.Fixed x -> "fixed length, " + x.bytes() + " bytes";
          case Framing.LengthPrefix p ->
              "length prefix, "
                  + p.headerBytes()
                  + (p.headerBytes() == 1 ? " byte" : " bytes")
                  + (p.includesHeader() ? ", counting itself" : "");
          case Framing.WhateverArrives w ->
              "whatever arrives, quiet for " + w.idle().toMillis() + " ms";
        };
      } catch (IllegalArgumentException e) {
        return framingName();
      }
    }
  }

  static Duration seconds(double s) {
    return Duration.ofNanos(Math.max(1, Math.round(s * 1_000_000_000d)));
  }

  // ------------------------------------------------- the node's connection

  /**
   * The one connection of a node: kept between messages, made again after it is lost, closed at
   * once by {@link #close()}. A node has one worker, so it is never used by two threads at a time.
   */
  static final class Link {
    private final NodeHost<?> host;
    private final String hostName;
    private final int port;
    private final TcpOptions options;
    private final TlsTrust trust;
    private volatile TcpConnection connection;
    private volatile long lastUsed = System.nanoTime();

    /** A kept connection is looked at for a close only after this long unused. */
    static final long LOOK_AFTER_IDLE_NANOS = 200_000_000L;

    Link(NodeHost<?> host, String hostName, int port, TcpOptions options, TlsTrust trust) {
      this.host = host;
      this.hostName = hostName;
      this.port = port;
      this.options = options;
      this.trust = trust;
    }

    /**
     * The open connection, made if there is none or the peer has closed it. Throws {@link
     * com.modcron.node.NotWhenSimulating} when simulated.
     */
    TcpConnection get() throws NodeError {
      return get(false);
    }

    /**
     * As {@link #get()}; with {@code look}, a connection kept from an earlier message is also
     * looked at for a close by the peer (Node API 0.7), and made again if it has one, so a message
     * is not written to a connection the device already closed. For a node that nothing else reads
     * the connection of: the look reads it.
     */
    TcpConnection get(boolean look) throws NodeError {
      TcpConnection c = connection;
      long now = System.nanoTime();
      // the look costs about a millisecond: only after a pause, when a device may have closed
      boolean idle = now - lastUsed > LOOK_AFTER_IDLE_NANOS;
      lastUsed = now;
      if (c != null && c.isOpen() && !(look && idle && c.peerClosed())) return c;
      drop();
      Network network = host.network();
      c = network.connect(hostName, port, options, trust);
      connection = c;
      return c;
    }

    /** Closes the connection; the next message makes a new one. */
    void drop() {
      TcpConnection c = connection;
      connection = null;
      if (c != null) c.close();
    }

    void close() {
      drop();
    }
  }

  // --------------------------------------------------------------- preview

  /** What a simulated run says it would have sent: first {@link #PREVIEW_BYTES} bytes as text or hex. */
  record Preview(String as, String start, int bytes, boolean cut) {}

  /**
   * The secret a send or text path reads ({@code secrets.name}), or null. Its value is sent as it is,
   * but never previewed: a preview cut short, escaped or in hex is not the value the engine blanks.
   */
  static String secretAt(String path) {
    if (path == null || path.isBlank()) return null;
    try {
      com.modcron.node.Path p = com.modcron.node.Path.parse(path.strip());
      return p.isSecret() ? p.secretName() : null;
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /** As {@link #preview(byte[], Charset)}, showing {@code ‹secret name›} when the bytes are a secret's. */
  static Preview preview(byte[] sent, Charset cs, String secret) {
    if (secret == null) return preview(sent, cs);
    return new Preview("text", com.modcron.node.Path.shownSecret(secret), sent.length, false);
  }

  static Preview preview(byte[] sent, Charset cs) {
    int n = Math.min(sent.length, PREVIEW_BYTES);
    boolean cut = n < sent.length;
    String text = null;
    // do not cut a character in two
    for (int end = n; end >= Math.max(0, n - 4) && text == null; end--) {
      try {
        String s =
            cs.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(sent, 0, end))
                .toString();
        if (readable(s)) text = s;
        else break;
      } catch (CharacterCodingException e) {
        // try a shorter cut
      }
    }
    if (text != null) {
      return new Preview("text", escapeLineEnds(text), sent.length, cut);
    }
    return new Preview("hex", hex(java.util.Arrays.copyOf(sent, n)), sent.length, cut);
  }

  private static boolean readable(String s) {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '\r' || c == '\n' || c == '\t') continue;
      if (c < 0x20 || c == 0x7f) return false;
    }
    return true;
  }

  static String escapeLineEnds(String s) {
    return s.replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t");
  }

  static String hex(byte[] b) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < b.length; i++) {
      if (i > 0) sb.append(' ');
      sb.append(String.format(Locale.ROOT, "%02x", b[i] & 0xFF));
    }
    return sb.toString();
  }

  /** Words for the log of a simulated run. */
  static String wouldSend(String what, Preview p) {
    return "Simulated: nothing is sent. "
        + what
        + " "
        + Sizes.words(p.bytes())
        + ", "
        + (p.cut() ? "the first " + PREVIEW_BYTES + " as " : "as ")
        + p.as()
        + ": "
        + p.start();
  }

  // ---------------------------------------------------------- small parsers

  static String unescape(String s) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c != '\\') {
        sb.append(c);
        continue;
      }
      if (i + 1 >= s.length())
        throw new IllegalArgumentException("A delimiter cannot end in a backslash.");
      char n = s.charAt(++i);
      switch (n) {
        case 'r' -> sb.append('\r');
        case 'n' -> sb.append('\n');
        case 't' -> sb.append('\t');
        case '0' -> sb.append('\0');
        case '\\' -> sb.append('\\');
        default ->
            throw new IllegalArgumentException(
                "In a delimiter, \\" + n + " is not known: use \\r, \\n, \\t, \\0 or \\\\.");
      }
    }
    return sb.toString();
  }

  static byte[] parseHex(String s) {
    String t = s.replaceAll("(?i)0x", "").replaceAll("[\\s,:-]", "");
    if (t.isEmpty() || t.length() % 2 != 0 || !t.matches("[0-9a-fA-F]+")) {
      throw new IllegalArgumentException(
          "Hex is pairs of digits, such as 03 or 0d 0a; this is not: " + s);
    }
    byte[] b = new byte[t.length() / 2];
    for (int i = 0; i < b.length; i++)
      b[i] = (byte) Integer.parseInt(t.substring(2 * i, 2 * i + 2), 16);
    return b;
  }
}
