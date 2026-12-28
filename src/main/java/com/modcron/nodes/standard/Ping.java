// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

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
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "ping",
    name = "Ping",
    category = "network",
    icon = "radar",
    simulateSafe = false,
    description =
        """
        Sends ICMP echo requests (ping) to a host and writes what came back to the result \
        path. A host that does not answer is a normal result (reachable false, 100% loss).

        ## Output

        The result has `host`, `address`, `method`, `reachable`, `transmitted`, `received`, \
        `lossPercent`, `replies` (each round-trip time in milliseconds) and `rttMin`, \
        `rttAvg`, `rttMax`, `rttMdev` (milliseconds, absent when nothing came back).

        A host that does not answer leaves by 'out', unless 'Treat no reply as an error' is on.

        ## What it does

        Java cannot send ICMP without privileges, so the node runs the system's ping command \
        (never through a shell; the host is looked up first and only its address is passed on) \
        and reads its report; 'method' says 'system-ping'.

        Where there is no usable ping command it falls back to Java's InetAddress.isReachable \
        and 'method' says 'java-isreachable': that sends ICMP only if the server has the \
        privilege. Otherwise it is not a ping but a test with a TCP connection to port 7: a host \
        that answers a ping can show as not reachable, for example behind a firewall. Its times \
        include the node's own overhead.

        In that case the node log says why the system's ping could not be used: it could not be \
        started, it is not allowed to open its socket, or it gave no report (with its exit \
        code). That is one info line after each start of the node, and it does not quote what \
        ping printed, which can name the host. The server needs a ping command that it is allowed to run. With Docker, no \
        setting is needed. In rootless podman, start the container with \
        --sysctl net.ipv4.ping_group_range="10001 10001": the range must include the group the \
        server runs as, which is 10001 in the Modcron image.

        ## Errors

        A host name that cannot be looked up, a bad count or an interrupted ping go to the \
        error output with the message unchanged.

        ## Good to know

        The pings really are sent even when simulated, so this node is not safe to simulate.""")
public class Ping implements ProcessNode<Ping.Config> {

  public record Config(
      @Field(
              intoMessage = true,
              label = "Host",
              kind = FieldKind.TEXT,
              required = true,
              templates = true,
              help = "A host name or an IP address. May use {{path}}.")
          String host,
      @Field(
              label = "Count",
              kind = FieldKind.NUMBER,
              defaultValue = "4",
              help = "How many echo requests to send, 1 to 100.")
          Integer count,
      @Field(
              label = "Ping time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "2",
              help =
                  "How long to wait for each reply. The whole node can take up to count times"
                      + " (this limit plus the interval).")
          Integer timeoutSeconds,
      @Field(
              label = "Interval (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "1",
              help =
                  "The wait between two requests. The system's ping does not accept less than 0.2"
                      + " seconds without privileges, so smaller values are raised to 0.2.")
          Double intervalSeconds,
      @Field(
              label = "Treat no reply as an error",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off: a host that does not answer leaves by 'out' with reachable false. On: it"
                      + " goes to the error output, with the result written at the result path.")
          Boolean noReplyIsError,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "Where the result is written. Must be under payload, or the payload itself.")
          String resultPath) {}

  static final int MAX_COUNT = 100;

  private final String command;

  /** Whether this start of the node has said in its log that it uses the fallback. */
  private final AtomicBoolean fallbackSaid = new AtomicBoolean();

  public Ping() {
    this("ping");
  }

  /** For tests: the name of the ping command to run. */
  Ping(String command) {
    this.command = command;
  }

  /** What a ping run found. */
  record Report(
      int transmitted,
      int received,
      List<Double> replies,
      Double min,
      Double avg,
      Double max,
      Double mdev) {}

  @Override
  public void start(NodeHost<Config> host) {
    fallbackSaid.set(false);
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String name;
    try {
      name = Path.render(c.host() == null ? "" : c.host(), in).strip();
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad host: " + e.getMessage(), e);
    }
    if (name.isEmpty()) {
      throw new NodeError("There is no host to ping");
    }
    int count = c.count() == null ? 4 : c.count();
    if (count < 1 || count > MAX_COUNT) {
      throw new NodeError("The count must be 1 to " + MAX_COUNT);
    }
    int timeout = c.timeoutSeconds() == null ? 2 : Math.max(1, c.timeoutSeconds());
    double interval = Math.max(0.2, c.intervalSeconds() == null ? 1.0 : c.intervalSeconds());
    InetAddress address;
    try {
      if (name.startsWith("-") || name.chars().anyMatch(ch -> ch <= ' ')) {
        throw new UnknownHostException(name);
      }
      address = InetAddress.getByName(name);
    } catch (UnknownHostException e) {
      String shown = Paths.shown(c.host(), in, name);
      // the failure's own words name the host: kept only when nothing secret is in it
      throw new NodeError("Cannot find the host " + shown, shown.equals(name) ? e : null);
    }

    String method = "system-ping";
    Report report;
    try {
      report = runSystemPing(address, count, timeout, interval);
    } catch (IOException e) {
      sayFallback(host, e.getMessage());
      method = "java-isreachable";
      report = runReachable(address, count, timeout, interval, host::sleep);
    }

    ObjectNode result = JsonNodeFactory.instance.objectNode();
    result.put("host", name);
    result.put("address", address.getHostAddress());
    result.put("method", method);
    result.put("reachable", report.received() > 0);
    result.put("transmitted", report.transmitted());
    result.put("received", report.received());
    result.put(
        "lossPercent",
        report.transmitted() == 0
            ? 100.0
            : Math.round(1000.0 * (report.transmitted() - report.received()) / report.transmitted())
                / 10.0);
    ArrayNode replies = result.putArray("replies");
    report.replies().forEach(replies::add);
    if (report.min() != null) {
      result.put("rttMin", report.min());
      result.put("rttAvg", report.avg());
      result.put("rttMax", report.max());
      if (report.mdev() != null) {
        result.put("rttMdev", report.mdev());
      }
    }

    Message out;
    try {
      out = Path.parse(blank(c.resultPath()) ? "payload" : c.resultPath()).write(in, result);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the result: " + e.getMessage(), e);
    }
    if (report.received() == 0 && Boolean.TRUE.equals(c.noReplyIsError())) {
      return Outputs.error(
          out, "No reply from " + Paths.shown(c.host(), in, name) + " (" + address.getHostAddress() + ")");
    }
    return Outputs.to("out", out);
  }

  /** Once per start at info, then at debug. */
  private void sayFallback(NodeHost<Config> host, String reason) {
    String text = "The system's ping could not be used: " + reason;
    if (fallbackSaid.getAndSet(true)) {
      host.log().debug(text);
      return;
    }
    host.log()
        .info(
            text
                + ". This node uses Java's test instead ('method' says 'java-isreachable'), which"
                + " without privileges is a TCP connection to port 7 and not a ping. For a real"
                + " ping, the server needs a ping command that it is allowed to run. In rootless"
                + " podman, start the container with --sysctl"
                + " net.ipv4.ping_group_range=\"10001 10001\" (a range that includes the group the"
                + " server runs as). This is said once per start of the node.");
  }

  /**
   * Runs the system's ping. An {@link IOException} says why it cannot be used: not found, or no
   * report in what it printed, as when it is not allowed to open its socket.
   */
  Report runSystemPing(InetAddress address, int count, int timeout, double interval)
      throws NodeError, IOException {
    List<String> args = command(address, count, timeout, interval);
    if (args == null) {
      throw new IOException("there is no known way to call it on this system for this address");
    }
    Process process = new ProcessBuilder(args).redirectErrorStream(true).start();
    try {
      process.getOutputStream().close();
      long limit = (long) Math.ceil(count * (timeout + interval)) + 5;
      byte[] output;
      Thread reader = null;
      var buffer = new java.io.ByteArrayOutputStream();
      reader =
          Thread.startVirtualThread(() -> {
            try {
              process.getInputStream().transferTo(buffer);
            } catch (IOException e) {
              // The process was stopped; what was read is enough.
            }
          });
      // Not asked of the engine whether a stop has begun: a ping that ends within the stop wait
      // keeps its result. A reset, or a stop past that wait, interrupts this wait.
      if (!process.waitFor(limit, TimeUnit.SECONDS)) {
        process.destroyForcibly();
        throw new NodeError("The ping command did not finish within " + limit + " seconds");
      }
      reader.join(2000);
      output = buffer.toByteArray();
      String printed = new String(output, StandardCharsets.UTF_8);
      Report report = parse(printed, count);
      if (report == null) {
        throw new IOException(noReport(printed, process.exitValue()));
      }
      return report;
    } catch (InterruptedException e) {
      process.destroyForcibly();
      Thread.currentThread().interrupt();
      throw new NodeError("The ping was interrupted", e);
    } finally {
      process.destroyForcibly(); // whatever ends the handler, the command ends with it
    }
  }

  /**
   * Why there is no report, in words of our own. What ping printed is never quoted: it can name the
   * host in any form (another case, a canonical name, a short IPv6 address), and the host may come
   * from a secret.
   */
  private static String noReport(String printed, int exitCode) {
    String p = printed.toLowerCase(Locale.ROOT);
    if (p.contains("operation not permitted")
        || p.contains("permission denied")
        || p.contains("cap_net_raw")) {
      return "it is not allowed to open its socket";
    }
    return "it gave no report (exit code " + exitCode + ")";
  }

  /** The command line, or null on a system whose ping is not known. No shell is involved. */
  List<String> command(InetAddress address, int count, int timeout, double interval) {
    String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    String target = address.getHostAddress();
    String seconds = String.format(Locale.ROOT, "%.1f", interval);
    List<String> args = new ArrayList<>();
    args.add(command);
    if (os.contains("linux")) {
      args.addAll(
          List.of("-n", "-c", String.valueOf(count), "-W", String.valueOf(timeout), "-i", seconds));
      if (address instanceof java.net.Inet6Address) {
        args.add("-6");
      }
    } else if (os.contains("mac") || os.contains("bsd")) {
      if (address instanceof java.net.Inet6Address) {
        return null;
      }
      args.addAll(
          List.of(
              "-n",
              "-c",
              String.valueOf(count),
              "-W",
              String.valueOf(timeout * 1000),
              "-i",
              seconds));
    } else if (os.contains("windows")) {
      args.addAll(List.of("-n", String.valueOf(count), "-w", String.valueOf(timeout * 1000)));
    } else {
      return null;
    }
    args.add(target);
    return args;
  }

  private static final Pattern REPLY = Pattern.compile("time[=<]\\s*([0-9]+(?:[.,][0-9]+)?)\\s*ms");
  private static final Pattern SUMMARY =
      Pattern.compile("(\\d+) packets transmitted, (\\d+) (?:packets )?received");
  private static final Pattern RTT =
      Pattern.compile("min/avg/max(?:/\\w+)? = ([0-9.]+)/([0-9.]+)/([0-9.]+)(?:/([0-9.]+))?");

  /**
   * Reads the report of a ping command. Returns null if it holds nothing that looks like one (for
   * example a usage or permission error).
   */
  static Report parse(String output, int count) {
    List<Double> replies = new ArrayList<>();
    for (String line : output.split("\\R")) {
      Matcher m = REPLY.matcher(line);
      if (m.find() && !line.contains("statistics")) {
        replies.add(Double.parseDouble(m.group(1).replace(',', '.')));
      }
    }
    Matcher s = SUMMARY.matcher(output);
    int transmitted;
    int received;
    if (s.find()) {
      transmitted = Integer.parseInt(s.group(1));
      received = Integer.parseInt(s.group(2));
    } else if (!replies.isEmpty()
        || output.contains("Request timed out")
        || output.contains("Destination host unreachable")) {
      // Windows prints no such line in every language; count the replies.
      transmitted = count;
      received = replies.size();
    } else {
      return null;
    }
    Double min = null;
    Double avg = null;
    Double max = null;
    Double mdev = null;
    Matcher r = RTT.matcher(output);
    if (r.find()) {
      min = Double.parseDouble(r.group(1));
      avg = Double.parseDouble(r.group(2));
      max = Double.parseDouble(r.group(3));
      mdev = r.group(4) == null ? null : Double.parseDouble(r.group(4));
    } else if (!replies.isEmpty()) {
      min = replies.stream().mapToDouble(d -> d).min().orElse(0);
      max = replies.stream().mapToDouble(d -> d).max().orElse(0);
      avg = Math.round(replies.stream().mapToDouble(d -> d).average().orElse(0) * 1000) / 1000.0;
    }
    return new Report(transmitted, received, replies, min, avg, max, mdev);
  }

  /** The fallback: Java's own reachability test. */
  static Report runReachable(
      InetAddress address,
      int count,
      int timeout,
      double interval,
      java.util.function.Consumer<Duration> sleeper)
      throws NodeError {
    List<Double> replies = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      long start = System.nanoTime();
      boolean ok;
      try {
        ok = address.isReachable(timeout * 1000);
      } catch (IOException e) {
        ok = false;
      }
      if (ok) {
        replies.add(Math.round((System.nanoTime() - start) / 1000.0) / 1000.0);
      }
      if (i < count - 1) {
        sleeper.accept(Duration.ofMillis((long) (interval * 1000))); // host.sleep
      }
    }
    Double min = null;
    Double avg = null;
    Double max = null;
    if (!replies.isEmpty()) {
      min = replies.stream().mapToDouble(d -> d).min().orElse(0);
      max = replies.stream().mapToDouble(d -> d).max().orElse(0);
      avg = Math.round(replies.stream().mapToDouble(d -> d).average().orElse(0) * 1000) / 1000.0;
    }
    return new Report(count, replies.size(), replies, min, avg, max, null);
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (blank(c.host())) {
      problems.add(Problem.error("host", "A host is required."));
    }
    Paths.checkTemplate("host", c.host(), problems);
    if (c.count() != null && (c.count() < 1 || c.count() > MAX_COUNT)) {
      problems.add(Problem.error("count", "The count is 1 to " + MAX_COUNT + "."));
    }
    if (c.timeoutSeconds() != null && c.timeoutSeconds() < 1) {
      problems.add(Problem.error("timeoutSeconds", "The ping time limit is at least 1 second."));
    }
    if (c.intervalSeconds() != null && (c.intervalSeconds().isNaN() || c.intervalSeconds() < 0)) {
      problems.add(Problem.error("intervalSeconds", "The interval is 0 or more seconds."));
    } else if (c.intervalSeconds() != null && c.intervalSeconds() < 0.2) {
      problems.add(
          Problem.warning("intervalSeconds", "An interval under 0.2 seconds is raised to 0.2."));
    }
    if (!blank(c.resultPath())) {
      if (!Path.isValid(c.resultPath())) {
        problems.add(Problem.error("resultPath", "Not a valid path."));
      } else if (!Path.parse(c.resultPath()).root().equals("payload")) {
        problems.add(Problem.error("resultPath", "The result can only be written under payload."));
      }
    }
    return problems;
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.of(com.modcron.node.Fact.callsOut());
  }
}
