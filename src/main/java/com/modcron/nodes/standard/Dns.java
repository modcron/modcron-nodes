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
import java.net.IDN;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.xbill.DNS.AAAARecord;
import org.xbill.DNS.ARecord;
import org.xbill.DNS.DClass;
import org.xbill.DNS.Flags;
import org.xbill.DNS.MXRecord;
import org.xbill.DNS.Name;
import org.xbill.DNS.Rcode;
import org.xbill.DNS.Record;
import org.xbill.DNS.ResolverConfig;
import org.xbill.DNS.ReverseMap;
import org.xbill.DNS.SRVRecord;
import org.xbill.DNS.Section;
import org.xbill.DNS.SimpleResolver;
import org.xbill.DNS.TXTRecord;
import org.xbill.DNS.TextParseException;
import org.xbill.DNS.Type;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "dns",
    name = "DNS",
    category = "network",
    icon = "dns",
    simulateSafe = false,
    description =
        """
        Looks up a name in the DNS, in the manner of dig. The name may use `{{path}}`. The \
        answer is written to the result path.

        ## Output

        The answer is written as `name`, `type`, `rcode` (NOERROR, NXDOMAIN and so on), \
        `authoritative`, `answers`, `server` (the address and port that answered), `protocol` \
        and `timeMillis`. Each answer has name, type, ttl in seconds, class, data as dig would \
        print it, and for MX, SRV and TXT the priority, weight, port, target or strings.

        Name servers are tried in the order given (or the system's, if none) and the next is \
        tried only if one does not answer in time or cannot be reached; the first answer \
        received is the result.

        These rules apply:

        - a name that has no records of the type (NOERROR with no answers) leaves by 'out' \
        with an empty answers list;
        - NXDOMAIN (the name does not exist) leaves by 'out' with rcode NXDOMAIN, or by the \
        error output if 'Treat NXDOMAIN as an error' is on;
        - any other rcode (SERVFAIL, REFUSED and so on) goes to the error output with the \
        answer written at the result path.

        ## Errors

        A bad name or type, a name server that cannot be found, no answer from any name server \
        within the time limit, and a network failure go to the error output with the message \
        unchanged.

        ## Good to know

        A name server may refuse or shorten ANY answers.

        The lookup really happens even when simulated, so this node is not safe to simulate.""")
public class Dns implements ProcessNode<Dns.Config> {

  static final List<String> TYPES =
      List.of("A", "AAAA", "CNAME", "MX", "TXT", "NS", "SRV", "PTR", "SOA", "ANY");

  public record Config(
      @Field(
              intoMessage = true,
              label = "Name",
              kind = FieldKind.TEXT,
              required = true,
              templates = true,
              help =
                  "The name to look up, for example example.com. May use {{path}}. For type PTR an"
                      + " IP address is turned into its reverse name (in-addr.arpa or ip6.arpa).")
          String name,
      @Field(
              label = "Record type",
              kind = FieldKind.TEXT,
              options = {"A", "AAAA", "CNAME", "MX", "TXT", "NS", "SRV", "PTR", "SOA", "ANY"},
              defaultValue = "\"A\"",
              help = "The type of record to ask for.")
          String type,
      @Field(
              label = "Name servers",
              kind = FieldKind.LIST,
              help =
                  "IP addresses or host names of the name servers to ask, in order. Leave empty to"
                      + " use the ones the system is set up with.")
          List<String> servers,
      @Field(
              label = "Port",
              kind = FieldKind.NUMBER,
              defaultValue = "53",
              help = "The port of the name servers. Normally 53.")
          Integer port,
      @Field(
              label = "Lookup time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "5",
              help =
                  "How long to wait for each name server. With several, the whole lookup can take"
                      + " this long for each of them.")
          Integer timeoutSeconds,
      @Field(
              label = "Protocol",
              kind = FieldKind.TEXT,
              options = {"udp", "tcp"},
              defaultValue = "\"udp\"",
              help =
                  "udp is the normal way; a long answer that does not fit is repeated over tcp"
                      + " automatically. tcp asks over tcp from the start.")
          String protocol,
      @Field(
              label = "Treat NXDOMAIN as an error",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off: a name that does not exist leaves by 'out' with rcode NXDOMAIN. On: it"
                      + " goes to the error output.")
          Boolean nxdomainIsError,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help = "Where the result is written. Must be under payload, or the payload itself.")
          String resultPath) {}

  /**
   * dnsjava keeps one selector thread, with a shutdown hook, in static fields for all lookups. It
   * runs while a DNS node is started (or a lookup runs) and is closed with the last user, so a
   * replaced plugin's class loader is not kept alive. It starts again by
   * itself at the next lookup.
   */
  static final Shared<Object> RESOLVER = new Shared<>(Object::new, o -> closeSelector());

  /**
   * After the last release dnsjava's selector is closed; then, once more after {@link #RECHECK}, if
   * nobody holds the resolver again, in case late work of dnsjava's started it once more (with no shutdown hook, a selector started then would keep its thread, and with it this plugin's
   * class loader). The wait is bounded and its thread a virtual one.
   */
  static final java.time.Duration RECHECK = java.time.Duration.ofSeconds(3);

  /**
   * Where dnsjava reads an answer once its selector has the bytes: a virtual thread of its own for
   * each. dnsjava's default is the JVM's common pool, which on a server of two CPUs has a single
   * worker; when anything else in the JVM keeps that worker busy, a lookup whose answer had
   * arrived waited for it and failed as "no answer in time". A finished virtual thread keeps
   * nothing, so there is nothing to close at stop.
   */
  static final java.util.concurrent.Executor ANSWERS =
      task -> Thread.ofVirtual().name("modcron-dns-answer").start(task);

  private static void closeSelector() {
    org.xbill.DNS.NioClient.close();
    Thread.ofVirtual()
        .name("modcron-dns-recheck")
        .start(() -> {
          try {
            Thread.sleep(RECHECK);
          } catch (InterruptedException e) {
            return;
          }
          synchronized (RESOLVER) { // Shared's own lock: no acquire runs meanwhile
            if (RESOLVER.current() == null) org.xbill.DNS.NioClient.close();
          }
        });
  }

  static {
    // dnsjava's selector adds a JVM shutdown hook whose task is a lambda of dnsjava's classes, so
    // of this plugin's class loader, and only NioClient.close() takes it away. A lookup's late
    // work (its timeout, under a heavy load) can start the selector again after the last user has
    // closed it, adding the hook with nobody left to remove it: the replaced plugin's loader then
    // stayed reachable for good (seen in PluginUnloadTest at load 20-40). The hook only closes the
    // selector at JVM exit, which the server's shutdown does anyway. dnsjava 3.7.1 reads this in
    // NioClient.selector(), each time it starts the selector, so setting it here, before any
    // lookup of this plugin, is enough.
    System.setProperty("dnsjava.nio.register_shutdown_hook", "false");
  }

  private final Shared.Hold<Object> hold = new Shared.Hold<>(RESOLVER);

  @Override
  public void start(NodeHost<Config> host) {
    hold.take();
  }

  @Override
  public void stop(NodeHost<Config> host) {
    hold.drop();
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    RESOLVER.acquire();
    try {
      return lookup(in, host);
    } finally {
      RESOLVER.release();
    }
  }

  private Outputs lookup(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String typeName = blank(c.type()) ? "A" : c.type().toUpperCase();
    if (!TYPES.contains(typeName)) {
      throw new NodeError("Unknown record type: " + c.type());
    }
    int type = Type.value(typeName);
    String nameText;
    try {
      nameText = Path.render(c.name() == null ? "" : c.name(), in).strip();
    } catch (IllegalArgumentException e) {
      throw new NodeError("Bad name: " + e.getMessage(), e);
    }
    if (nameText.isEmpty()) {
      throw new NodeError("There is no name to look up");
    }
    Name name;
    try {
      name = queryName(nameText, typeName);
    } catch (NodeError e) {
      String shown = Paths.shown(c.name(), in, nameText);
      if (shown.equals(nameText)) throw e;
      throw new NodeError(e.getMessage().replace(nameText, shown)); // its cause would quote the value
    }
    int port = c.port() == null ? 53 : c.port();
    if (port < 1 || port > 65535) {
      throw new NodeError("The port must be 1 to 65535");
    }
    Duration limit =
        Duration.ofSeconds(c.timeoutSeconds() == null ? 5 : Math.max(1, c.timeoutSeconds()));
    boolean tcp = "tcp".equalsIgnoreCase(c.protocol());

    List<InetSocketAddress> servers = new ArrayList<>();
    if (c.servers() != null) {
      for (String s : c.servers()) {
        if (blank(s)) {
          continue;
        }
        try {
          servers.add(new InetSocketAddress(InetAddress.getByName(s.strip()), port));
        } catch (UnknownHostException e) {
          throw new NodeError("Cannot find the name server " + s.strip(), e);
        }
      }
    }
    if (servers.isEmpty()) {
      servers.addAll(ResolverConfig.getCurrentConfig().servers());
      if (servers.isEmpty()) {
        throw new NodeError("No name servers are configured on this system");
      }
    }

    org.xbill.DNS.Message query =
        org.xbill.DNS.Message.newQuery(Record.newRecord(name, type, DClass.IN));
    List<String> failures = new ArrayList<>();
    org.xbill.DNS.Message answer = null;
    InetSocketAddress used = null;
    long took = 0;
    for (InetSocketAddress server : servers) {
      SimpleResolver resolver = new SimpleResolver(server);
      resolver.setTCP(tcp);
      resolver.setTimeout(limit);
      long start = System.nanoTime();
      try {
        // The query holds the resolver until dnsjava has finished with it, its time limit
        // included, not only until this node stops waiting (work of dnsjava's after the last
        // release restarted its selector). stop() never waits for it.
        RESOLVER.acquire();
        java.util.concurrent.CompletableFuture<org.xbill.DNS.Message> sent;
        try {
          sent = resolver.sendAsync(query, ANSWERS).toCompletableFuture();
        } catch (RuntimeException e) {
          RESOLVER.release(false);
          throw e;
        }
        sent.whenComplete((m, x) -> RESOLVER.release(false));
        // Allow the resolver's own time limit to run out first; the extra wait is only a backstop.
        answer = sent.get(limit.toMillis() + 2000, TimeUnit.MILLISECONDS);
        took = (System.nanoTime() - start) / 1_000_000;
        used = server;
        break;
      } catch (ExecutionException e) {
        Throwable cause = e.getCause() == null ? e : e.getCause();
        failures.add(
            describe(server)
                + ": "
                + (cause instanceof java.io.InterruptedIOException
                    ? "no answer in time"
                    : cause.getMessage()));
      } catch (TimeoutException e) {
        failures.add(describe(server) + ": no answer in time");
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new NodeError("The lookup was interrupted", e);
      }
    }
    if (answer == null) {
      throw new NodeError("No name server answered: " + String.join("; ", failures));
    }

    int rcode = answer.getRcode();
    ObjectNode result = JsonNodeFactory.instance.objectNode();
    result.put("name", name.toString());
    result.put("type", typeName);
    result.put("rcode", Rcode.string(rcode));
    result.put("authoritative", answer.getHeader().getFlag(Flags.AA));
    ArrayNode answers = result.putArray("answers");
    for (Record r : answer.getSection(Section.ANSWER)) {
      answers.add(describe(r));
    }
    result.put("server", describe(used));
    result.put("protocol", tcp ? "tcp" : "udp");
    result.put("timeMillis", took);

    Message out;
    try {
      String resultPath = blank(c.resultPath()) ? "payload" : c.resultPath();
      out = Path.parse(resultPath).write(in, result);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Cannot write the result: " + e.getMessage(), e);
    }
    if (rcode == Rcode.NOERROR) {
      return Outputs.to("out", out);
    }
    if (rcode == Rcode.NXDOMAIN && !Boolean.TRUE.equals(c.nxdomainIsError())) {
      return Outputs.to("out", out);
    }
    return Outputs.error(out, "The name server answered " + Rcode.string(rcode));
  }

  /**
   * The name to ask for: absolute, internationalised names in ASCII, an address as a reverse name.
   */
  static Name queryName(String text, String typeName) throws NodeError {
    try {
      if (typeName.equals("PTR") && isAddress(text)) {
        return ReverseMap.fromAddress(text);
      }
      String ascii = IDN.toASCII(text, IDN.ALLOW_UNASSIGNED);
      return Name.fromString(ascii, Name.root);
    } catch (TextParseException | UnknownHostException | IllegalArgumentException e) {
      throw new NodeError("Not a valid name: " + text, e);
    }
  }

  private static boolean isAddress(String s) {
    if (s.contains(":")) {
      return s.matches("[0-9a-fA-F:.]+");
    }
    return s.matches("\\d{1,3}(\\.\\d{1,3}){3}");
  }

  private static String describe(InetSocketAddress a) {
    String host = a.getAddress() == null ? a.getHostString() : a.getAddress().getHostAddress();
    return host.contains(":") ? "[" + host + "]:" + a.getPort() : host + ":" + a.getPort();
  }

  private static JsonNode describe(Record r) {
    ObjectNode o = JsonNodeFactory.instance.objectNode();
    o.put("name", r.getName().toString());
    o.put("type", Type.string(r.getType()));
    o.put("ttl", r.getTTL());
    o.put("class", DClass.string(r.getDClass()));
    o.put("data", r.rdataToString());
    switch (r) {
      case MXRecord mx -> {
        o.put("priority", mx.getPriority());
        o.put("target", mx.getTarget().toString());
      }
      case SRVRecord srv -> {
        o.put("priority", srv.getPriority());
        o.put("weight", srv.getWeight());
        o.put("port", srv.getPort());
        o.put("target", srv.getTarget().toString());
      }
      case TXTRecord txt -> {
        ArrayNode strings = o.putArray("strings");
        txt.getStrings().forEach(strings::add);
      }
      case ARecord a -> o.put("address", a.getAddress().getHostAddress());
      case AAAARecord a -> o.put("address", a.getAddress().getHostAddress());
      default -> {}
    }
    return o;
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (blank(c.name())) {
      problems.add(Problem.error("name", "A name is required."));
    }
    Paths.checkTemplate("name", c.name(), problems);
    if (c.type() != null && !TYPES.contains(c.type().toUpperCase())) {
      problems.add(Problem.error("type", "Unknown record type: " + c.type()));
    }
    if (c.port() != null && (c.port() < 1 || c.port() > 65535)) {
      problems.add(Problem.error("port", "The port is 1 to 65535."));
    }
    if (c.timeoutSeconds() != null && c.timeoutSeconds() < 1) {
      problems.add(Problem.error("timeoutSeconds", "The lookup time limit is at least 1 second."));
    }
    if (c.protocol() != null && !List.of("udp", "tcp").contains(c.protocol().toLowerCase())) {
      problems.add(Problem.error("protocol", "Choose udp or tcp."));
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
