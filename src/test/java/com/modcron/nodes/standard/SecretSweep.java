// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.engine.Alarm;
import com.modcron.engine.LogLine;
import com.modcron.node.ErrorRecord;
import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * For tests of a secret's value in a node's fields: a local server that records what each request
 * brought (its raw URL and headers), and a check of everything a node said or sent on (outputs,
 * errors with their details, log lines, status, alarms) for the value in any of the forms it may
 * take there.
 */
final class SecretSweep {
  private SecretSweep() {}

  /** What one request to the {@link Stub} brought. */
  record Request(String method, String rawPath, String rawQuery, Map<String, List<String>> headers) {
    String header(String name) {
      for (Map.Entry<String, List<String>> e : headers.entrySet())
        if (e.getKey().equalsIgnoreCase(name)) return e.getValue().isEmpty() ? null : e.getValue().get(0);
      return null;
    }
  }

  /** A local HTTP server answering 200 with a small JSON body, keeping each request it got. */
  static final class Stub implements AutoCloseable {
    final HttpServer server;
    final List<Request> requests = new CopyOnWriteArrayList<>();
    volatile int status = 200;

    Stub() throws IOException {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext(
          "/",
          ex -> {
            requests.add(
                new Request(
                    ex.getRequestMethod(),
                    ex.getRequestURI().getRawPath(),
                    ex.getRequestURI().getRawQuery(),
                    Map.copyOf(ex.getRequestHeaders())));
            ex.getRequestBody().readAllBytes();
            byte[] b = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(status, b.length);
            ex.getResponseBody().write(b);
            ex.close();
          });
      server.start();
    }

    /** {@code http://127.0.0.1:<port>} */
    String base() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  /** The forms a value may take in what a node says: as it is, URL-encoded, base64. */
  static Set<String> forms(String value) {
    Set<String> f = new LinkedHashSet<>();
    f.add(value);
    String form = URLEncoder.encode(value, StandardCharsets.UTF_8);
    f.add(form);
    f.add(form.replace("+", "%20"));
    f.add(component(value));
    f.add(Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8)));
    f.add(Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8)));
    return f;
  }

  /** As a URL encodes a value as one piece (RFC 3986: only A-Z a-z 0-9 - . _ ~ kept). */
  static String component(String value) {
    StringBuilder sb = new StringBuilder();
    for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
      int c = b & 0xff;
      if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || "-._~".indexOf(c) >= 0)
        sb.append((char) c);
      else sb.append(String.format("%%%02X", c));
    }
    return sb.toString();
  }

  /** Everything the harness's node said or sent on, each with where it was. */
  static List<String[]> said(NodeHarness h, List<Message> extra) {
    List<String[]> all = new ArrayList<>();
    for (String out : h.outputNames())
      for (Message m : h.received(out)) all.addAll(of("output " + out, m));
    for (Message m : extra) all.addAll(of("message", m));
    for (String l : h.log()) all.add(new String[] {"log", l});
    for (LogLine l : h.logLines()) all.add(new String[] {"log line", String.valueOf(l)});
    all.add(new String[] {"status", String.valueOf(h.report())});
    Alarm a = h.alarm();
    if (a != null) all.add(new String[] {"alarm", a.text()});
    h.alarmHistory().forEach(e -> all.add(new String[] {"alarm history", String.valueOf(e)}));
    return all;
  }

  private static List<String[]> of(String where, Message m) {
    List<String[]> all = new ArrayList<>();
    all.add(new String[] {where + " payload", String.valueOf(m.payload())});
    all.add(new String[] {where + " tags", String.valueOf(m.tags())});
    ErrorRecord e = m.error();
    if (e != null) {
      all.add(new String[] {where + " error", String.valueOf(e.what())});
      all.add(new String[] {where + " error details", String.valueOf(e.details())});
    }
    return all;
  }

  /**
   * Where any form of the value shows in what a node said when called directly: its outputs, the
   * words of the error it threw (and its causes'), and its log lines. Empty when nowhere.
   */
  static List<String> whereShown(
      TestHost<?> host, com.modcron.node.Outputs outputs, Throwable thrown, String value) {
    List<String[]> all = new ArrayList<>();
    if (outputs != null)
      for (com.modcron.node.Outputs.Emission e : outputs.emissions()) {
        all.addAll(of("output " + e.output(), e.message()));
      }
    for (Throwable t = thrown; t != null; t = t.getCause())
      all.add(new String[] {"error " + t.getClass().getSimpleName(), t.getMessage()});
    for (String l : host.logLines) all.add(new String[] {"log", l});
    List<String> found = new ArrayList<>();
    for (String[] s : all)
      for (String f : forms(value)) if (s[1] != null && s[1].contains(f)) found.add(s[0] + ": " + s[1]);
    return found;
  }

  /** Where any form of the value shows in what the node said: empty when nowhere. */
  static List<String> whereShown(NodeHarness h, String value, Message... extra) {
    List<String> found = new ArrayList<>();
    for (String[] s : said(h, List.of(extra)))
      for (String f : forms(value)) if (s[1] != null && s[1].contains(f)) found.add(s[0] + ": " + s[1]);
    return found;
  }
}
