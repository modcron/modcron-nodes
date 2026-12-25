// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.ProcessNode;
import com.modcron.node.TriggerNode;
import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.lang.ref.WeakReference;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Replacing the plugin on a running server must free the old plugin's class loader.
 * The loader here is built as the server builds one: the plugin's own
 * classes and libraries are found in the plugin first, the Node API, Jackson and the JDK in the
 * parent. Every node type that keeps something static (a thread, a client, an engine) is started,
 * used and stopped in each round; after the rounds and a few collections no old loader may be
 * reachable.
 */
class PluginUnloadTest {

  /** Child-first for everything except the host's own packages. */
  static final class PluginLoader extends URLClassLoader {
    private static final List<String> HOST =
        List.of(
            "java.",
            "javax.",
            "jdk.",
            "sun.",
            "com.modcron.node.",
            "com.modcron.testing.",
            "com.modcron.engine.",
            "tools.jackson.",
            "com.fasterxml.",
            "org.slf4j.",
            "org.junit.",
            "org.assertj.",
            "org.opentest4j.");

    PluginLoader(URL[] urls) {
      super(urls, PluginUnloadTest.class.getClassLoader());
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (HOST.stream().anyMatch(name::startsWith)) {
        return super.loadClass(name, resolve);
      }
      synchronized (getClassLoadingLock(name)) {
        Class<?> c = findLoadedClass(name);
        if (c == null) {
          try {
            c = findClass(name);
          } catch (ClassNotFoundException e) {
            return super.loadClass(name, resolve);
          }
        }
        if (resolve) {
          resolveClass(c);
        }
        return c;
      }
    }
  }

  static URL[] pluginClasspath() throws Exception {
    List<URL> urls = new ArrayList<>();
    for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
      if (entry.endsWith("test-classes") || entry.endsWith("test-classes/")) {
        continue;
      }
      urls.add(new File(entry).toURI().toURL());
    }
    return urls.toArray(new URL[0]);
  }

  /** Builds a config record of the named class, with the given components and null for the rest. */
  static Record config(ClassLoader cl, String className, Map<String, Object> values)
      throws Exception {
    Class<?> type = cl.loadClass(className);
    var components = type.getRecordComponents();
    Object[] args = new Object[components.length];
    Class<?>[] types = new Class<?>[components.length];
    for (int i = 0; i < args.length; i++) {
      types[i] = components[i].getType();
      args[i] = values.get(components[i].getName());
    }
    var constructor = type.getDeclaredConstructor(types);
    constructor.setAccessible(true);
    return (Record) constructor.newInstance(args);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static void useOnce(ClassLoader cl, HttpServer server) throws Exception {
    String base = "http://127.0.0.1:" + server.getAddress().getPort();
    String pkg = "com.modcron.nodes.standard.";

    // JS Function: validate, then a started node handles messages, then stops.
    ProcessNode js =
        (ProcessNode) cl.loadClass(pkg + "JsFunction").getDeclaredConstructor().newInstance();
    Record jsConfig =
        config(
            cl,
            pkg + "JsFunction$Config",
            Map.of(
                "code",
                "message.payload.n = 1; return message;",
                "timeoutMillis",
                JsTestLimits.GENEROUS_MILLIS));
    js.validate(jsConfig, null);
    var jsHost = new TestHost<>(jsConfig);
    js.start(jsHost);
    js.onMessage(TestMessage.of("{}"), jsHost);
    js.onMessage(TestMessage.of("{}"), jsHost);
    js.stop(jsHost);
    // A node that was never started (as in a preview) still works and leaves nothing behind.
    js.onMessage(TestMessage.of("{}"), jsHost);
    // The engine lingers 30 seconds after its last use; an idle one is closed on request here.
    var closeIdle = cl.loadClass(pkg + "JsFunction").getDeclaredMethod("closeIdleEngine");
    closeIdle.setAccessible(true);
    closeIdle.invoke(null);

    // XML and YAML: a parse, a build, and a refusal each (the shaded YAML library's classes must
    // not keep the loader: no static cache of its own may outlive the plugin).
    for (String type : new String[] {"Xml", "Yaml"}) {
      boolean xml = type.equals("Xml");
      ProcessNode node =
          (ProcessNode) cl.loadClass(pkg + type).getDeclaredConstructor().newInstance();
      Record parse = config(cl, pkg + type + "$Config", Map.of("direction", "parse"));
      Record build = config(cl, pkg + type + "$Config", Map.of("direction", "build"));
      String good = xml ? "\"<a id=\\\"1\\\"><b>t</b></a>\"" : "\"a: [1, 2]\\nb: &x {c: d}\\ne: *x\\n\"";
      String refused = xml ? "\"<!DOCTYPE a><a/>\"" : "\"a: !!java.lang.Runtime x\"";
      var parsed = ((com.modcron.node.Outputs) node.onMessage(TestMessage.of(good), new TestHost<>(parse)));
      if (parsed.emissions().size() != 1) throw new AssertionError(type + " parse gave nothing");
      var value = ((com.modcron.node.Message) parsed.emissions().getFirst().message()).payload();
      node.onMessage(TestMessage.of(value.toString()), new TestHost<>(build));
      try {
        node.onMessage(TestMessage.of(refused), new TestHost<>(parse));
        throw new AssertionError(type + " did not refuse a document it must refuse");
      } catch (com.modcron.node.NodeError expected) {
        // refused in words
      }
    }

    // HTML Extract: a parse of text, a parse split into messages, and a refusal (the shaded jsoup's
    // classes must not keep the loader either).
    ProcessNode html =
        (ProcessNode) cl.loadClass(pkg + "HtmlExtract").getDeclaredConstructor().newInstance();
    Record row =
        config(
            cl,
            pkg + "HtmlExtract$Extraction",
            Map.of("name", "t", "selector", "li a", "what", "attribute abs:href", "many", true));
    Record mustMatch =
        config(
            cl,
            pkg + "HtmlExtract$Extraction",
            Map.of("name", "m", "selector", "h9", "required", true));
    String page = "\"<html><body><ul><li><a href='/a'>A</a></li><li><a href='/b'>B</a></li></ul></body></html>\"";
    Record htmlConfig =
        config(
            cl,
            pkg + "HtmlExtract$Config",
            Map.of("extractions", List.of(row), "baseUrl", "https://example.org/"));
    var extracted = (com.modcron.node.Outputs) html.onMessage(TestMessage.of(page), new TestHost<>(htmlConfig));
    var found = ((com.modcron.node.Message) extracted.emissions().getFirst().message()).payload();
    if (!found.toString().equals("{\"t\":[\"https://example.org/a\",\"https://example.org/b\"]}"))
      throw new AssertionError("HTML Extract read " + found);
    Record splitConfig =
        config(
            cl,
            pkg + "HtmlExtract$Config",
            Map.of("extractions", List.of(row), "splitOn", "li"));
    var split = (com.modcron.node.Outputs) html.onMessage(TestMessage.of(page), new TestHost<>(splitConfig));
    if (split.emissions().size() != 2) throw new AssertionError("HTML Extract split gave " + split.emissions().size());
    Record missConfig =
        config(cl, pkg + "HtmlExtract$Config", Map.of("extractions", List.of(mustMatch)));
    try {
      html.onMessage(TestMessage.of(page), new TestHost<>(missConfig));
      throw new AssertionError("HTML Extract did not refuse a page that misses a required row");
    } catch (com.modcron.node.NodeError expected) {
      // refused in words
    }

    // HTTP Request, normal and with the certificate checks off.
    for (boolean skipTls : new boolean[] {false, true}) {
      ProcessNode http =
          (ProcessNode)
              cl.loadClass(pkg + "HttpRequestNode").getDeclaredConstructor().newInstance();
      Record c =
          config(
              cl,
              pkg + "HttpRequestNode$Config",
              Map.of(
                  "method",
                  "GET",
                  "url",
                  base + "/",
                  "timeoutSeconds",
                  5,
                  "skipTlsChecks",
                  skipTls));
      var host = new TestHost<>(c);
      http.start(host);
      http.onMessage(TestMessage.of("{}"), host);
      http.stop(host);
    }

    // HTTP In: a waiting request is queued on the timer, and stopping answers it.
    TriggerNode httpIn =
        (TriggerNode) cl.loadClass(pkg + "HttpIn").getDeclaredConstructor().newInstance();
    var httpInHost =
        new TestHost<>(
            config(
                cl,
                pkg + "HttpIn$Config",
                Map.of("path", "/x", "method", "POST", "reply", "wait", "waitSeconds", 1)));
    httpIn.start(httpInHost);
    httpInHost.httpHandler.handle(
        new com.modcron.node.HttpRequest(
            "POST", "/x", Map.of(), Map.of(), "text/plain", new byte[0]),
        new TestHost.Reply());
    httpIn.stop(httpInHost);

    // DNS against a closed port: the resolver is used, the answer is an error.
    ProcessNode dns =
        (ProcessNode) cl.loadClass(pkg + "Dns").getDeclaredConstructor().newInstance();
    Record dnsConfig =
        config(
            cl,
            pkg + "Dns$Config",
            Map.of(
                "name",
                "example.org",
                "type",
                "A",
                "servers",
                List.of("127.0.0.1"),
                "port",
                9,
                "timeoutSeconds",
                1));
    // as the engine runs it: started, one message, stopped
    var dnsHost = new TestHost<>(dnsConfig);
    dns.start(dnsHost);
    try {
      dns.onMessage(TestMessage.of("{}"), new TestHost<>(dnsConfig));
    } catch (Exception expected) {
      // no name server there
    }
    dns.stop(dnsHost);
    // Deterministically: late work of dnsjava's (a lookup's timeout firing under a heavy
    // load) starts its selector again AFTER the last release closed it. Wait until the shared
    // resolver is really released (the query's own hold ends when dnsjava's future completes)...
    var resolverField = cl.loadClass(pkg + "Dns").getDeclaredField("RESOLVER");
    resolverField.setAccessible(true);
    Object resolver = resolverField.get(null);
    var current = resolver.getClass().getDeclaredMethod("current");
    current.setAccessible(true);
    long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
    while (current.invoke(resolver) != null && System.nanoTime() < until) Thread.sleep(20);
    if (current.invoke(resolver) != null)
      throw new AssertionError("the DNS resolver was not released within 10 s");
    // ...then start the selector, as that late work did
    Class<?> nio = cl.loadClass("org.xbill.DNS.NioClient");
    var selector = nio.getDeclaredMethod("selector");
    selector.setAccessible(true);
    selector.invoke(null);
    // (a) no JVM shutdown hook of dnsjava's (of this plugin's classes) was added
    var hook = nio.getDeclaredField("closeThread");
    hook.setAccessible(true);
    if (hook.get(null) != null)
      throw new AssertionError(
          "dnsjava added a JVM shutdown hook after the last release (it holds the plugin's"
              + " loader)");
    // (b) the re-check closes the selector again: no dnsjava thread after its wait and a second
    long recheckMillis = 3_000;
    try {
      var recheck = cl.loadClass(pkg + "Dns").getDeclaredField("RECHECK");
      recheck.setAccessible(true);
      recheckMillis = ((java.time.Duration) recheck.get(null)).toMillis();
    } catch (NoSuchFieldException before) {
      // a Dns without the re-check
    }
    Thread.sleep(recheckMillis + 1_000);
    List<String> left =
        Thread.getAllStackTraces().keySet().stream()
            .filter(Thread::isAlive)
            .map(Thread::getName)
            .filter(n -> n.startsWith("dnsjava"))
            .toList();
    if (!left.isEmpty()) throw new AssertionError("dnsjava threads after the re-check: " + left);
  }

  /** One plugin load, in its own frame so that no local variable keeps the loader alive. */
  static WeakReference<ClassLoader> round(URL[] urls, HttpServer server) throws Exception {
    PluginLoader cl = new PluginLoader(urls);
    // The nodes run on a worker thread of their own that ends with them, as the engine's do: a
    // thread-local a library keeps on a long-lived thread would hold the loader.
    Throwable[] failure = new Throwable[1];
    Thread worker =
        new Thread(() -> {
          try {
            useOnce(cl, server);
          } catch (Throwable e) {
            failure[0] = e;
          }
        });
    worker.start();
    worker.join();
    if (failure[0] != null) {
      throw new AssertionError("a node failed", failure[0]);
    }
    cl.close();
    return new WeakReference<>(cl);
  }

  @Test
  void replacingThePluginFiveTimesFreesEveryOldClassLoader() throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        ex -> {
          byte[] b = "{}".getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(200, b.length);
          ex.getResponseBody().write(b);
          ex.close();
        });
    server.start();
    List<WeakReference<ClassLoader>> loaders = new ArrayList<>();
    try {
      URL[] urls = pluginClasspath();
      for (int round = 0; round < 5; round++) {
        loaders.add(round(urls, server));
      }
    } finally {
      server.stop(0);
    }
    // up to 60 s, ending as soon as all are gone: under a heavy load (55-60 on 20 cores) the HTTP
    // clients' and the script engine's threads that hold a loader until they wind down got a third
    // of the time and two were still there after 30 s
    String hooksBefore = shutdownHooks();
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
    long alive;
    do {
      System.gc();
      Thread.sleep(200);
      alive = loaders.stream().filter(r -> r.get() != null).count();
    } while (alive > 0 && System.nanoTime() < deadline);
    String held =
        alive == 0
            ? ""
            : whatHolds(loaders)
                + "\nshutdown hooks: before "
                + hooksBefore
                + "; now "
                + shutdownHooks();
    assertThat(alive).as("old plugin class loaders still reachable after 60 s; %s", held).isZero();
    // and no thread of a library of the plugin's is left running (dnsjava's selector)
    assertThat(
            Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .filter(n -> n.startsWith("dnsjava"))
                .toList())
        .as("dnsjava threads after the plugin was replaced")
        .isEmpty();
  }

  /**
   * On failure: the live threads tied to a loader still reachable (their context class loader, or
   * their own class, from it), with their top frames, and a heap dump in target/ to read the rest.
   */
  static String whatHolds(List<WeakReference<ClassLoader>> loaders) {
    java.util.Set<ClassLoader> alive =
        java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
    for (WeakReference<ClassLoader> r : loaders) {
      ClassLoader l = r.get();
      if (l != null) alive.add(l);
    }
    StringBuilder out = new StringBuilder("threads tied to them:");
    int n = 0;
    for (var e : Thread.getAllStackTraces().entrySet()) {
      Thread t = e.getKey();
      ClassLoader ctx = t.getContextClassLoader();
      boolean tied =
          (ctx != null && alive.contains(ctx)) || alive.contains(t.getClass().getClassLoader());
      if (!tied) continue;
      n++;
      out.append("\n  ")
          .append(t.getName())
          .append(" (")
          .append(t.getState())
          .append(", context ")
          .append(ctx)
          .append(")");
      StackTraceElement[] frames = e.getValue();
      for (int k = 0; k < Math.min(8, frames.length); k++)
        out.append("\n      at ").append(frames[k]);
    }
    if (n == 0) out.append(" none (something else holds them: see the heap dump)");
    alive.clear();
    try {
      java.nio.file.Files.createDirectories(java.nio.file.Path.of("target"));
      String dump = "target/plugin-unload-" + System.currentTimeMillis() + ".hprof";
      java.lang.management.ManagementFactory.getPlatformMXBean(
              com.sun.management.HotSpotDiagnosticMXBean.class)
          .dumpHeap(dump, true);
      out.append("\nheap dump: ").append(dump);
    } catch (Exception | Error x) {
      out.append("\nno heap dump: ").append(x);
    }
    return out.toString();
  }

  /**
   * The JVM's shutdown hooks: how many, and their threads' names (a library's hook holds its class
   * loader, and a hook thread is never started, so no thread listing shows it: dnsjava).
   */
  @SuppressWarnings("unchecked")
  static String shutdownHooks() {
    try {
      var f = Class.forName("java.lang.ApplicationShutdownHooks").getDeclaredField("hooks");
      f.setAccessible(true);
      java.util.Map<Thread, Thread> hooks = (java.util.Map<Thread, Thread>) f.get(null);
      synchronized (Class.forName("java.lang.ApplicationShutdownHooks")) {
        return hooks.size() + " " + hooks.keySet().stream().map(Thread::getName).sorted().toList();
      }
    } catch (ReflectiveOperationException | RuntimeException e) {
      return "unknown (" + e + ")";
    }
  }

  /** Where each warm-up thread stands (state and its top frames), for the failure message. */
  static String warmUpStacks() {
    StringBuilder out = new StringBuilder();
    Thread.getAllStackTraces().forEach((t, frames) -> {
      if (!t.getName().equals("modcron-js-warmup")) return;
      out.append("\n  ").append(t).append(' ').append(t.getState());
      for (int k = 0; k < Math.min(25, frames.length); k++) out.append("\n      at ").append(frames[k]);
    });
    return out.toString();
  }

  static List<Thread> warmUpThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().equals("modcron-js-warmup"))
        .toList();
  }

  /**
   * Loading the plugin starts the script engine's warm-up in the background. The thread must be a
   * daemon, end by itself, and leave nothing: no engine, no reference to the plugin's class loader.
   * No node is started, and the engine is not closed by hand: the warm-up gives it back itself.
   */
  @Test
  void theWarmUpAtPluginLoadEndsByItselfAndLeavesNothingOfThePlugin() throws Exception {
    // let a warm-up of the test's own loader (and any other) end first, so the threads seen below
    // are this load's
    awaitNoWarmUp();
    WeakReference<ClassLoader> ref = loadAndLetGo();
    awaitNoWarmUp();
    assertThat(warmUpThreads())
        .as("the warm-up thread has ended; where it stands: %s", warmUpStacks())
        .isEmpty();
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
    while (ref.get() != null && System.nanoTime() < deadline) {
      System.gc();
      Thread.sleep(200);
    }
    assertThat(ref.get()).as("the plugin's class loader is collectable after the warm-up").isNull();
  }

  /** In a method of its own, so no local of the test keeps the loader reachable. */
  private static WeakReference<ClassLoader> loadAndLetGo() throws Exception {
    var cl = new PluginLoader(pluginClasspath());
    cl.loadClass("com.modcron.nodes.standard.JsFunction").getDeclaredConstructor().newInstance();
    for (Thread t : warmUpThreads()) {
      assertThat(t.isDaemon()).as("the warm-up thread is a daemon").isTrue();
    }
    var ref = new WeakReference<ClassLoader>(cl);
    cl.close();
    return ref;
  }

  private static void awaitNoWarmUp() throws InterruptedException {
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);
    while (!warmUpThreads().isEmpty() && System.nanoTime() < deadline) {
      Thread.sleep(100);
    }
  }
}
