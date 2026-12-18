// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpRequest;
import com.modcron.node.Message;
import com.modcron.node.store.Store;
import com.modcron.node.store.StoreRecord;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * Callers need a key on a host that cannot ask before the body is read: one that only listens as
 * before Node API 0.19 ({@code listen(method, path, handler)}). The Node API's own fallback checks
 * the head once the body is read, just before the handler: the same answers, one store lookup per
 * request, and the record's value still reaches the message as payload.caller.
 */
class CallerKeysOlderHostTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** A host that listens as before 0.19, with a store of caller keys holding k-shop-1. */
  static final class OlderHost extends TestHost<HttpIn.Config> {
    final AtomicInteger lookups = new AtomicInteger();

    OlderHost(HttpIn.Config c) {
      super(c);
    }

    @Override
    public Store store(String name) {
      return (Store)
          java.lang.reflect.Proxy.newProxyInstance(
              Store.class.getClassLoader(),
              new Class<?>[] {Store.class},
              (proxy, m, args) -> {
                switch (m.getName()) {
                  case "name":
                    return name;
                  case "record":
                    lookups.incrementAndGet();
                    return "k-shop-1".equals(args[0])
                        ? Optional.of(
                            new StoreRecord(
                                "k-shop-1",
                                JSON.readTree("{\"name\":\"Shop\"}"),
                                Instant.now(),
                                null,
                                1))
                        : Optional.empty();
                  default:
                    if (m.isDefault()) return java.lang.reflect.InvocationHandler.invokeDefault(proxy, m, args);
                    throw new UnsupportedOperationException(m.getName());
                }
              });
    }
  }

  static HttpRequest post(String key) {
    return new HttpRequest(
        "POST",
        "/orders",
        Map.of(),
        key == null ? Map.of() : Map.of("x-api-key", java.util.List.of(key)),
        "application/json",
        "{\"a\":1}".getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void theSameAnswersWhenTheHostChecksOnlyOnceTheBodyIsRead() {
    var host =
        new OlderHost(
            new HttpIn.Config("/orders", "POST", "accepted", 30, null, null, null, null, true, null, "callers"));
    new HttpIn().start(host);

    var none = new TestHost.Reply();
    host.httpHandler.handle(post(null), none);
    assertThat(none.answer.status()).isEqualTo(401);
    var wrong = new TestHost.Reply();
    host.httpHandler.handle(post("k-nobody"), wrong);
    assertThat(wrong.answer.status()).isEqualTo(401);
    assertThat(host.emitted).as("nothing goes into the flow").isEmpty();

    host.lookups.set(0);
    var good = new TestHost.Reply();
    host.httpHandler.handle(post("k-shop-1"), good);
    assertThat(good.answer.status()).isEqualTo(202);
    assertThat(host.lookups.get()).as("one lookup per request").isEqualTo(1);
    Message m = (Message) host.emitted.getFirst()[1];
    assertThat(m.payload().get("caller").get("name").asString()).isEqualTo("Shop");
    assertThat(m.payload().get("headers").has("x-api-key")).isFalse();
  }

  /**
   * A host that asks nothing before the handler: it takes a path's check and ignores it, as one
   * that does not know head checks. Every request then reaches the handler with nothing carried,
   * and the node's own lookup decides: no key, an unknown key and a deleted key are refused.
   */
  static final class IgnoringHost extends TestHost<HttpIn.Config> {
    final java.util.Set<String> keys = new java.util.concurrent.CopyOnWriteArraySet<>(java.util.Set.of("k-shop-1"));
    com.modcron.node.HttpHandler handler;

    IgnoringHost(HttpIn.Config c) {
      super(c);
    }

    @Override
    public com.modcron.node.HttpSource http() {
      return new com.modcron.node.HttpSource() {
        public com.modcron.node.Registration listen(
            String method, String path, com.modcron.node.HttpHandler h) {
          handler = h;
          return () -> {};
        }

        public com.modcron.node.Registration listen(
            String method, String path, com.modcron.node.HttpHandler h, com.modcron.node.BodyNeed need) {
          handler = h;
          return () -> {};
        }

        public com.modcron.node.Registration listen(
            String method,
            String path,
            com.modcron.node.HttpHandler h,
            com.modcron.node.BodyNeed need,
            com.modcron.node.HeadCheck ignored) {
          handler = h; // the check is never asked
          return () -> {};
        }
      };
    }

    @Override
    public Store store(String name) {
      return (Store)
          java.lang.reflect.Proxy.newProxyInstance(
              Store.class.getClassLoader(),
              new Class<?>[] {Store.class},
              (proxy, m, args) -> {
                if (m.getName().equals("name")) return name;
                if (m.getName().equals("record"))
                  return keys.contains((String) args[0])
                      ? Optional.of(
                          new StoreRecord(
                              (String) args[0], JSON.readTree("{\"name\":\"Shop\"}"), Instant.now(), null, 1))
                      : Optional.empty();
                if (m.isDefault()) return java.lang.reflect.InvocationHandler.invokeDefault(proxy, m, args);
                throw new UnsupportedOperationException(m.getName());
              });
    }
  }

  @Test
  void aHostThatAsksNothingBeforeTheHandlerStillLetsInOnlyKnownKeys() {
    var host =
        new IgnoringHost(
            new HttpIn.Config("/orders", "POST", "accepted", 30, null, null, null, null, true, null, "callers"));
    new HttpIn().start(host);
    assertThat(host.handler).isNotNull();

    for (String key : java.util.Arrays.asList(null, "k-nobody")) {
      var r = new TestHost.Reply();
      host.handler.handle(post(key), r);
      assertThat(r.answer.status()).as("key " + key).isEqualTo(401);
    }
    var good = new TestHost.Reply();
    host.handler.handle(post("k-shop-1"), good);
    assertThat(good.answer.status()).isEqualTo(202);
    assertThat(host.emitted).hasSize(1);

    host.keys.remove("k-shop-1"); // deleted: refused from the next request
    var deleted = new TestHost.Reply();
    host.handler.handle(post("k-shop-1"), deleted);
    assertThat(deleted.answer.status()).isEqualTo(401);
    assertThat(host.emitted).as("only the known caller went into the flow").hasSize(1);
  }
}
