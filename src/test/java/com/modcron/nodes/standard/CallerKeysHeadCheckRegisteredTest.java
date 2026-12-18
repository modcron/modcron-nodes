// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.BodyNeed;
import com.modcron.node.HeadCheck;
import com.modcron.node.HeadVerdict;
import com.modcron.node.HttpHandler;
import com.modcron.node.HttpRequest;
import com.modcron.node.HttpSource;
import com.modcron.node.Registration;
import com.modcron.node.StreamingHttpHandler;
import com.modcron.node.TriggerNode;
import com.modcron.node.store.Store;
import com.modcron.node.store.StoreRecord;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * HTTP In and HTTP Stream In give the listener their check of a request's head (Node API 0.19), so
 * a caller without a known key is refused before a byte of its body is taken in: the listener asks
 * the check before reading (that side is tested where the server is). Here: with Callers need
 * a key on, each node registers a check, whatever its body mode; the check alone refuses an unknown
 * caller from the head (no body, no handler) and lets a known one in carrying its record; with the
 * setting off nothing is registered, as before.
 */
class CallerKeysHeadCheckRegisteredTest {
  static final JsonMapper JSON = JsonMapper.builder().build();

  /** A host whose listener records the check each path is registered with. */
  static final class RecordingHost<C extends Record> extends TestHost<C> {
    HeadCheck head;
    boolean registered;
    final AtomicInteger handled = new AtomicInteger();

    RecordingHost(C config) {
      super(config);
    }

    @Override
    public HttpSource http() {
      return new HttpSource() {
        public Registration listen(String method, String path, HttpHandler handler) {
          registered = true;
          return () -> {};
        }

        public Registration listen(String method, String path, HttpHandler handler, BodyNeed need) {
          registered = true;
          return () -> {};
        }

        public Registration listen(
            String method, String path, HttpHandler handler, BodyNeed need, HeadCheck check) {
          registered = true;
          head = check;
          return () -> {};
        }

        public Registration listenStreamingBody(
            String method, String path, StreamingHttpHandler handler) {
          registered = true;
          return () -> {};
        }

        public Registration listenStreamingBody(
            String method, String path, StreamingHttpHandler handler, HeadCheck check) {
          registered = true;
          head = check;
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
                  return "k-shop-1".equals(args[0])
                      ? Optional.of(
                          new StoreRecord(
                              "k-shop-1", JSON.readTree("{\"name\":\"Shop\"}"), Instant.now(), null, 1))
                      : Optional.empty();
                if (m.isDefault()) return java.lang.reflect.InvocationHandler.invokeDefault(proxy, m, args);
                throw new UnsupportedOperationException(m.getName());
              });
    }
  }

  /** A request's head: no body, the declared length in its header only. */
  static HttpRequest head(String key) {
    Map<String, List<String>> headers =
        key == null
            ? Map.of("content-length", List.of("8388608"))
            : Map.of("content-length", List.of("8388608"), "x-api-key", List.of(key));
    return new HttpRequest("POST", "/orders", Map.of(), headers, "application/octet-stream", new byte[0]);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static RecordingHost<?> started(Class<?> type, Map<String, Object> config) throws Exception {
    Class<?> configType = type.getDeclaredClasses()[0];
    for (Class<?> c : type.getDeclaredClasses()) if (c.getSimpleName().equals("Config")) configType = c;
    Record cfg = (Record) JSON.convertValue(config, configType);
    RecordingHost host = new RecordingHost(cfg);
    ((TriggerNode) type.getDeclaredConstructor().newInstance()).start(host);
    return host;
  }

  static Map<String, Object> keysOn(Map<String, Object> extra) {
    var m = new java.util.HashMap<String, Object>(extra);
    m.put("path", "/orders");
    m.put("method", "POST");
    m.put("callersNeedKey", true);
    m.put("keyStore", "callers");
    return m;
  }

  static void assertTheCheckRefusesFromTheHead(RecordingHost<?> host, String what) {
    assertThat(host.registered).as(what + " listens").isTrue();
    assertThat(host.head).as(what + " registers its head check with the listener").isNotNull();
    HeadVerdict none = host.head.check(head(null));
    assertThat(none.letsIn()).as(what + ": no key").isFalse();
    assertThat(none.refusal().status()).isEqualTo(401);
    HeadVerdict unknown = host.head.check(head("k-nobody"));
    assertThat(unknown.letsIn()).as(what + ": unknown key").isFalse();
    assertThat(unknown.refusal().status()).isEqualTo(401);
    HeadVerdict known = host.head.check(head("k-shop-1"));
    assertThat(known.letsIn()).as(what + ": known key").isTrue();
    assertThat(known.carried().get("name").asString()).isEqualTo("Shop");
  }

  @Test
  void httpInRegistersItsHeadCheckSoAnUnknownCallerIsRefusedBeforeItsBody() throws Exception {
    assertTheCheckRefusesFromTheHead(
        started(HttpIn.class, keysOn(Map.of("reply", "accepted"))), "HTTP In");
  }

  @Test
  void httpStreamInRegistersItsHeadCheckInBothBodyModes() throws Exception {
    assertTheCheckRefusesFromTheHead(
        started(HttpStreamIn.class, keysOn(Map.of("waitSeconds", 1))), "HTTP Stream In (message)");
    assertTheCheckRefusesFromTheHead(
        started(HttpStreamIn.class, keysOn(Map.of("bodyAs", "stream", "waitSeconds", 1))),
        "HTTP Stream In (stream)");
  }

  @Test
  void withTheSettingOffNoCheckIsRegistered() throws Exception {
    var host = started(HttpIn.class, Map.of("path", "/orders", "method", "POST"));
    assertThat(host.registered).isTrue();
    assertThat(host.head).isNull();
  }
}
