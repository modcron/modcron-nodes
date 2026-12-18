// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.HttpReply;
import com.modcron.node.HttpRequest;
import com.modcron.node.store.Store;
import com.modcron.node.store.StoreRefused.Reason;
import com.modcron.testing.NodeHarness;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Callers need a key never lets a caller in when it cannot tell: a store that fails in any way,
 * or no store chosen in a running configuration, answers 503 and raises the alarm; a key no store
 * could keep (too long, or one the store refuses as a value) is an unknown key, 401, and no alarm.
 */
class CallerKeysGuardsTest {

  /** A host whose store of caller keys fails with a plain runtime exception, not a refusal. */
  static final class FailingStoreHost extends TestHost<HttpIn.Config> {
    FailingStoreHost(HttpIn.Config c) {
      super(c);
    }

    @Override
    public Store store(String name) {
      throw new IllegalStateException("the disk went away");
    }
  }

  static HttpIn.Config keysOn(String store) {
    return new HttpIn.Config("/orders", "POST", "accepted", 30, null, null, null, null, true, null, store);
  }

  static HttpRequest post(String key) {
    return new HttpRequest(
        "POST",
        "/orders",
        Map.of(),
        Map.of("x-api-key", List.of(key)),
        "application/json",
        "{\"a\":1}".getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void aStoreFailingWithAnyOtherErrorAnswers503RaisesTheAlarmAndLetsNobodyIn() {
    var host = new FailingStoreHost(keysOn("callers"));
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("k-shop-1"), reply);
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(reply.answer.headers()).containsKey("Retry-After");
    assertThat(new String(reply.answer.body(), StandardCharsets.UTF_8)).isEqualTo(CallerKeys.UNREADABLE);
    assertThat(host.alarms)
        .singleElement()
        .isEqualTo("The store of caller keys 'callers' cannot be read; callers are refused (503) until it can be read.");
    assertThat(host.logLines)
        .as("the store's own words go to the node log only")
        .anySatisfy(l -> assertThat(l).startsWith("warn: ").contains("callers").contains("the disk went away"));
    assertThat(host.emitted).as("nothing goes into the flow").isEmpty();
  }

  @Test
  void noStoreChosenInARunningConfigurationAnswers503AndLetsNobodyIn() {
    var host = new TestHost<>(keysOn(null)); // the draft check refuses it; a deployed one still refuses callers
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("k-shop-1"), reply);
    assertThat(reply.answer.status()).isEqualTo(503);
    assertThat(host.alarms)
        .singleElement()
        .isEqualTo("No store of caller keys is chosen; callers are refused (503) until one is chosen.");
    assertThat(host.emitted).isEmpty();
  }

  @Test
  void aKeyLongerThanAnyStoreKeyIsUnknownWithoutAskingTheStore() throws Exception {
    for (CallerKeysTest.Kind kind : CallerKeysTest.Kind.values()) {
      try (NodeHarness h = CallerKeysTest.start(kind, null)) {
        h.refuseStore("callers", Reason.UNAVAILABLE); // asked, it would answer 503
        HttpReply r = CallerKeysTest.refused(h, Map.of("x-api-key", "k".repeat(Store.MAX_KEY_LENGTH + 1)));
        assertThat(r.status()).as(kind.name()).isEqualTo(401);
        assertThat(h.alarm()).isNull();
      }
    }
  }

  /** A host whose store refuses every lookup as a value it cannot keep (VALUE_REFUSED). */
  static final class ValueRefusingStoreHost extends TestHost<HttpIn.Config> {
    ValueRefusingStoreHost(HttpIn.Config c) {
      super(c);
    }

    @Override
    public Store store(String name) {
      return (Store)
          java.lang.reflect.Proxy.newProxyInstance(
              Store.class.getClassLoader(),
              new Class<?>[] {Store.class},
              (proxy, m, args) -> {
                if (m.getName().equals("name")) return name;
                if (m.isDefault()) return java.lang.reflect.InvocationHandler.invokeDefault(proxy, m, args);
                throw new com.modcron.node.store.StoreRefused(
                    Reason.VALUE_REFUSED, "a key this store cannot keep");
              });
    }
  }

  @Test
  void aKeyTheStoreRefusesAsAValueIsUnknown401AndNoAlarm() {
    var host = new ValueRefusingStoreHost(keysOn("callers"));
    new HttpIn().start(host);
    var reply = new TestHost.Reply();
    host.httpHandler.handle(post("k-shop-1"), reply);
    assertThat(reply.answer.status()).isEqualTo(401);
    assertThat(new String(reply.answer.body(), StandardCharsets.UTF_8))
        .isEqualTo("The caller key sent in the x-api-key header is not known here.");
    assertThat(host.alarms).as("no alarm: the store is fine").isEmpty();
    assertThat(host.emitted).as("nothing goes into the flow").isEmpty();
  }
}
