// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.modcron.node.Configs;
import com.modcron.node.NodeError;
import com.modcron.node.Path;
import com.modcron.node.ProcessNode;
import com.modcron.node.SecretMissing;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * What the standard nodes say when a field holds {@code {{secrets.name}}}: a secret that is not
 * there is an error in the same words whichever node meets it (after the node's own prefix),
 * never taken for "no match" or "nothing"; and a node's words that quote what a field gave show
 * {@code ‹secret name›}, never the value.
 */
class SecretWordsTest {
  /** Not a number, not a name, not an address: each node below refuses it in words. */
  static final String VALUE = "-s3cr3t value..x";

  static final String SHOWN = Path.shownSecret("k");

  static TestMessage message() {
    return TestMessage.of("{\"n\":1,\"d\":\"2026-01-01T00:00:00Z\"}").withSecret("k", VALUE);
  }

  static <C extends Record> NodeError refusal(
      ProcessNode<C> node, Class<C> config, Map<String, ?> values, TestMessage in) {
    var host = new TestHost<>(Configs.build(config, values));
    NodeError e = catchThrowableOfType(NodeError.class, () -> node.onMessage(in, host));
    assertThat(e).as("%s refuses", node.getClass().getSimpleName()).isNotNull();
    assertThat(SecretSweep.whereShown(host, null, e, VALUE)).as(e.getMessage()).isEmpty();
    return e;
  }

  // ------------------------------------------------------------------ a secret that is not there

  @Test
  void aMissingSecretIsAnErrorInTheSameWordsEverywhere() {
    TestMessage none = TestMessage.of("{\"n\":1,\"d\":\"2026-01-01T00:00:00Z\"}");
    String words = SecretMissing.words("gone");
    List<NodeError> errors =
        List.of(
            refusal(new Router(), Router.Config.class,
                Map.of("rules", List.of(Map.of("path", "secrets.gone", "operator", "equals", "value", 1, "output", "a"))), none),
            refusal(new Template(), Template.Config.class, Map.of("text", "key {{secrets.gone}}"), none),
            refusal(new Change(), Change.Config.class,
                Map.of("set", List.of(Map.of("path", "payload.k", "value", "{{secrets.gone}}"))), none),
            refusal(new Filter(), Filter.Config.class, Map.of("valuePath", "secrets.gone"), none),
            refusal(new DateTime(), DateTime.Config.class,
                Map.of("operation", "add", "value", "payload.d", "amount", "{{secrets.gone}}"), none));
    for (NodeError e : errors) assertThat(e.getMessage()).endsWith(words);
    assertThat(errors.getFirst().getMessage()).isEqualTo("The path 'secrets.gone' in a rule: " + words);
  }

  // ------------------------------------------------------------------ words that quote a field's value

  @Test
  void dateTimeAmount() {
    NodeError e =
        refusal(new DateTime(), DateTime.Config.class, Map.of("operation", "add", "value", "payload.d", "amount", "{{secrets.k}}"), message());
    assertThat(e.getMessage()).startsWith("Amount '" + SHOWN + "' is not a whole number");
  }

  @Test
  void pagingFrom() {
    for (String t : List.of("{{secrets.k}}", "x{{secrets.k}}")) {
      NodeError e = catchThrowableOfType(NodeError.class, () -> Paging.start(t, message(), 1, "row number"));
      assertThat(e.getMessage()).as(t).startsWith("From is '" + t.replace("{{secrets.k}}", SHOWN) + "', not a row number");
    }
  }

  @Test
  void fileNames() {
    var host = new TestHost<>(null);
    NodeError area = catchThrowableOfType(NodeError.class, () -> FileNodes.file(host, "{{secrets.k}}:a.csv", message(), "in"));
    assertThat(area.getMessage()).startsWith("The file '" + SHOWN + ":a.csv' is not in the area 'in'");
    NodeError whole = catchThrowableOfType(NodeError.class, () -> FileNodes.file(host, "/mnt/{{secrets.k}}", message(), "in"));
    assertThat(whole.getMessage()).startsWith("The file '/mnt/" + SHOWN + "' is a whole path");
  }

  @Test
  void htmlExtractBaseUrl() throws Exception {
    var c = Configs.build(HtmlExtract.Config.class, Map.of("baseUrl", "{{secrets.k}}/page"));
    var baseUri =
        HtmlExtract.class.getDeclaredMethod("baseUri", HtmlExtract.Config.class, com.modcron.node.Message.class);
    baseUri.setAccessible(true);
    Throwable thrown = catchThrowableOfType(
        java.lang.reflect.InvocationTargetException.class, () -> baseUri.invoke(null, c, message())).getCause();
    assertThat(thrown).isInstanceOf(NodeError.class);
    NodeError e = (NodeError) thrown;
    assertThat(e.getMessage()).startsWith("The Base URL '" + SHOWN + "/page' is not an absolute address");
  }

  @Test
  void pingHost() {
    NodeError e = refusal(new Ping(), Ping.Config.class, Map.of("host", "{{secrets.k}}", "count", 1), message());
    assertThat(e.getMessage()).isEqualTo("Cannot find the host " + SHOWN);
  }

  @Test
  void dnsName() {
    NodeError e = refusal(new Dns(), Dns.Config.class, Map.of("name", "a..{{secrets.k}}"), message());
    assertThat(e.getMessage()).startsWith("Not a valid name: a.." + SHOWN);
  }
}
