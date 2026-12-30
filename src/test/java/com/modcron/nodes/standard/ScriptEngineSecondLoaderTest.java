// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * An update of the plugin on a running server starts the script engine in a second class loader
 * while the first still holds the engine library's native part, which the JVM gives to one loader
 * only. The library printed a notice about an optimised runtime that "is unavailable"; scripts run
 * the same either way.
 */
class ScriptEngineSecondLoaderTest {

  private static final String ACTION = "polyglotimpl.AttachLibraryFailureAction";
  private static final String NOTICE = "Unable to load the TruffleAttach library";

  /** The second row is someone's own choice, which is kept; it also shows that the notice is seen. */
  @ParameterizedTest(name = "{0}: notice {1}")
  @CsvSource({"not set, false", "warn, true"})
  void aSecondLoaderSaysNothingUnlessAskedTo(String set, boolean noticed) throws Exception {
    String before = System.getProperty(ACTION);
    PrintStream err = System.err;
    var said = new ByteArrayOutputStream();
    try (var first = new PluginUnloadTest.PluginLoader(PluginUnloadTest.pluginClasspath());
        var second = new PluginUnloadTest.PluginLoader(PluginUnloadTest.pluginClasspath())) {
      if (set.equals("not set")) System.clearProperty(ACTION);
      else System.setProperty(ACTION, set);
      System.setErr(new PrintStream(said, true, StandardCharsets.UTF_8));
      startAndCloseEngine(first);
      startAndCloseEngine(second);
    } finally {
      System.setErr(err);
      if (before == null) System.clearProperty(ACTION);
      else System.setProperty(ACTION, before);
    }
    assertThat(said.toString(StandardCharsets.UTF_8).contains(NOTICE))
        .as("the notice; standard error was: %s", said)
        .isEqualTo(noticed);
  }

  private static void startAndCloseEngine(ClassLoader loader) throws Exception {
    Class<?> scripting = loader.loadClass("com.modcron.nodes.standard.JsFunction$Scripting");
    var create = scripting.getDeclaredMethod("create");
    create.setAccessible(true);
    Object engine = create.invoke(null);
    var close = scripting.getDeclaredMethod("close");
    close.setAccessible(true);
    close.invoke(engine);
  }
}
