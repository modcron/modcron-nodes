// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * JS Function finds {@code NodeHost.timeHeldUp()} by its name and type when it runs, so the
 * compiler cannot see a rename or a changed type: on a server with the call it would then keep the
 * time limit of before, without a word. This plugin is built for an older Node API, and two Node API
 * jars cannot share one class path, so the Node API jar that has the call is opened in a class
 * loader of its own and the call looked up there by the plugin's own name and type.
 */
class TimeHeldUpNameTest {

  @Test
  void theNodeApiThatHasTheCallHasItByThePluginsNameAndType() throws Exception {
    String jar = System.getProperty("node-api.time-held-up.jar");
    assertThat(jar).as("the build names the Node API jar that has the call").isNotBlank();
    Path path = Path.of(jar);
    assertThat(Files.isRegularFile(path)).as(jar).isTrue();
    try (URLClassLoader own =
        new URLClassLoader(new URL[] {path.toUri().toURL()}, ClassLoader.getPlatformClassLoader())) {
      Class<?> nodeHost = Class.forName("com.modcron.node.NodeHost", false, own);
      assertThat(nodeHost.getClassLoader()).as("not the Node API of the class path").isSameAs(own);
      assertThat(TimeHeldUp.lookUp(nodeHost))
          .as("NodeHost.%s with the type %s", TimeHeldUp.NAME, TimeHeldUp.TYPE)
          .isNotNull();
    }
  }

  @Test
  void aNodeApiWithoutTheCallGivesNoneSoTheTimeLimitIsAsBefore() throws Exception {
    // this run's Node API, if it is older than the call
    Class<?> nodeHost = com.modcron.node.NodeHost.class;
    boolean has =
        java.util.Arrays.stream(nodeHost.getMethods()).anyMatch(m -> m.getName().equals(TimeHeldUp.NAME));
    org.junit.jupiter.api.Assumptions.assumeFalse(
        has, "this run's Node API has the call: the case is for one without it");
    assertThat(TimeHeldUp.lookUp(nodeHost)).isNull();
    assertThat(TimeHeldUp.present()).isFalse();
  }
}
