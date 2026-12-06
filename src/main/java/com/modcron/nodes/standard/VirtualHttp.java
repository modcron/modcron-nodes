// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * The executor every HTTP client of this plugin runs its work on. The JDK's default is a cached
 * pool of platform threads (a burst of 1,000 requests made 277 of them); virtual threads cost
 * almost nothing while they wait. One shared executor, never shut down: a client does not close an
 * executor it was given.
 */
final class VirtualHttp {
  static final ExecutorService EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();

  private VirtualHttp() {}

  /**
   * Builds a client with no plugin class loader in the context of the thread that it starts: the
   * client's selector thread inherits the context class loader of its creator and would keep the
   * plugin's loader alive.
   */
  static java.net.http.HttpClient build(java.net.http.HttpClient.Builder builder) {
    Thread me = Thread.currentThread();
    ClassLoader before = me.getContextClassLoader();
    me.setContextClassLoader(ClassLoader.getPlatformClassLoader());
    try {
      return builder.executor(EXECUTOR).build();
    } finally {
      me.setContextClassLoader(before);
    }
  }
}
