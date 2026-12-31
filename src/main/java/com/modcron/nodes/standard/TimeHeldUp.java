// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.NodeHost;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.time.Duration;
import java.util.function.Supplier;

/**
 * {@code NodeHost.timeHeldUp()} of Node API 0.28, looked up when the plugin runs: the plugin stays
 * built for an older Node API, so servers without the call still take it (see "Using a newer Node
 * API call on older servers" in docs/WRITING-NODES.md). The call tells how long the server has held
 * a handler call up in line before it may compute, which a script's time limit leaves out. Where
 * the server has no such call, there is no such line, and the time limit is what it was before.
 */
final class TimeHeldUp {
  private TimeHeldUp() {}

  /** The call's name and type, exactly as the Node API has them; a test looks them up in its jar. */
  static final String NAME = "timeHeldUp";

  static final MethodType TYPE = MethodType.methodType(Supplier.class);

  /** The call on this server's NodeHost, or null on a server without it. */
  private static final MethodHandle CALL = lookUp(NodeHost.class);

  private static final System.Logger SERVER_LOG = System.getLogger(TimeHeldUp.class.getName());

  /** {@link #NAME} of {@code NodeHost} as the given class has it, or null. */
  static MethodHandle lookUp(Class<?> nodeHost) {
    try {
      return MethodHandles.publicLookup().findVirtual(nodeHost, NAME, TYPE);
    } catch (NoSuchMethodException e) {
      return null; // an older server: nothing to leave out
    } catch (IllegalAccessException e) {
      SERVER_LOG.log(
          System.Logger.Level.WARNING,
          "JS Function cannot use NodeHost." + NAME + "(): a script's time limit counts the time the"
              + " server makes it wait in line too. " + e);
      return null;
    }
  }

  /**
   * Answers in place of the server's call when set: a test's own figure, as the plugin's tests are
   * built for a Node API without the call. Null in production.
   */
  static volatile java.util.function.Function<NodeHost<?>, Supplier<Duration>> standIn;

  /** Whether this server has the call. */
  static boolean present() {
    return CALL != null;
  }

  /**
   * What tells the time {@code host} holds up the handler call from now on; null where the server
   * has no such call or does not answer it. Call it on the handler's own thread, as the timed work
   * begins.
   */
  @SuppressWarnings("unchecked")
  static Supplier<Duration> of(NodeHost<?> host) {
    java.util.function.Function<NodeHost<?>, Supplier<Duration>> stand = standIn;
    if (stand != null) {
      return stand.apply(host);
    }
    if (CALL == null) {
      return null;
    }
    try {
      return (Supplier<Duration>) CALL.invoke(host);
    } catch (UnsupportedOperationException e) {
      return null; // a host that has the call but does not do it, such as a test host
    } catch (Error e) {
      throw e;
    } catch (Throwable e) {
      // the contract says it does not throw: such a server keeps the time limit of before
      return null;
    }
  }
}
