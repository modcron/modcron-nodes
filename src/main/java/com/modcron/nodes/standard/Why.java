// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

/**
 * What went wrong, in words, for a message a user reads. Many exceptions (a closed connection, a
 * reset, a cancelled call) carry no message; "null" is never shown: what happened is said by the
 * kind of exception instead.
 */
final class Why {
  private Why() {}

  /** The exception's own message, else its cause's, else what its kind means in plain terms. */
  static String of(Throwable e) {
    int depth = 0;
    for (Throwable t = e; t != null && depth < 8; t = t.getCause(), depth++) {
      String m = t.getMessage();
      if (m != null && !m.isBlank() && !m.equals("null")) return m.strip();
    }
    return kind(e);
  }

  private static String kind(Throwable e) {
    if (e instanceof java.net.ConnectException) return "the connection was refused";
    if (e instanceof java.net.UnknownHostException) return "the name did not resolve";
    if (e instanceof java.net.http.HttpTimeoutException
        || e instanceof java.net.SocketTimeoutException
        || e instanceof java.util.concurrent.TimeoutException) return "the time ran out";
    if (e instanceof javax.net.ssl.SSLException) return "the secure connection failed";
    if (e instanceof java.io.EOFException
        || e instanceof java.nio.channels.ClosedChannelException
        || e instanceof java.net.SocketException
        || e instanceof java.net.http.HttpConnectTimeoutException) return "the connection was closed";
    if (e instanceof java.io.UncheckedIOException || e instanceof java.io.IOException)
      return "an input or output error";
    if (e instanceof InterruptedException || e instanceof java.util.concurrent.CancellationException)
      return "it was interrupted";
    if (e instanceof OutOfMemoryError) return "the server ran short of memory";
    return "an unexpected error (" + e.getClass().getSimpleName() + ")";
  }
}
