// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.StreamFailed;
import com.modcron.node.StreamHost;
import com.modcron.node.StreamIn;
import com.modcron.node.StreamInfo;
import com.modcron.node.StreamOuts;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HTTP Request with its body from the stream input 'body': the request made from the stream's
 * origin as the node's settings make it for a message, the stream sent as its body as it arrives
 * (with its length when the stream knows it, else chunked), and the answer as the node gives it.
 * A request with a streamed body is sent once: the body cannot be read twice, so it is never sent
 * again, whatever happens.
 */
final class HttpRequestStreamBody {
  private HttpRequestStreamBody() {}

  static final String SENT_ONCE =
      " The request was not sent again: a body from a stream is sent once.";

  /** {@code node}: whose request it is. */
  static void send(
      HttpRequestNode node, StreamIn in, StreamOuts outs, StreamHost<HttpRequestNode.Config> host)
      throws Exception {
    HttpRequestNode.Config config = host.config();
    Message origin = in.origin();
    HttpRequestNode.Prepared p = HttpRequestNode.prepare(origin, config, host, true);
    if (p.method().equals("GET") || p.method().equals("HEAD")) {
      throw new NodeError(
          "A " + p.method() + " request has no body: choose a method with one (POST, PUT, PATCH"
              + " or DELETE) to send the stream.");
    }
    StreamInfo info = in.info();
    if (host.simulating()) {
      // nothing is sent, and nothing of the stream is read
      host.log()
          .info(
              "Simulated: would send "
                  + p.method()
                  + " "
                  + p.shownUrl()
                  + " with the stream as its body"
                  + (info.length() >= 0 ? " (" + Sizes.words(info.length()) + ")" : "")
                  + "; nothing was sent.");
      return;
    }
    if (!p.hasType() && info.contentType() != null) {
      p.builder().header("Content-Type", info.contentType());
    }
    CountDownLatch bodyEnded = new CountDownLatch(1);
    AtomicLong sent = new AtomicLong();
    AtomicBoolean given = new AtomicBoolean();
    java.util.function.Supplier<InputStream> once =
        () -> {
          if (!given.compareAndSet(false, true)) {
            // the client asking for the body again would send the request again: never
            throw new IllegalStateException("A body from a stream is sent once");
          }
          return new Counted(in.body(), sent, bodyEnded);
        };
    HttpRequest.BodyPublisher publisher =
        info.length() >= 0
            ? HttpRequest.BodyPublishers.fromPublisher(
                HttpRequest.BodyPublishers.ofInputStream(once), info.length())
            : HttpRequest.BodyPublishers.ofInputStream(once);
    p.builder().method(p.method(), publisher); // no time limit on sending: the stream's idle time
    int seconds = config.timeoutSeconds() == null ? 30 : Math.max(1, config.timeoutSeconds());

    HttpRequest request = p.builder().build();
    HttpRequestNode.Pool pool = HttpRequestNode.forCall(host, request.uri());
    boolean handedOver = false;
    try {
      CompletableFuture<HttpResponse<InputStream>> call =
          pool.client.sendAsync(request, AnswerBody.HANDLER);
      HttpResponse<InputStream> response =
          await(
              call,
              bodyEnded,
              seconds,
              sent,
              p,
              () -> HttpRequestNode.endedBeforeAnswer(pool, request.uri()));
      boolean ok = response.statusCode() >= 200 && response.statusCode() < 300;
      boolean normal = ok || Boolean.TRUE.equals(config.anyStatusIsNormal());
      if ("stream".equals(config.answerAs()) && normal) {
        handedOver = true;
        answerAsStream(origin, response, outs, pool, config, p);
        return;
      }
      String text;
      long answerBytes;
      try (InputStream body = response.body()) {
        byte[] bytes =
            Bytes.upTo(
                body,
                HttpRequestNode.declaredLength(p.method(), response),
                HttpRequestNode.MAX_BODY_BYTES + 1);
        if (bytes.length > HttpRequestNode.MAX_BODY_BYTES) {
          throw new NodeError(
              "The answer is larger than the limit of "
                  + HttpRequestNode.MAX_BODY_BYTES / (1024 * 1024)
                  + " MB");
        }
        answerBytes = bytes.length;
        text = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
      }
      boolean over = HttpRequestNode.jsonOver(config, response, answerBytes);
      HttpRequestNode.AsText[] why = {null};
      // at once, never waiting: the stream this handler reads holds its pipe's lease meanwhile
      Message out =
          node.result(origin, response, text, config, host, p.method(), over, false, why);
      if (why[0] != null && normal) {
        // the stream was sent once: it fails, in words that say the request was carried out
        throw new NodeError(
            why[0].words(response, text, answerBytes, p.method()) + snippet(text) + SENT_ONCE);
      }
      if (over && normal) {
        // the stream was sent once: it fails, in words, as for another status
        throw new NodeError(
            HttpRequestNode.overWords(config, response, answerBytes, p.method())
                + snippet(text)
                + SENT_ONCE);
      }
      if (!normal) {
        // refused: in words, and the stream fails so nothing after it takes the body as sent
        throw new NodeError(
            "The server answered "
                + response.statusCode()
                + " after "
                + Sizes.words(sent.get())
                + " of the body"
                + snippet(text)
                + "."
                + SENT_ONCE);
      }
      host.send("out", out);
    } finally {
      if (!handedOver) {
        HttpRequestNode.release(pool);
      }
    }
  }

  /**
   * Waits for the answer: while the body is being sent, as long as it takes (the stream's idle time
   * guards it); once it has all been sent, the node's time limit.
   */
  private static HttpResponse<InputStream> await(
      CompletableFuture<HttpResponse<InputStream>> call,
      CountDownLatch bodyEnded,
      int seconds,
      AtomicLong sent,
      HttpRequestNode.Prepared p,
      Runnable endedBeforeAnswer)
      throws Exception {
    try {
      while (!call.isDone() && !bodyEnded.await(200, TimeUnit.MILLISECONDS)) {
        // sending
      }
      return call.get(seconds, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      call.cancel(true);
      throw new NodeError(
          "No answer within "
              + Sizes.seconds(seconds)
              + " after the body was sent ("
              + Sizes.words(sent.get())
              + ")."
              + mayHaveHappened(p.method()),
          e);
    } catch (InterruptedException e) {
      call.cancel(true);
      throw e; // the stream was taken down
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      StreamFailed upstream = find(cause, StreamFailed.class);
      if (upstream != null) {
        throw upstream; // the stream failed before it was all sent (the caller went away): pass it on
      }
      boolean notArrived =
          find(cause, java.net.ConnectException.class) != null
              || find(cause, javax.net.ssl.SSLHandshakeException.class) != null;
      if (!notArrived && find(cause, java.io.IOException.class) != null) {
        endedBeforeAnswer.run(); // never sent again: see HttpRequestNode.endedBeforeAnswer
      }
      if (!notArrived
          && bodyEnded.getCount() > 0
          && find(cause, java.io.IOException.class) != null) {
        // The server closed the connection while the body was still being sent: often after an
        // early answer (413 too large), which Java's HTTP client cannot hand over once its sending
        // fails, so the answer is lost; say so rather than only the connection's error
        throw new NodeError(
            "The server closed the connection before the whole body was sent ("
                + Sizes.words(sent.get())
                + " sent; it may have answered early, e.g. 413 too large); its answer could not"
                + " be read: "
                + p.shown().words(cause == null ? e.getMessage() : cause.getMessage())
                + "."
                + mayHaveHappened(p.method()),
            cause);
      }
      throw new NodeError(
          "The call failed after "
              + Sizes.words(sent.get())
              + " of the body: "
              + p.shown().words(cause == null ? e.getMessage() : cause.getMessage())
              + "."
              + (notArrived ? "" : mayHaveHappened(p.method())),
          cause);
    }
  }

  static String mayHaveHappened(String method) {
    return HttpRequestNode.safeToRepeat(method)
        ? SENT_ONCE
        : " The request may or may not have been carried out." + SENT_ONCE;
  }

  /** The answer's body on the stream output, as it arrives. */
  private static void answerAsStream(
      Message origin,
      HttpResponse<InputStream> response,
      StreamOuts outs,
      HttpRequestNode.Pool pool,
      HttpRequestNode.Config config,
      HttpRequestNode.Prepared p)
      throws Exception {
    try (InputStream body = response.body()) {
      long length = response.headers().firstValueAsLong("content-length").orElse(-1);
      String type = response.headers().firstValue("content-type").orElse(null);
      String name = p.streamName();
      Message withHead = HttpRequestNode.withHead(origin, response, config);
      OutputStream out =
          outs.open("stream", withHead, new StreamInfo(name, type, length < -1 ? -1 : length));
      byte[] b = new byte[64 * 1024];
      long n = 0;
      while (true) {
        int r;
        try {
          r = body.read(b);
        } catch (IOException e) {
          throw new NodeError(
              "The answer broke off after " + Sizes.words(n) + ": " + e.getMessage(), e);
        }
        if (r < 0) break;
        out.write(b, 0, r);
        n += r;
      }
      if (length >= 0 && n != length) {
        throw new NodeError(
            "The answer ended after "
                + Sizes.words(n)
                + " of the "
                + Sizes.words(length)
                + " it said it had.");
      }
    } finally {
      HttpRequestNode.release(pool);
    }
  }

  private static String snippet(String text) {
    String t = text == null ? "" : text.strip();
    if (t.isEmpty()) return "";
    return ": " + (t.length() > 200 ? t.substring(0, 200) + "…" : t);
  }

  static <T extends Throwable> T find(Throwable e, Class<T> type) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (type.isInstance(t)) return type.cast(t);
    }
    return null;
  }

  /** The stream as the request body: counts what was sent, and says when it has all been read. */
  private static final class Counted extends FilterInputStream {
    private final AtomicLong sent;
    private final CountDownLatch ended;

    Counted(InputStream in, AtomicLong sent, CountDownLatch ended) {
      super(in);
      this.sent = sent;
      this.ended = ended;
    }

    @Override
    public int read() throws IOException {
      int c = super.read();
      if (c < 0) ended.countDown();
      else sent.incrementAndGet();
      return c;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      int r = super.read(b, off, len);
      if (r < 0) ended.countDown();
      else sent.addAndGet(r);
      return r;
    }
  }
}
