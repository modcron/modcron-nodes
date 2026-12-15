// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * An answer's body as it arrives, read as a stream: everything the HTTP client received before the
 * connection ended is read first, and only then the failure. The JDK's own stream body fails at
 * once instead, losing what it had received but not yet handed on, so a far end that drops the
 * connection part-way would take its last lines with it.
 *
 * <p>It holds what the JDK's own does, no more: one piece received ahead of the one being read.
 * The next is asked for only once the reader takes that one, so the far end is read at the
 * reader's pace. Reading after the end of a failed answer throws "closed" with the failure as its
 * cause, as the JDK's does. After {@link #close()} the rest of the piece being read can still be
 * read (it is the reader's own, at most one piece); past it a read throws "closed".
 */
final class AnswerBody extends InputStream implements HttpResponse.BodySubscriber<InputStream> {
  /** The body handler for an answer read as it arrives. */
  static final HttpResponse.BodyHandler<InputStream> HANDLER = info -> new AnswerBody();

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition changed = lock.newCondition();

  /** Pieces received and not yet taken by the reader: at most one, as only one is asked for. */
  private final ArrayDeque<List<ByteBuffer>> received = new ArrayDeque<>(2);

  private Flow.Subscription subscription;
  private Throwable failure;
  private boolean complete;
  private boolean closed;

  /** The piece being read (the reader's own: touched by the reading thread only). */
  private Iterator<ByteBuffer> piece = Collections.emptyIterator();

  private ByteBuffer current;

  @Override
  public CompletionStage<InputStream> getBody() {
    return CompletableFuture.completedStage(this);
  }

  @Override
  public void onSubscribe(Flow.Subscription s) {
    Objects.requireNonNull(s);
    boolean cancel;
    lock.lock();
    try {
      cancel = closed || subscription != null;
      if (!cancel) subscription = s;
    } finally {
      lock.unlock();
    }
    if (cancel) {
      s.cancel();
    } else {
      s.request(1);
    }
  }

  @Override
  public void onNext(List<ByteBuffer> buffers) {
    Objects.requireNonNull(buffers);
    lock.lock();
    try {
      if (closed) return;
      received.add(buffers);
      changed.signalAll();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void onError(Throwable t) {
    Objects.requireNonNull(t);
    lock.lock();
    try {
      subscription = null;
      failure = t;
      changed.signalAll();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void onComplete() {
    lock.lock();
    try {
      subscription = null;
      complete = true;
      changed.signalAll();
    } finally {
      lock.unlock();
    }
  }

  /**
   * The buffer to read from, waiting for the next piece if need be; null at the answer's end. What
   * was received before a failure is read before the failure is thrown.
   */
  private ByteBuffer current() throws IOException {
    while (current == null || !current.hasRemaining()) {
      if (piece.hasNext()) {
        current = piece.next();
        continue;
      }
      Flow.Subscription more;
      lock.lock();
      try {
        while (received.isEmpty()) {
          if (closed) throw new IOException("closed");
          if (failure != null) throw new IOException("closed", failure);
          if (complete) return null;
          try {
            changed.await();
          } catch (InterruptedException e) {
            closed = true;
            more = subscription;
            subscription = null;
            received.clear();
            if (more != null) more.cancel();
            Thread.currentThread().interrupt();
            throw new IOException(e);
          }
        }
        if (closed) throw new IOException("closed");
        piece = received.poll().iterator();
        more = subscription;
      } finally {
        lock.unlock();
      }
      if (more != null) more.request(1); // the next piece, while this one is read
    }
    return current;
  }

  @Override
  public int read(byte[] b, int off, int len) throws IOException {
    Objects.checkFromIndexSize(off, len, b.length);
    if (len == 0) return 0;
    ByteBuffer buffer = current();
    if (buffer == null) return -1;
    int n = Math.min(len, buffer.remaining());
    buffer.get(b, off, n);
    return n;
  }

  @Override
  public int read() throws IOException {
    ByteBuffer buffer = current();
    return buffer == null ? -1 : buffer.get() & 0xFF;
  }

  @Override
  public int available() {
    ByteBuffer buffer = current;
    return buffer == null ? 0 : buffer.remaining();
  }

  /** Lets the answer go: what was received is dropped, the connection is not read further. */
  @Override
  public void close() {
    Flow.Subscription s;
    lock.lock();
    try {
      if (closed) return;
      closed = true;
      s = subscription;
      subscription = null;
      received.clear();
      changed.signalAll();
    } finally {
      lock.unlock();
    }
    if (s != null) s.cancel();
  }
}
