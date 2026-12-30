// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Logger;
import java.io.InputStream;
import java.io.Reader;
import java.time.InstantSource;
import java.util.function.Supplier;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.io.IOContext;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.core.json.JsonFactoryBuilder;
import tools.jackson.core.util.JsonParserDelegate;

/**
 * Reads JSON with a number too large for a 64-bit float ({@link NumberText#fitsDouble}) as the text
 * of its digits. Read as a float it would be infinity: JSON cannot write infinity, so
 * it became the text "Infinity" further on and the value was lost. Its exact decimal is no way out:
 * arithmetic on it may write out hundreds of millions of digits. One too small for a float is read
 * as 0, as JSON readers do.
 */
final class JsonNumbers extends JsonFactory {
  private static final long serialVersionUID = 1L;

  /** What the reading on this thread kept as text; bound by {@link #logged} only. */
  private static final ScopedValue<Kept> KEPT = ScopedValue.newInstance();

  private static final class Kept {
    long count;
    String first;
  }

  JsonNumbers(JsonFactoryBuilder b) {
    super(b);
  }

  private JsonNumbers(JsonNumbers src) {
    super(src);
  }

  @Override
  public JsonFactory copy() {
    return new JsonNumbers(this);
  }

  /**
   * What {@code read} returns; the numbers it kept as text are said in the node's log, as often as
   * {@code node} lets (null: never). Nothing is said when it throws: the caller keeps the whole text
   * then.
   */
  static <T> T logged(
      NumberText.KeptLog node, Logger log, InstantSource clock, Supplier<T> read) {
    var kept = new Kept();
    T value = ScopedValue.where(KEPT, kept).call(read::get);
    if (kept.count > 0 && node != null) node.note(log, clock.instant(), kept.count, kept.first);
    return value;
  }

  /** Whether the number the parser is at is kept as text. */
  static boolean staysText(JsonParser at) {
    return Double.isInfinite(at.getDoubleValue());
  }

  /** The parser below, which gives every number as a number. */
  static JsonParser plain(JsonParser p) {
    return p instanceof Reading r ? r.delegate() : p;
  }

  @Override
  protected JsonParser _createParser(ObjectReadContext c, IOContext io, InputStream in) {
    return new Reading(super._createParser(c, io, in));
  }

  @Override
  protected JsonParser _createParser(ObjectReadContext c, IOContext io, Reader r) {
    return new Reading(super._createParser(c, io, r));
  }

  @Override
  protected JsonParser _createParser(
      ObjectReadContext c, IOContext io, char[] data, int offset, int len, boolean recyclable) {
    return new Reading(super._createParser(c, io, data, offset, len, recyclable));
  }

  @Override
  protected JsonParser _createParser(
      ObjectReadContext c, IOContext io, byte[] data, int offset, int len) {
    return new Reading(super._createParser(c, io, data, offset, len));
  }

  private static final class Reading extends JsonParserDelegate {
    /** The current number is given as a text. */
    private boolean asText;

    Reading(JsonParser p) {
      super(p);
    }

    private JsonToken seen(JsonToken t) {
      asText = t == JsonToken.VALUE_NUMBER_FLOAT && staysText(delegate);
      if (!asText) return t;
      if (KEPT.isBound()) {
        Kept k = KEPT.get();
        if (k.count++ == 0) k.first = delegate.getString();
      }
      return JsonToken.VALUE_STRING;
    }

    @Override
    public JsonToken nextToken() {
      return seen(delegate.nextToken());
    }

    @Override
    public JsonToken nextValue() {
      return seen(delegate.nextValue());
    }

    @Override
    public String nextName() {
      String name = delegate.nextName();
      seen(delegate.currentToken());
      return name;
    }

    @Override
    public JsonToken currentToken() {
      return asText ? JsonToken.VALUE_STRING : delegate.currentToken();
    }

    @Override
    public int currentTokenId() {
      return asText ? JsonToken.VALUE_STRING.id() : delegate.currentTokenId();
    }

    @Override
    public boolean hasTokenId(int id) {
      return currentTokenId() == id;
    }

    @Override
    public boolean hasToken(JsonToken t) {
      return currentToken() == t;
    }
  }
}
