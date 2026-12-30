// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.JsonNode;

/**
 * The parser that gives a too-large number as a text says so whichever way it is asked: which of
 * these a reader of JSON calls is the JSON library's own choice, and may change with its version.
 */
class JsonNumbersReadingTest {

  /** The ways to go on to the next value. */
  enum Step {
    TOKEN {
      @Override
      void next(JsonParser p) {
        p.nextToken();
      }
    },
    VALUE {
      @Override
      void next(JsonParser p) {
        p.nextValue();
      }
    },
    NAME {
      @Override
      void next(JsonParser p) {
        assertThat(p.nextName()).as("a value is no name").isNull();
      }
    };

    abstract void next(JsonParser p);
  }

  static void isAt(JsonParser p, JsonToken t, JsonToken not) {
    assertThat(p.currentToken()).isEqualTo(t);
    assertThat(p.currentTokenId()).isEqualTo(t.id());
    assertThat(p.hasToken(t)).as("hasToken %s", t).isTrue();
    assertThat(p.hasToken(not)).as("hasToken %s", not).isFalse();
    assertThat(p.hasTokenId(t.id())).as("hasTokenId of %s", t).isTrue();
    assertThat(p.hasTokenId(not.id())).as("hasTokenId of %s", not).isFalse();
  }

  static void readsTheNumbersOf(JsonParser p, Step step) {
    p.nextToken();
    isAt(p, JsonToken.START_ARRAY, JsonToken.VALUE_STRING);
    step.next(p);
    isAt(p, JsonToken.VALUE_STRING, JsonToken.VALUE_NUMBER_FLOAT);
    assertThat(p.getString()).isEqualTo("1e400");
    step.next(p);
    isAt(p, JsonToken.VALUE_NUMBER_FLOAT, JsonToken.VALUE_STRING);
    assertThat(p.getDoubleValue()).isEqualTo(1.5);
    step.next(p);
    isAt(p, JsonToken.VALUE_STRING, JsonToken.VALUE_NUMBER_FLOAT);
    assertThat(p.getString()).isEqualTo("-1e400");
  }

  @ParameterizedTest
  @EnumSource
  void aTooLargeNumberIsATextWhicheverWayTheReaderAsks(Step step) {
    String json = "[1e400,1.5,-1e400]";
    try (JsonParser p = Json.MAPPER.createParser(json)) {
      readsTheNumbersOf(p, step);
    }
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    try (JsonParser p = Json.MAPPER.createParser(bytes, 0, bytes.length)) {
      readsTheNumbersOf(p, step);
    }
  }

  @Test
  void aNameAfterATooLargeNumberIsAName() {
    try (JsonParser p = Json.MAPPER.createParser("{\"a\":1e400,\"b\":1}")) {
      p.nextToken();
      assertThat(p.nextName()).isEqualTo("a");
      p.nextToken();
      isAt(p, JsonToken.VALUE_STRING, JsonToken.VALUE_NUMBER_FLOAT);
      assertThat(p.nextName()).isEqualTo("b");
      isAt(p, JsonToken.PROPERTY_NAME, JsonToken.VALUE_STRING);
    }
  }

  /** A reader with no log of its own, as HTTP In where it only describes a request. */
  @Test
  void withNoLogTheNumberIsKeptAndNothingIsSaid() {
    JsonNode read = JsonNumbers.logged(null, null, null, () -> Json.MAPPER.readTree("[1e400]"));
    assertThat(read.get(0).isString()).isTrue();
    assertThat(read.get(0).asString()).isEqualTo("1e400");
  }

  /**
   * The count of what a value takes sees a number there, which has no quotes: the white space after
   * it is no part of it, or a small message would be refused for want of memory.
   */
  @Test
  void whiteSpaceAfterATooLargeNumberIsNotCounted() {
    String json = "[1e400" + " ".repeat(100_000) + ",1]";
    var close = Json.estimate("[1e400,1]");
    assertThat(Json.estimate(json)).isEqualTo(close);
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    assertThat(Json.estimateUtf8(bytes, 0, bytes.length)).isEqualTo(close);
  }
}
