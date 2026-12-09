// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.TestServices;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The Encrypt node on streams, in a real engine: File Read (stream) → Encrypt → File Write. */
class EncryptStreamTest {
  static final String SECRET = Age.newSecretKey();
  static final String PUBLIC = EncryptTest.publicOf(SECRET);

  @TempDir Path area;
  StreamFlows f;

  @AfterEach
  void stop() {
    if (f != null) f.close();
  }

  /** File Read (stream) of {@code from} → each Encrypt in turn → File Write of {@code to}. */
  StreamFlows flow(String from, String to, List<Map<String, Object>> nodes) {
    TestServices services = new TestServices().service("mine", new AgeKeyPair(SECRET));
    f =
        new StreamFlows(
                area,
                b -> b.serviceCredentials(services.credentials()).nodeTypes(Encrypt.class, AgeKeyPair.class, SecretKey.class))
            .sink("out")
            .sink("ended")
            .sink("error");
    services.putInto(f.engine);
    f.node("read", "file-read", Map.of("file", "files:" + from, "readAs", "stream"))
        .node("write", "file-write", Map.of("file", "files:" + to))
        .wire("start", "out", "read")
        .wire("read", "error", "error")
        .wire("write", "out", "out")
        .wire("write", "error", "error");
    String before = "read";
    for (int i = 0; i < nodes.size(); i++) {
      String id = "e" + i;
      f.node(id, "encrypt", nodes.get(i)).pipe(before, "stream", id, "in").wire(id, "error", "error").wire(id, "ended", "ended");
      before = id;
    }
    f.pipe(before, "stream", "write", "stream");
    return f;
  }

  static final Map<String, Object> TO_PUBLIC = Map.of("keyPair", "", "recipients", List.of(PUBLIC));
  static final Map<String, Object> DECRYPT = Map.of("operation", "decrypt", "keyPair", "mine");

  @Test
  void aStreamEncryptedThenDecryptedIsTheSameBytes() throws Exception {
    byte[] data = AgeTest.random(5 * Age.CHUNK + 123, 1);
    Files.write(area.resolve("in.bin"), data);
    flow("in.bin", "back.bin", List.of(TO_PUBLIC, DECRYPT)).deploy();
    f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(60));
    assertThat(Files.readAllBytes(area.resolve("back.bin"))).isEqualTo(data);
    StreamFlows.awaitCount("ended", 2, Duration.ofSeconds(10));
    assertThat(StreamFlows.all("ended")).allSatisfy(m -> assertThat(m.payload().get("status").asString()).isEqualTo("ended"));
  }

  @Test
  void anEncryptedStreamIsAgeDataAndArmorWhenAskedFor() throws Exception {
    byte[] data = AgeTest.random(200_000, 2);
    Files.write(area.resolve("in.bin"), data);
    var armor = new java.util.HashMap<String, Object>(TO_PUBLIC);
    armor.put("armor", "armor");
    flow("in.bin", "in.bin.age", List.of(armor)).deploy();
    f.fire(Map.of());
    StreamFlows.await("out", Duration.ofSeconds(30));
    byte[] file = Files.readAllBytes(area.resolve("in.bin.age"));
    assertThat(new String(file, 0, 34, java.nio.charset.StandardCharsets.US_ASCII)).isEqualTo(Age.ARMOR_BEGIN);
    assertThat(EncryptTest.decryptWith(SECRET, file)).isEqualTo(data);
  }

  /** The file is written whole only at a clean end: a changed chunk leaves no file. */
  @Test
  void aChangedChunkFailsTheStreamInWordsAndLeavesNoFile() throws Exception {
    byte[] data = AgeTest.random(4 * Age.CHUNK, 3);
    byte[] file = AgeTest.encrypt(data, List.of(new Age.X25519Recipient(Age.parsePublicKey(PUBLIC))), false);
    file[file.length - Age.CHUNK - 100] ^= 1; // in the third of four chunks
    Files.write(area.resolve("x.age"), file);
    flow("x.age", "x.bin", List.of(DECRYPT)).deploy();
    f.fire(Map.of());
    Message err = StreamFlows.await("error", Duration.ofSeconds(30));
    assertThat(err.error().what()).isEqualTo("The data was changed or cut short: chunk 3 fails its check (the stream).");
    assertThat(StreamFlows.await("ended", Duration.ofSeconds(10)).payload().get("status").asString()).isEqualTo("failed");
    Thread.sleep(200);
    assertThat(area.resolve("x.bin")).doesNotExist();
    assertThat(StreamFlows.all("out")).isEmpty();
  }

  @Test
  void aStreamCutShortFailsInWordsAndLeavesNoFile() throws Exception {
    byte[] data = AgeTest.random(3 * Age.CHUNK + 10, 4);
    byte[] file = AgeTest.encrypt(data, List.of(new Age.X25519Recipient(Age.parsePublicKey(PUBLIC))), false);
    Files.write(area.resolve("x.age"), Arrays.copyOf(file, file.length - (10 + Age.TAG)));
    flow("x.age", "x.bin", List.of(DECRYPT)).deploy();
    f.fire(Map.of());
    assertThat(StreamFlows.await("error", Duration.ofSeconds(30)).error().what())
        .isEqualTo("The data was changed or cut short: it ends before its last chunk (the stream).");
    Thread.sleep(200);
    assertThat(area.resolve("x.bin")).doesNotExist();
  }

  @Test
  void aStreamForAnotherKeyFailsInWords() throws Exception {
    byte[] file =
        AgeTest.encrypt(new byte[100], List.of(new Age.X25519Recipient(Age.parsePublicKey(EncryptTest.publicOf(Age.newSecretKey())))), false);
    Files.write(area.resolve("x.age"), file);
    flow("x.age", "x.bin", List.of(DECRYPT)).deploy();
    f.fire(Map.of());
    assertThat(StreamFlows.await("error", Duration.ofSeconds(30)).error().what())
        .isEqualTo("This was encrypted for another key: none of the keys or passphrases given opens it (the stream).");
    assertThat(area.resolve("x.bin")).doesNotExist();
  }
}
