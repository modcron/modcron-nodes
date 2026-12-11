// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * The ASCII armor around every length of an age file: what the encoder writes is read back. The
 * base64 of a binary file whose length is 46 or 47 more than a multiple of 48 ends in a full line
 * of 64 characters with padding; that line ends the data, and only the end line may follow it.
 */
class AgeArmorTest {
  static final Age.Memory NO_COUNT = AgeTestkitTest.NO_COUNT;

  static final byte[][] PAIR = AgeTest.pair();

  /** Recipients and identities: a key, and a passphrase at a low work factor (for speed). */
  record Way(String name, List<Age.Recipient> to, List<Age.Identity> with) {}

  static final List<Way> WAYS =
      List.of(
          new Way("key", List.of(new Age.X25519Recipient(PAIR[1])), List.of(new Age.X25519Identity(PAIR[0]))),
          new Way(
              "passphrase",
              List.of(new Age.ScryptRecipient("pw".getBytes(StandardCharsets.UTF_8), 10, NO_COUNT)),
              List.of(new Age.ScryptIdentity("pw".getBytes(StandardCharsets.UTF_8), 10, NO_COUNT))));

  /** The length of the binary file of this much plaintext for this way (its header is fixed). */
  static int binaryLength(Way w, int plain) throws Exception {
    return AgeTest.encrypt(new byte[plain], w.to(), false).length;
  }

  static void roundTrip(Way w, int size, long seed) throws Exception {
    byte[] plain = AgeTest.random(size, seed);
    for (boolean armor : new boolean[] {false, true}) {
      byte[] file = AgeTest.encrypt(plain, w.to(), armor);
      assertThat(AgeTest.decrypt(file, w.with())).as(w.name() + " " + size + " armor " + armor).isEqualTo(plain);
    }
  }

  /** Every residue of the binary length modulo 48, in the first chunk and past it. */
  @Test
  void everyLengthModulo48ComesBackArmoredAndBinary() throws Exception {
    for (Way w : WAYS) {
      for (int from : new int[] {0, 48 * 100, 48 * 1400 /* past one 64 KiB chunk */}) {
        java.util.Set<Integer> residues = new java.util.TreeSet<>();
        for (int size = from; size < from + 48; size++) {
          residues.add(binaryLength(w, size) % 48);
          roundTrip(w, size, size);
        }
        assertThat(residues).as(w.name() + " from " + from).hasSize(48);
      }
    }
  }

  /** A full last line ending in padding is what the encoder writes for these lengths. */
  @Test
  void theFailingLengthsEndInAFullPaddedLine() throws Exception {
    Way w = WAYS.getFirst();
    int base = binaryLength(w, 0);
    for (int residue : new int[] {46, 47}) {
      int size = Math.floorMod(residue - base, 48) + 480;
      String armored = new String(AgeTest.encrypt(new byte[size], w.to(), true), StandardCharsets.US_ASCII);
      List<String> lines = armored.lines().toList();
      String last = lines.get(lines.size() - 2);
      assertThat(last).hasSize(64).endsWith("=");
      roundTrip(w, size, residue);
    }
  }

  @Test
  void thousandsOfRandomSizesComeBack() throws Exception {
    Random r = new Random(48);
    for (int i = 0; i < 3000; i++) {
      Way w = WAYS.get(i % WAYS.size());
      int size = i % 3 == 0 ? r.nextInt(200_000) : r.nextInt(5_000);
      roundTrip(w, size, i);
    }
  }

  /** A padded line, full or short, ends the data: any data line after it is refused in words. */
  @Test
  void aDataLineAfterAPaddedOneIsRefused() throws Exception {
    Way w = WAYS.getFirst();
    int base = binaryLength(w, 0);
    int size = Math.floorMod(46 - base, 48) + 480;
    String armored = new String(AgeTest.encrypt(new byte[size], w.to(), true), StandardCharsets.US_ASCII);
    List<String> lines = new ArrayList<>(armored.lines().toList());
    lines.add(lines.size() - 1, "AAAA");
    byte[] changed = (String.join("\n", lines) + "\n").getBytes(StandardCharsets.US_ASCII);
    assertThatThrownBy(() -> AgeTest.decrypt(changed, w.with()))
        .hasMessageContaining("The ASCII armor is not valid")
        .hasMessageContaining("is not the last one");
  }

  /**
   * Files the released version 0.5.0 made, at every residue (its armor reader refused a full padded
   * last line), are read by this one. Needs the 0.5.0 plugin jar, named by {@code
   * -Dage.released.jar=<path>}; skipped, saying so, without it, also where tools are required
   * ({@code MODCRON_TEST_REQUIRE_SERVERS=1}): a jar is not a tool on the PATH, and none is fetched.
   * A path given that is not a file fails, naming it.
   */
  @Test
  void filesMadeByTheReleasedVersionAreRead() throws Exception {
    String jar = System.getProperty("age.released.jar");
    assumeTrue(jar != null && !jar.isBlank(), "-Dage.released.jar is not set, so the 0.5.0 plugin jar is not checked");
    assertThat(Path.of(jar)).as("-Dage.released.jar names no file").isRegularFile();
    try (Released old = new Released(Path.of(jar))) {
      for (Way w : WAYS) {
        int base = binaryLength(w, 0);
        for (int residue = 0; residue < 48; residue++) {
          int size = Math.floorMod(residue - base, 48) + 480;
          byte[] plain = AgeTest.random(size, residue);
          boolean passphrase = w.name().equals("passphrase");
          for (boolean armor : new boolean[] {false, true}) {
            byte[] file = old.encrypt(plain, passphrase, armor);
            assertThat(AgeTest.decrypt(file, w.with())).as("0.5.0 " + w.name() + " " + size + " armor " + armor).isEqualTo(plain);
            if (armor && !passphrase && (residue == 46 || residue == 47))
              assertThatThrownBy(() -> old.decrypt(file)).as("0.5.0's own reader at " + residue).hasStackTraceContaining("padding is only allowed on the last line");
          }
        }
      }
    }
  }

  /** The released plugin's own Age class, loaded on its own beside this one. */
  static final class Released implements AutoCloseable {
    final URLClassLoader loader;
    final Class<?> age;

    Released(Path jar) throws Exception {
      ClassLoader parent = AgeArmorTest.class.getClassLoader();
      loader =
          new URLClassLoader(new URL[] {jar.toUri().toURL()}, parent) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
              if (!name.startsWith("com.modcron.nodes.standard.")) return super.loadClass(name, resolve);
              synchronized (getClassLoadingLock(name)) {
                Class<?> c = findLoadedClass(name);
                if (c == null) c = findClass(name);
                if (resolve) resolveClass(c);
                return c;
              }
            }
          };
      age = loader.loadClass("com.modcron.nodes.standard.Age");
    }

    byte[] encrypt(byte[] plain, boolean passphrase, boolean armor) throws Exception {
      Object recipient;
      if (passphrase) {
        Class<?> memory = loader.loadClass("com.modcron.nodes.standard.Age$Memory");
        Object none =
            java.lang.reflect.Proxy.newProxyInstance(
                loader, new Class<?>[] {memory}, (p, m, a) -> m.getName().equals("reserve") ? (AutoCloseable) () -> {} : null);
        var c = loader.loadClass("com.modcron.nodes.standard.Age$ScryptRecipient").getDeclaredConstructor(byte[].class, int.class, memory);
        c.setAccessible(true);
        recipient = c.newInstance("pw".getBytes(StandardCharsets.UTF_8), 10, none);
      } else {
        var c = loader.loadClass("com.modcron.nodes.standard.Age$X25519Recipient").getDeclaredConstructor(byte[].class);
        c.setAccessible(true);
        recipient = c.newInstance((Object) PAIR[1]);
      }
      var m = age.getDeclaredMethod("encrypt", OutputStream.class, List.class, boolean.class);
      m.setAccessible(true);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (OutputStream s = (OutputStream) m.invoke(null, out, List.of(recipient), armor)) {
        s.write(plain);
      }
      return out.toByteArray();
    }

    /** The released reader, which refused a full padded last line. */
    byte[] decrypt(byte[] file) throws Exception {
      var c = loader.loadClass("com.modcron.nodes.standard.Age$X25519Identity").getDeclaredConstructor(byte[].class);
      c.setAccessible(true);
      var m = age.getDeclaredMethod("decrypt", InputStream.class, List.class);
      m.setAccessible(true);
      try (InputStream in = (InputStream) m.invoke(null, new ByteArrayInputStream(file), List.of(c.newInstance((Object) PAIR[0])))) {
        return in.readAllBytes();
      }
    }

    @Override
    public void close() throws Exception {
      loader.close();
    }
  }
}
