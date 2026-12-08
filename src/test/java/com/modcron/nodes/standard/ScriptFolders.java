// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;

/** A folder of small test scripts, read-only as the server wants it. */
final class ScriptFolders implements AutoCloseable {
  final Path root;
  final Path tools;

  ScriptFolders() throws IOException {
    root = Files.createTempDirectory("modcron-scripts");
    tools = root.resolve("tools");
    Files.createDirectories(tools);
  }

  ScriptFolders script(String name, String body) throws IOException {
    Path p = tools.resolve(name);
    Files.writeString(p, body);
    Files.setPosixFilePermissions(p, PosixFilePermissions.fromString("r-xr-xr-x"));
    return this;
  }

  /** The usual scripts, then the folder made read-only. */
  static ScriptFolders usual() throws IOException {
    ScriptFolders f = new ScriptFolders();
    f.script("echo.sh", "#!/bin/sh\nfor a in \"$@\"; do echo \"[$a]\"; done\n");
    f.script("env.sh", "#!/bin/sh\necho \"FOO=$FOO HOME_SET=${HOME:+yes} LEAK=$MODCRON_SECRETS_KEY$USER\"\n");
    f.script("secret.sh", "#!/bin/sh\necho \"got $TOKEN\"\necho \"bad $TOKEN\" >&2\nexit 4\n");
    f.script("cat.sh", "#!/bin/sh\ncat\n");
    f.script("fail.sh", "#!/bin/sh\necho one >&2\necho oops >&2\nexit 3\n");
    f.script("slow.sh", "#!/bin/sh\nsleep 30 &\necho $! > \"$PIDFILE\"\nwait\n");
    f.script("mark.sh", "#!/bin/sh\necho ran >> \"$MARKER\"\n");
    f.script("loud.sh", "#!/bin/sh\nhead -c 3000000 /dev/zero | tr '\\0' 'x'\nhead -c 3000000 /dev/zero | tr '\\0' 'y' >&2\n");
    Path sub = Files.createDirectories(f.tools.resolve("sub"));
    Path inner = sub.resolve("inner.sh");
    Files.writeString(inner, "#!/bin/sh\necho inner\n");
    Files.setPosixFilePermissions(inner, PosixFilePermissions.fromString("r-xr-xr-x"));
    Files.setPosixFilePermissions(sub, PosixFilePermissions.fromString("r-xr-xr-x"));
    return f.readOnly();
  }

  ScriptFolders readOnly() throws IOException {
    Files.setPosixFilePermissions(tools, PosixFilePermissions.fromString("r-xr-xr-x"));
    return this;
  }

  @Override
  public void close() throws IOException {
    Path sub = tools.resolve("sub");
    if (Files.isDirectory(sub)) Files.setPosixFilePermissions(sub, PosixFilePermissions.fromString("rwxr-xr-x"));
    Files.setPosixFilePermissions(tools, PosixFilePermissions.fromString("rwxr-xr-x"));
  }
}
