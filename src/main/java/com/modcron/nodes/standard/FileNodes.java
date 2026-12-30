// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.FileRef;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.Path;
import java.io.IOException;
import java.util.Locale;
import java.util.Map;
import tools.jackson.databind.node.ObjectNode;

/** What File Read and File Write share: the file a message names, and words for failures. */
final class FileNodes {
  private FileNodes() {}

  /**
   * The file the setting names for this message, its {{path}} templates filled in and checked.
   *
   * @param field the setting's label, for words
   */
  static FileRef file(NodeHost<?> host, String field, String template, Message in)
      throws NodeError {
    return file(host, field, template, in, null, false);
  }

  /**
   * As {@link #file(NodeHost, String, String, Message)}, but when {@code onlyArea} is set, a file in any
   * other area is refused in words, before the area is looked up.
   *
   * @param folder whether the setting may name a folder
   */
  static FileRef file(
      NodeHost<?> host, String field, String template, Message in, String onlyArea, boolean folder)
      throws NodeError {
    if (template == null || template.isBlank())
      throw new NodeError("No file given: write it as area:path, such as files:in/a.csv.");
    String text;
    try {
      text = Path.render(template, in);
    } catch (IllegalArgumentException e) {
      throw new NodeError(field + ": " + e.getMessage(), e);
    }
    MessagePath.check(field, template, in, folder);
    String shown = Paths.shown(template, in, text); // for words: a secret as ‹secret name›
    if (onlyArea != null && !onlyArea.isBlank() && wholePath(text))
      throw new NodeError(
          "The file '"
              + shown
              + "' is a whole path, which names no area: this node reads only in the area '"
              + onlyArea.strip()
              + "' (its Only in area setting).");
    if (onlyArea != null && !onlyArea.isBlank()) {
      int colon = text.indexOf(':');
      String area = colon < 0 ? text : text.substring(0, colon);
      if (!area.equals(onlyArea.strip()))
        throw new NodeError(
            "The file '"
                + shown
                + "' is not in the area '"
                + onlyArea.strip()
                + "': this node reads only in that area (its Only in area setting).");
    }
    if (shown.equals(text)) return host.files().file(text);
    try {
      return host.files().file(text);
    } catch (NodeError e) {
      throw new NodeError(e.getMessage().replace(text, shown)); // its cause would quote the value
    }
  }

  /**
   * Whether the text is a whole path from the root (/mnt/x/a.csv, or C:/x on a machine with
   * drives) rather than area:path. Only for choosing words: core decides what is allowed.
   */
  static boolean wholePath(String text) {
    return text.startsWith("/") || text.startsWith("\\") || text.matches("[A-Za-z]:[/\\\\].*");
  }

  /**
   * Puts where the file is into a payload: {@code area} only when it has one (a whole path has
   * none), and {@code path}. Use {@code f.text()} for the reference to show, never area + ":" +
   * path.
   */
  static void where(ObjectNode p, FileRef f) {
    if (!f.area().isEmpty()) p.put("area", f.area());
    p.put("path", f.path());
  }

  /** The folder a file is in, as a path within its area (or the whole path); null at the top. */
  static String parentFolder(FileRef f) {
    String p = f.path();
    int slash = p.lastIndexOf('/');
    if (slash <= 0) return null;
    if (f.area().isEmpty() && slash == 2 && p.matches("[A-Za-z]:/.*")) return null; // C:/a.csv
    return p.substring(0, slash);
  }

  /** The file's name, the last part of its path. */
  static String name(FileRef f) {
    String p = f.path();
    int slash = p.lastIndexOf('/');
    return slash < 0 ? p : p.substring(slash + 1);
  }

  private static final Map<String, String> TYPES =
      Map.ofEntries(
          Map.entry("csv", "text/csv"),
          Map.entry("tsv", "text/tab-separated-values"),
          Map.entry("txt", "text/plain"),
          Map.entry("log", "text/plain"),
          Map.entry("md", "text/markdown"),
          Map.entry("json", "application/json"),
          Map.entry("ndjson", "application/x-ndjson"),
          Map.entry("xml", "application/xml"),
          Map.entry("html", "text/html"),
          Map.entry("htm", "text/html"),
          Map.entry("pdf", "application/pdf"),
          Map.entry("zip", "application/zip"),
          Map.entry("gz", "application/gzip"),
          Map.entry("png", "image/png"),
          Map.entry("jpg", "image/jpeg"),
          Map.entry("jpeg", "image/jpeg"),
          Map.entry("gif", "image/gif"),
          Map.entry("svg", "image/svg+xml"),
          Map.entry("webp", "image/webp"),
          Map.entry("xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
          Map.entry("xls", "application/vnd.ms-excel"));

  /** The content type for a file name's extension; application/octet-stream when not known. */
  static String contentType(String path) {
    int dot = path.lastIndexOf('.');
    if (dot < 0 || dot < path.lastIndexOf('/')) return "application/octet-stream";
    return TYPES.getOrDefault(
        path.substring(dot + 1).toLowerCase(Locale.ROOT), "application/octet-stream");
  }

  /** An I/O failure in words: what the system said, without class names. */
  static String words(IOException e) {
    if (e instanceof java.nio.file.AccessDeniedException)
      return "the server may not (permission denied)";
    if (e instanceof java.io.EOFException) return "it ended sooner than its size said";
    if (e instanceof java.nio.file.FileSystemException f && f.getReason() != null)
      return f.getReason();
    String m = e.getMessage();
    return m == null || m.isBlank() ? "the system gave no reason" : m;
  }
}
