// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Message;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * How Split marks the parts it makes, and how Join reads the marks. The marks are tags, because
 * every part's payload is the bare value and a tag survives changes to the payload.
 *
 * <p>Two tags are used per level of splitting:
 *
 * <ul>
 *   <li>{@code split:<depth>:<index>:<count>:<kind>:<group>}, where depth is 1 for the first split
 *       and one more for each split of a part, index is the part's place (from 0), count is how
 *       many parts the split made, kind is {@code array}, {@code string} or {@code object}, and
 *       group is the id of the message that was split (it may contain colons; it is last).
 *   <li>{@code split-info:<depth>:<text>}, the delimiter (kind string) or the key (kind object),
 *       percent-encoded. Not present for kind array.
 * </ul>
 *
 * Join works on the deepest level present and removes only that level's tags.
 */
final class SplitParts {
  static final String TAG = "split:";
  static final String INFO = "split-info:";

  private SplitParts() {}

  /** What the tags of one level say about a part. */
  record Part(int depth, int index, int count, String kind, String group, String info) {}

  /** The message with the marks for a new, deeper level added. */
  static Message mark(Message part, String group, int index, int count, String kind, String info) {
    int depth = 1;
    Part existing = find(part);
    if (existing != null) {
      depth = existing.depth() + 1;
    }
    Set<String> tags = new LinkedHashSet<>(part.tags());
    tags.add(TAG + depth + ":" + index + ":" + count + ":" + kind + ":" + group);
    if (info != null) {
      tags.add(INFO + depth + ":" + URLEncoder.encode(info, StandardCharsets.UTF_8));
    }
    return part.withTags(tags);
  }

  /** The deepest level's marks, or null if the message is not a part. */
  static Part find(Message message) {
    return find(message.tags());
  }

  /** The deepest level's marks in a set of tags, or null if they are not a part's. */
  static Part find(Set<String> tags) {
    Part best = null;
    for (String tag : tags) {
      Part p = parse(tag, tags);
      if (p != null && (best == null || p.depth() > best.depth())) {
        best = p;
      }
    }
    return best;
  }

  private static Part parse(String tag, Set<String> all) {
    if (!tag.startsWith(TAG)) {
      return null;
    }
    String[] f = tag.substring(TAG.length()).split(":", 5);
    if (f.length != 5) {
      return null;
    }
    try {
      int depth = Integer.parseInt(f[0]);
      String info = null;
      String prefix = INFO + depth + ":";
      for (String t : all) {
        if (t.startsWith(prefix)) {
          info = URLDecoder.decode(t.substring(prefix.length()), StandardCharsets.UTF_8);
        }
      }
      return new Part(depth, Integer.parseInt(f[1]), Integer.parseInt(f[2]), f[3], f[4], info);
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /** The message without the marks of one level. */
  static Message unmark(Message message, Part part) {
    Set<String> tags = new LinkedHashSet<>();
    String tagStart = TAG + part.depth() + ":";
    String infoStart = INFO + part.depth() + ":";
    for (String t : message.tags()) {
      if (!t.startsWith(tagStart) && !t.startsWith(infoStart)) {
        tags.add(t);
      }
    }
    return message.withTags(tags);
  }
}
