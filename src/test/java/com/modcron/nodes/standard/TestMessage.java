// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Attachment;
import com.modcron.node.ErrorRecord;
import com.modcron.node.Hop;
import com.modcron.node.Message;
import com.modcron.node.Path;
import com.modcron.node.PendingReply;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** A minimal message for tests. */
record TestMessage(
    JsonNode payload,
    Set<String> tags,
    int priority,
    List<Hop> history,
    PendingReply replyHandle,
    Map<String, Attachment> attachments,
    List<com.modcron.node.MessageRef> sources,
    String id,
    ErrorRecord error,
    Map<String, String> secrets)
    implements Message {

  TestMessage(
      JsonNode payload,
      Set<String> tags,
      int priority,
      List<Hop> history,
      PendingReply replyHandle,
      Map<String, Attachment> attachments,
      List<com.modcron.node.MessageRef> sources,
      String id,
      ErrorRecord error) {
    this(payload, tags, priority, history, replyHandle, attachments, sources, id, error, Map.of());
  }

  /** The same message, its node able to use the secret (as the engine's lookup would give it). */
  TestMessage withSecret(String name, String value) {
    Map<String, String> s = new java.util.LinkedHashMap<>(secrets);
    s.put(name, value);
    return new TestMessage(
        payload, tags, priority, history, replyHandle, attachments, sources, id, error, Map.copyOf(s));
  }

  @Override
  public String secretValue(String name) {
    return secrets.get(name);
  }

  TestMessage(
      JsonNode payload,
      Set<String> tags,
      int priority,
      List<Hop> history,
      PendingReply replyHandle,
      Map<String, Attachment> attachments,
      List<com.modcron.node.MessageRef> sources,
      String id) {
    this(payload, tags, priority, history, replyHandle, attachments, sources, id, null);
  }

  /** The same message as if it had left a node by its error output. */
  TestMessage withError(ErrorRecord e) {
    return new TestMessage(
        payload, tags, priority, history, replyHandle, attachments, sources, id, e, secrets);
  }

  TestMessage(
      JsonNode payload,
      Set<String> tags,
      int priority,
      List<Hop> history,
      PendingReply replyHandle,
      Map<String, Attachment> attachments,
      List<com.modcron.node.MessageRef> sources) {
    this(payload, tags, priority, history, replyHandle, attachments, sources, "m1");
  }

  /** The same message with another id. */
  TestMessage withId(String newId) {
    return new TestMessage(
        payload, tags, priority, history, replyHandle, attachments, sources, newId, error, secrets);
  }

  TestMessage(
      JsonNode payload,
      Set<String> tags,
      int priority,
      List<Hop> history,
      PendingReply replyHandle,
      Map<String, Attachment> attachments) {
    this(payload, tags, priority, history, replyHandle, attachments, List.of());
  }

  TestMessage(
      JsonNode payload,
      Set<String> tags,
      int priority,
      List<Hop> history,
      PendingReply replyHandle) {
    this(payload, tags, priority, history, replyHandle, Map.of());
  }

  static final JsonMapper JSON = JsonMapper.builder().build();

  static TestMessage of(String json) {
    return new TestMessage(JSON.readTree(json), Set.of(), 5, List.of(), null);
  }

  public String parentId() {
    return "m0";
  }

  public String traceId() {
    return "t1";
  }

  public List<com.modcron.node.MessageRef> sources() {
    return sources;
  }

  public Message withSources(List<? extends Message> from) {
    return new TestMessage(
        payload,
        tags,
        priority,
        history,
        replyHandle,
        attachments,
        from.stream().map(m -> new com.modcron.node.MessageRef(m.id(), m.traceId())).toList(),
        id,
        error);
  }

  public Message withPayload(JsonNode p) {
    return new TestMessage(
        p, tags, priority, history, replyHandle, attachments, sources, id, error, secrets);
  }

  public Message withValueAt(String path, JsonNode value) {
    return Path.parse(path).write(this, value);
  }

  public JsonNode valueAt(String path) {
    return Path.parse(path).read(this);
  }

  public Message withTags(Set<String> t) {
    return new TestMessage(
        payload, new LinkedHashSet<>(t), priority, history, replyHandle,
        attachments, sources, id, error, secrets);
  }

  public Message withPriority(int p) {
    return new TestMessage(payload, tags, p, history, replyHandle, attachments, sources, id, error, secrets);
  }

  public Message withAttachment(String name, String contentType, byte[] bytes) {
    Map<String, Attachment> a = new java.util.LinkedHashMap<>(attachments);
    a.put(name, new Att(name, contentType, bytes.clone()));
    return new TestMessage(payload, tags, priority, history, replyHandle, a, sources, id, error, secrets);
  }

  public Message withoutAttachment(String name) {
    Map<String, Attachment> a = new java.util.LinkedHashMap<>(attachments);
    a.remove(name);
    return new TestMessage(payload, tags, priority, history, replyHandle, a, sources, id, error, secrets);
  }

  /** A simple attachment. */
  record Att(String name, String contentType, byte[] bytes) implements Attachment {
    public long size() {
      return bytes.length;
    }

    public String checksum() {
      return "test";
    }

    public java.io.InputStream openStream() {
      return new java.io.ByteArrayInputStream(bytes);
    }

    public java.nio.ByteBuffer asReadOnlyBuffer() {
      return java.nio.ByteBuffer.wrap(bytes).asReadOnlyBuffer();
    }

    public byte[] copyBytes() {
      return bytes.clone();
    }

    public byte[] bytesDoNotModify() {
      return bytes;
    }
  }

  public Message withReplyHandle(PendingReply reply) {
    return new TestMessage(
        payload, tags, priority, history, reply, attachments, sources, id, error, secrets);
  }

  TestMessage withHistory(List<Hop> h) {
    return new TestMessage(
        payload, tags, priority, h, replyHandle, attachments, sources, id, error, secrets);
  }

  public Hop previous(int hopsBack) {
    int i = history.size() - hopsBack;
    return hopsBack >= 1 && i >= 0 ? history.get(i) : null;
  }

  public Hop previousByType(String type) {
    for (int i = history.size() - 1; i >= 0; i--) {
      if (history.get(i).nodeTypeId().equals(type)) return history.get(i);
    }
    return null;
  }

  public Hop previousByName(String name) {
    for (int i = history.size() - 1; i >= 0; i--) {
      if (history.get(i).nodeName().equals(name)) return history.get(i);
    }
    return null;
  }
}
