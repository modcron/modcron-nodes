// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.util.List;

/**
 * The code a person can insert into a JS Function's Code field: plain JavaScript on its own lines,
 * grouped for a menu. At most 20, and each one is run by {@code JsFunctionSnippetsTest}.
 *
 * <p>A snippet names things the script is likely to have: the default output {@code out}, a second
 * output {@code other}, a store {@code orders} that the Stores field lists. Change the names after
 * inserting.
 */
final class JsFunctionSnippets {
  private JsFunctionSnippets() {}

  /** One menu entry. */
  record Item(String label, String group, String code) {}

  static final String MESSAGE = "Message";
  static final String OUTPUTS = "Outputs";
  static final String CONTEXT = "Context";
  static final String HISTORY = "History";
  static final String LOG = "Log";
  static final String STORES = "Stores";
  static final String ERRORS = "Errors";

  static final List<Item> ALL =
      List.of(
          new Item(
              "Read a payload value, with a fallback",
              MESSAGE,
              "const name = message.payload?.name ?? 'unknown';\n"),
          new Item("Add a tag", MESSAGE, "message.tags.push('checked');\n"),
          new Item("Send to one named output", OUTPUTS, "return [['out', message]];\n"),
          new Item(
              "Send to several outputs",
              OUTPUTS,
              "return [['out', message], ['other', message]];\n"),
          new Item(
              "Send a copy to every output",
              OUTPUTS,
              "const outputs = ['out', 'other'];\nreturn outputs.map((name) => [name, message]);\n"),
          new Item("Send nothing", OUTPUTS, "return null;\n"),
          new Item("Get a node context value", CONTEXT, "const count = context.node.get('count') ?? 0;\n"),
          new Item("Set a node context value", CONTEXT, "context.node.set('last', message.payload);\n"),
          new Item(
              "Get a flow context value", CONTEXT, "const shared = context.flow.get('shared') ?? null;\n"),
          new Item(
              "Set a flow context value", CONTEXT, "context.flow.set('shared', message.payload);\n"),
          new Item(
              "Count in node context",
              CONTEXT,
              "const count = context.node.update('count', (n) => (n ?? 0) + 1);\n"),
          new Item(
              "Catch ContextFull",
              CONTEXT,
              """
              try {
                context.node.set('last', message.payload);
              } catch (e) {
                if (e.name !== 'ContextFull') throw e;
                log.warn('The node context is full: ' + e.message);
              }
              """),
          new Item(
              "Get the previous hop's payload",
              HISTORY,
              """
              const hop = message.previous(1);
              const before = hop && !hop.payloadNotKept ? hop.payload : null;
              """),
          new Item(
              "Get the payload from a named node",
              HISTORY,
              """
              const named = message.previousByName('Fetch');
              const fetched = named && !named.payloadNotKept ? named.payload : null;
              """),
          new Item(
              "Log info with a value",
              LOG,
              "log.info('payload: ' + JSON.stringify(message.payload));\n"),
          new Item("Get a record", STORES, "const order = store('orders').get('order-1');\n"),
          new Item(
              "Put a record that is forgotten after 30 days",
              STORES,
              "store('orders').put('order-1', message.payload, { forgetAfter: '30d' });\n"),
          new Item(
              "Find records where a field has a value",
              STORES,
              "const open = store('orders').find({ where: { status: 'open' }, limit: 10 });\n"),
          new Item("Throw to the error output with words", ERRORS, "throw new Error('The payload has no name');\n"),
          new Item(
              "Read the error on a message",
              ERRORS,
              "const why = message.error ? message.error.what : null;\n"));
}
