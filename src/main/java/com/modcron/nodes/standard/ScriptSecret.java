// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.ServiceType;

/**
 * The service type {@code script-secret}: one secret value that Execute Script gives a script as an
 * environment variable. The value is kept in the server's encrypted secrets file; this record never prints it.
 */
@ServiceType(
    id = "script-secret",
    name = "Script secret",
    icon = "key",
    description =
        """
        A secret value for Execute Script to give a script as an environment variable, such as \
        a password or a token. It is kept in the server's encrypted secrets file, never in the \
        flow.

        ## Good to know

        It is never shown again after saving, and never appears in the configuration, a log, \
        an error or a preview. To change it, enter a new one.""")
public record ScriptSecret(
    @Field(
            label = "Secret",
            kind = FieldKind.SECRET,
            help =
                "The value the script gets. It is kept in the server's encrypted "
                + "secrets file and is never shown again after saving.\n\n"
                + "A script that prints it puts it in its own output, so keep "
                + "scripts that handle secrets from echoing them.")
        String secret) {

  /** Never prints the secret, whatever logs a record. */
  @Override
  public String toString() {
    return "ScriptSecret[secret=hidden]";
  }

  /** The value of the service a node names, checked. */
  static String of(NodeHost<?> host, String name, String variable) throws NodeError {
    if (name == null || name.isBlank()) {
      throw new NodeError(
          "Environment variable " + variable + " has no value and no Script secret service.");
    }
    ScriptSecret s = host.service(name.strip(), ScriptSecret.class);
    if (s == null || s.secret == null || s.secret.isEmpty()) {
      throw new NodeError("The Script secret service " + name.strip() + " holds no secret.");
    }
    return s.secret;
  }
}
