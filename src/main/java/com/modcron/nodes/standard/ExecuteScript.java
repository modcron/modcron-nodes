// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import com.modcron.node.Choice;
import com.modcron.node.DraftView;
import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.FormView;
import com.modcron.node.MemoryEstimate;
import com.modcron.node.MemoryLease;
import com.modcron.node.Message;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.NodeType;
import com.modcron.node.NotWhenSimulating;
import com.modcron.node.Outputs;
import com.modcron.node.Overloaded;
import com.modcron.node.Path;
import com.modcron.node.Problem;
import com.modcron.node.ProcessNode;
import com.modcron.node.ScriptResult;
import com.modcron.node.ScriptRun;
import java.nio.charset.Charset;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@NodeType(
    id = "execute-script",
    name = "Execute Script",
    category = "code",
    icon = "terminal-2",
    simulateSafe = true,
    description =
        """
        A script runs as Modcron's own user and can do whatever that user can. Only scripts in \
        folders the server's operator has named can run; keep those folders read-only. A \
        server with no script folders runs none: the operator names them in modcron.scripts.

        This node runs one script from such a folder, never a command line you type in a flow.

        ## Input

        - Folder is one of the server's script folders and Script a name in it (no path, no \
        '/' and no '..'; a name from the message is checked against the folder's scripts when \
        it runs).
        - Each Argument is passed to the script as it is, never through a shell, so spaces, \
        quotes and $ need no care.
        - Stdin can come from text of the message or an attachment.
        - The script gets a clean environment (PATH, LANG and HOME) and the Environment rows; \
        a secret comes only from a Script secret service.

        ## Output

        The result is put at Result path as `{exitCode, stdout, stderr, truncated, timedOut, \
        tookMs}`, with stdout and stderr as text, or as attachments called stdout and stderr, \
        and the message goes on by 'out'.

        A script that ends with a non-zero exit code is a result, unless 'Non-zero exit is an \
        error' is on: then it goes to the error output with the exit code and the last lines \
        of stderr.

        ## Limits

        The script and its children are stopped at the Script time limit, and when the node stops.

        Output limit is the most of stdout, and of stderr, kept: the rest is dropped and \
        'truncated' is true, and the script is not stopped for it.

        ## Errors

        These always go to the error output in words:

        - a script that runs past its time limit, or is stopped;
        - a script not in the folder;
        - a folder this node may not use;
        - a server with no script folders;
        - one with too many scripts running at once.

        ## Good to know

        A script that may have started is never run again by this node.

        Safe to simulate: simulate runs nothing and shows the folder, the script, the \
        arguments and the names of the environment variables (never a secret).""")
public class ExecuteScript implements ProcessNode<ExecuteScript.Config> {
  static final long DEFAULT_OUTPUT_KIB = 1024;
  static final double DEFAULT_TIME_LIMIT_SECONDS = 60;
  static final double MAX_TIME_LIMIT_SECONDS = 86_400;
  static final List<String> STDIN_FROM = List.of("none", "payload-text", "attachment");
  static final List<String> OUTPUT_AS = List.of("text", "attachments");
  private static final Pattern VARIABLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
  private static final int TAIL_LINES = 5;
  private static final int TAIL_CHARS = 600;

  /** One variable the script gets: a value, or the secret of a Script secret service. */
  public record Variable(
      @Field(
              label = "Name",
              kind = FieldKind.TEXT,
              required = true,
              help =
                  "The variable's name: letters, digits and '_', not starting with a digit, such"
                      + " as REPORT_DATE.")
          String name,
      @Field(
              label = "Value",
              kind = FieldKind.TEXT,
              templates = true,
              help =
                  "The value, which may contain {{path}} templates. Leave empty when the value is"
                      + " a secret from a service. Never type a password here: use a Script secret"
                      + " service.")
          String value,
      @Field(
              label = "Secret from",
              kind = FieldKind.SERVICE,
              serviceType = "script-secret",
              help =
                  "A Script secret service whose secret is the value, instead of Value. The secret"
                      + " is never shown, logged or put in a preview.")
          String secretFrom) {}

  public record Config(
      @Field(
              label = "Folder",
              kind = FieldKind.SELECT,
              optionsFrom = "folders",
              required = true,
              help =
                  "The name of one of the server's script folders, as the server's operator wrote"
                      + " it in modcron.scripts.folders. A folder this node's namespace may not use"
                      + " is refused as if it did not exist.")
          String folder,
      @Field(
              label = "Script",
              kind = FieldKind.SELECT,
              optionsFrom = "scripts",
              optionsDependOn = {"folder"},
              required = true,
              help =
                  "The script's name in the folder, such as backup.sh. No path, no "
                  + "'/' and no '..' (scripts in a subfolder of the folder are not "
                  + "offered or run: put the script in the folder itself).\n\n"
                  + "It may contain {{path}} templates; the filled-in name is "
                  + "checked against the folder's scripts when it runs, and one that "
                  + "is not there is refused in words.")
          String script,
      @Field(
              label = "Arguments",
              kind = FieldKind.LIST,
              templates = true,
              help =
                  "The script's arguments, one value each, which may contain "
                  + "{{path}} templates.\n\n"
                  + "Each is passed exactly as it is, never through a shell: spaces, "
                  + "quotes, $ and ; mean nothing special, so there is no quoting "
                  + "and no injection. A script that treats an argument starting "
                  + "with '-' as an option still does.")
          List<String> arguments,
      @Field(
              label = "Stdin from",
              kind = FieldKind.SELECT,
              options = {"none", "payload-text", "attachment"},
              defaultValue = "\"none\"",
              help =
                  "What the script reads on stdin.\n\n"
                  + "- none: nothing.\n"
                  + "- payload-text: the value at Text path, text as it is, any "
                  + "other value as JSON.\n"
                  + "- attachment: the bytes of an attachment of the message.")
          String stdinFrom,
      @Field(
              label = "Text path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              showWhen = "stdinFrom=payload-text",
              help = "Where the text for stdin is, such as payload or payload.text.")
          String textPath,
      @Field(
              label = "Attachment name",
              kind = FieldKind.TEXT,
              showWhen = "stdinFrom=attachment",
              help =
                  "Which attachment goes to stdin. Empty: the message's only attachment (a message"
                      + " with several goes to the error output).")
          String attachmentName,
      @Field(
              label = "Stdin encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "Windows-1252", "ISO-8859-1", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              showWhen = "stdinFrom=payload-text",
              help =
                  "The character encoding the text is written to stdin in. A character it cannot"
                      + " encode goes to the error output and nothing runs.")
          String stdinEncoding,
      @Field(
              label = "Environment",
              kind = FieldKind.ROWS,
              help =
                  "Variables the script gets beside PATH, LANG and HOME. Nothing of the server's"
                      + " own environment reaches the script. Each row has a Value or a secret"
                      + " from a Script secret service.")
          List<Variable> environment,
      @Field(
              label = "Script time limit (seconds)",
              kind = FieldKind.NUMBER,
              defaultValue = "60",
              help =
                  "How long the script may run, in seconds; fractions are allowed. Past it the"
                      + " script and its children are stopped and the message goes to the error"
                      + " output. Default 60.")
          Double timeLimit,
      @Field(
              label = "Output limit (KB)",
              kind = FieldKind.NUMBER,
              defaultValue = "1024",
              help =
                  "The most stdout, and separately stderr, that is kept, in KB "
                  + "(1024 is 1 MB), held in the server's working memory. The rest "
                  + "is read and dropped and the result has truncated: true; the "
                  + "script is not stopped for it.\n\n"
                  + "The server may allow less. Default 1024.")
          Long outputLimit,
      @Field(
              label = "Result path",
              kind = FieldKind.PATH,
              defaultValue = "\"payload\"",
              help =
                  "Where the result {exitCode, stdout, stderr, truncated, timedOut, tookMs} is"
                      + " written. Only payload, tags and priority can be written.")
          String resultPath,
      @Field(
              label = "Output as",
              kind = FieldKind.SELECT,
              options = {"text", "attachments"},
              defaultValue = "\"text\"",
              help =
                  "text: stdout and stderr in the result as text in Output encoding. attachments:"
                      + " attachments called stdout and stderr (bytes as they came), and the result"
                      + " holds their sizes in stdout and stderr, not their content.")
          String outputAs,
      @Field(
              label = "Output encoding",
              kind = FieldKind.SELECT,
              options = {"UTF-8", "Windows-1252", "ISO-8859-1", "UTF-16"},
              defaultValue = "\"UTF-8\"",
              showWhen = "outputAs=text",
              help =
                  "The character encoding the script writes its output in. Bytes that are not valid"
                      + " in it are replaced with �.")
          String outputEncoding,
      @Field(
              label = "Non-zero exit is an error",
              kind = FieldKind.BOOLEAN,
              defaultValue = "false",
              help =
                  "Off (the default): a script that ends with a non-zero exit code is a result,"
                      + " with its exitCode, and goes on by 'out'. On: it goes to the error output"
                      + " with the exit code and the last lines of its stderr.")
          Boolean nonZeroIsError) {}

  /** The live choices of Folder and of Script (the scripts of the chosen folder): names only. */
  @Override
  public List<Choice> options(String source, Config c, FormView form) throws NodeError {
    List<String> names =
        "folders".equals(source)
            ? form.scripts().folders()
            : blank(c.folder()) ? List.of() : form.scripts().list(c.folder().strip());
    // a script in a subfolder (db/dump) is not offered: a name here is a plain file name
    return names.stream().filter(n -> !"folders".equals(source) ? !n.contains("/") : true).map(Choice::of).toList();
  }

  @Override
  public Outputs onMessage(Message in, NodeHost<Config> host) throws NodeError {
    Config c = host.config();
    String folder = c.folder() == null ? "" : c.folder().strip();
    if (folder.isEmpty()) throw new NodeError("Folder is empty: name one of the server's script folders.");
    String scriptTemplate = c.script() == null ? "" : c.script().strip();
    String script;
    try {
      script = Path.render(scriptTemplate, in);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Script: " + e.getMessage(), e);
    }
    String bad = badScriptName(script);
    if (bad != null) throw new NodeError("Script " + shown(Paths.shown(scriptTemplate, in, script)) + ": " + bad);

    List<String> args = new ArrayList<>();
    List<String> argsShown = new ArrayList<>();
    // values filled in from secrets: never in the node's words, its preview or the script's output it quotes
    List<String> filled = new ArrayList<>();
    if (c.arguments() != null)
      for (String a : c.arguments()) {
        String t = a == null ? "" : a;
        try {
          args.add(Path.render(t, in));
        } catch (IllegalArgumentException e) {
          throw new NodeError("Arguments: " + e.getMessage(), e);
        }
        argsShown.add(Paths.shown(t, in, args.getLast()));
        fill(t, in, filled);
      }
    for (String a : args)
      if (a.indexOf('\0') >= 0) throw new NodeError("An argument holds a NUL character, which a script cannot be given.");

    Map<String, String> env = new LinkedHashMap<>();
    List<String> secrets = new ArrayList<>();
    boolean simulating = host.simulating();
    if (c.environment() != null) {
      for (Variable v : c.environment()) {
        String name = v == null || v.name() == null ? "" : v.name().strip();
        if (!VARIABLE.matcher(name).matches())
          throw new NodeError("Environment variable name " + shown(name) + " is not valid: use letters, digits and '_', not starting with a digit.");
        if (env.containsKey(name)) throw new NodeError("Environment variable " + name + " is given twice.");
        String value;
        if (v.secretFrom() != null && !v.secretFrom().isBlank()) {
          // a preview never reads the secret: it says only that the variable is one
          value = simulating ? "" : ScriptSecret.of(host, v.secretFrom(), name);
          if (!value.isEmpty()) secrets.add(value);
        } else {
          String t = v.value() == null ? "" : v.value();
          try {
            value = Path.render(t, in);
          } catch (IllegalArgumentException e) {
            throw new NodeError("Environment variable " + name + ": " + e.getMessage(), e);
          }
          fill(t, in, filled);
        }
        if (value.indexOf('\0') >= 0)
          throw new NodeError("Environment variable " + name + " holds a NUL character, which a script cannot be given.");
        env.put(name, value);
      }
    }
    secrets.addAll(filled);

    double seconds = c.timeLimit() == null ? DEFAULT_TIME_LIMIT_SECONDS : c.timeLimit();
    if (!(seconds > 0) || seconds > MAX_TIME_LIMIT_SECONDS)
      throw new NodeError("Script time limit must be more than 0 and at most " + (long) MAX_TIME_LIMIT_SECONDS + " seconds.");
    long kib = c.outputLimit() == null ? DEFAULT_OUTPUT_KIB : c.outputLimit();
    if (kib < 1) throw new NodeError("Output limit must be at least 1 KB.");
    byte[] stdin = stdin(in, c);
    String stdinSecret =
        "payload-text".equals(c.stdinFrom()) ? NetworkNodes.secretAt(c.textPath()) : null;
    if (stdinSecret != null) {
      String v = in.secretValue(stdinSecret);
      if (v != null && !v.isEmpty()) secrets.add(v); // blanked in the output quoted, as the others
    }

    // The name is looked for in the folder first: a name that is not there is said so in words,
    // with the choices, and nothing is started.
    List<String> names = host.scripts().list(folder);
    if (!names.contains(script)) throw new NodeError(notThere(folder, script, names));

    String resultPath = blank(c.resultPath()) ? "payload" : c.resultPath();
    Path target;
    try {
      target = Path.parse(resultPath);
    } catch (IllegalArgumentException e) {
      throw new NodeError("Result path: " + e.getMessage(), e);
    }

    if (simulating) return Outputs.to("out", target.write(in, preview(host, folder, Paths.shown(scriptTemplate, in, script), argsShown, env, seconds, kib, stdin)));

    ScriptRun run =
        ScriptRun.of(folder, script)
            .args(args)
            .env(env)
            .timeLimit(Duration.ofMillis(Math.max(1, Math.round(seconds * 1000))))
            .outputMax(kib * Sizes.KIB);
    if (stdin != null) run = run.stdin(stdin);
    ScriptResult r;
    try {
      r = host.scripts().run(run); // never repeated: no retry anywhere below, whatever happens
    } catch (NotWhenSimulating e) {
      return Outputs.to("out", target.write(in, preview(host, folder, Paths.shown(scriptTemplate, in, script), argsShown, env, seconds, kib, stdin)));
    } catch (Overloaded e) {
      throw new NodeError("The script " + folder + "/" + script + " did not start: " + Why.of(e), e);
    }
    String ref = folder + "/" + script;
    if (r.timedOut())
      throw new NodeError(
          "The script " + ref + " ran past its time limit of " + seconds(seconds) + " and was stopped, with its children.");
    // The Node API gives -1 only for a run past its time limit, caught above. A negative code
    // without that is left to a server or system that reports one for a run it did not see end.
    if (r.exitCode() < 0)
      throw new NodeError("The script " + ref + " was stopped before it ended.");
    if (Boolean.TRUE.equals(c.nonZeroIsError()) && r.exitCode() != 0)
      throw new NodeError(
          "The script " + ref + " ended with exit code " + r.exitCode() + tail(r, c, secrets));

    boolean attachments = "attachments".equals(c.outputAs());
    Charset cs = TextDecoding.charset(c.outputEncoding());
    MemoryLease lease = new FirstReserve(host.memory(), "A lower Output limit (KB) asks for less.");
    ObjectNode result = host.json().objectNode();
    result.put("exitCode", r.exitCode());
    Message out = in;
    try {
      if (attachments) {
        lease.grow(MemoryEstimate.bytes((long) r.stdout().length + r.stderr().length));
        result.put("stdout", r.stdout().length);
        result.put("stderr", r.stderr().length);
        out = out.withAttachment(lease.attachment("stdout", "application/octet-stream", r.stdout()));
        out = out.withAttachment(lease.attachment("stderr", "application/octet-stream", r.stderr()));
      } else {
        lease.grow(MemoryEstimate.text((long) r.stdout().length + r.stderr().length));
        result.put("stdout", new String(r.stdout(), cs));
        result.put("stderr", new String(r.stderr(), cs));
      }
    } catch (Overloaded e) {
      lease.close();
      throw new NodeError("The script " + ref + " ran and ended with exit code " + r.exitCode()
          + ", but its output does not fit in the server's memory now, so the result is dropped (the script is not run again): " + e.getMessage(), e);
    }
    result.put("truncated", r.truncated());
    result.put("timedOut", false);
    result.put("tookMs", r.took().toMillis());
    return Outputs.to("out", target.write(out, result));
  }

  // stdin

  private static byte[] stdin(Message in, Config c) throws NodeError {
    String from = c.stdinFrom() == null ? "none" : c.stdinFrom();
    if (from.equals("none")) return null;
    return FileWrite.content(in, from, c.attachmentName(), c.textPath(), false, c.stdinEncoding(), "send").bytes();
  }

  /** Adds the values of the secrets the template names (those the node may use) to the list. */
  private static void fill(String template, Message in, List<String> filled) {
    if (!Paths.namesSecret(template)) return;
    for (String p : Path.templatePaths(template)) {
      try {
        Path path = Path.parse(p);
        String v = path.isSecret() ? in.secretValue(path.secretName()) : null;
        if (v != null && !v.isEmpty()) filled.add(v);
      } catch (IllegalArgumentException e) {
        // not a path: its render said so
      }
    }
  }

  // the preview

  private static JsonNode preview(
      NodeHost<Config> host, String folder, String script, List<String> args,
      Map<String, String> env, double seconds, long kib, byte[] stdin) {
    ObjectNode o = host.json().objectNode();
    o.put("simulated", true);
    o.put("folder", folder);
    o.put("script", script);
    ArrayNode a = o.putArray("arguments");
    args.forEach(a::add);
    ArrayNode names = o.putArray("environment");
    env.keySet().forEach(names::add);
    o.put("stdinBytes", stdin == null ? 0 : stdin.length);
    o.put("timeLimitSeconds", seconds);
    o.put("outputLimitKiB", kib);
    host.log().info("Simulated: would run " + folder + "/" + script + " with " + args.size() + " arguments and " + env.size() + " environment variables; nothing was run.");
    return o;
  }

  // words

  private static String notThere(String folder, String script, List<String> names) {
    String choices =
        names.isEmpty()
            ? "The folder has no scripts."
            : "The folder has: " + String.join(", ", names.subList(0, Math.min(10, names.size()))) + (names.size() > 10 ? ", …" : ".");
    return "There is no script " + shown(script) + " in the script folder " + folder + ". " + choices;
  }

  private static String tail(ScriptResult r, Config c, List<String> secrets) {
    String text = new String(r.stderr(), TextDecoding.charset(c.outputEncoding())).strip();
    for (String s : secrets) if (s.length() >= 3) text = text.replace(s, "•••");
    if (text.isEmpty()) return "; it wrote nothing on stderr.";
    String[] lines = text.split("\\R");
    int from = Math.max(0, lines.length - TAIL_LINES);
    String t = String.join("\n", java.util.Arrays.copyOfRange(lines, from, lines.length));
    if (t.length() > TAIL_CHARS) t = "…" + t.substring(t.length() - TAIL_CHARS);
    return ". The end of its stderr:\n" + t;
  }

  private static String seconds(double s) {
    return (s == Math.rint(s) ? String.valueOf((long) s) : String.valueOf(s)) + " s";
  }

  /** A name from outside, cut short and with control characters escaped, for a message. */
  static String shown(String s) {
    StringBuilder b = new StringBuilder("'");
    for (int i = 0; i < s.length() && i < 80; i++) {
      char ch = s.charAt(i);
      if (ch < 32 || ch == 127) b.append(String.format("\\u%04x", (int) ch));
      else b.append(ch);
    }
    if (s.length() > 80) b.append('…');
    return b.append('\'').toString();
  }

  /** Why a script name is not one, or null. A name is a plain file name in the folder. */
  static String badScriptName(String name) {
    if (name.isEmpty()) return "the name is empty: choose a script in the folder.";
    if (name.equals(".") || name.contains("..")) return "'..' is not allowed in a name.";
    if (name.contains("/") || name.contains("\\"))
      return "a script is named without a path: no '/' (the folder is Folder).";
    for (int i = 0; i < name.length(); i++)
      if (name.charAt(i) < 32 || name.charAt(i) == 127) return "the name holds a control character.";
    return null;
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  // draft check

  @Override
  public List<Problem> validate(Config c, DraftView draft) {
    List<Problem> problems = new ArrayList<>();
    if (blank(c.folder())) problems.add(Problem.error("folder", "Name one of the server's script folders."));
    else if (draft != null) {
      List<String> folders = draft.scriptFolders();
      if (folders.isEmpty())
        problems.add(
            Problem.warning(
                "folder",
                "This server has no script folders: the operator names them in modcron.scripts, and"
                    + " until then no script runs."));
      else if (!folders.contains(c.folder().strip()))
        problems.add(
            Problem.warning(
                "folder",
                "No script folder " + shown(c.folder().strip()) + " here; there are " + folders + "."));
    }
    boolean templated = false;
    if (blank(c.script())) {
      problems.add(Problem.error("script", "Name the script to run."));
    } else {
      Paths.checkTemplate("script", c.script(), problems);
      if (hasTemplate(c.script())) templated = true;
      else {
        String bad = badScriptName(c.script().strip());
        if (bad != null) problems.add(Problem.error("script", "Script " + shown(c.script().strip()) + ": " + bad));
      }
    }
    if (c.arguments() != null)
      for (String a : c.arguments()) {
        if (a == null) continue;
        Paths.checkTemplate("arguments", a, problems);
        if (hasTemplate(a)) templated = true;
      }
    if (c.environment() != null) {
      List<String> seen = new ArrayList<>();
      for (Variable v : c.environment()) {
        if (v == null) continue;
        String name = v.name() == null ? "" : v.name().strip();
        if (!VARIABLE.matcher(name).matches())
          problems.add(Problem.error("environment", "Environment variable name " + shown(name) + " is not valid: use letters, digits and '_', not starting with a digit."));
        else if (seen.contains(name)) problems.add(Problem.error("environment", "Environment variable " + name + " is given twice."));
        seen.add(name);
        boolean secret = !blank(v.secretFrom());
        if (secret && !blank(v.value()))
          problems.add(Problem.error("environment", name + " has both a Value and a secret: use one."));
        if (!secret && v.value() != null) {
          Paths.checkTemplate("environment", v.value(), problems);
          if (hasTemplate(v.value())) templated = true;
        }
      }
    }
    if (c.stdinFrom() != null && !STDIN_FROM.contains(c.stdinFrom()))
      problems.add(Problem.error("stdinFrom", "Choose none, payload-text or attachment."));
    if (c.outputAs() != null && !OUTPUT_AS.contains(c.outputAs()))
      problems.add(Problem.error("outputAs", "Choose text or attachments."));
    if (c.timeLimit() != null && (!(c.timeLimit() > 0) || c.timeLimit() > MAX_TIME_LIMIT_SECONDS))
      problems.add(Problem.error("timeLimit", "Script time limit must be more than 0 and at most " + (long) MAX_TIME_LIMIT_SECONDS + " seconds."));
    if (c.outputLimit() != null && c.outputLimit() < 1)
      problems.add(Problem.error("outputLimit", "Output limit must be at least 1 KB."));
    if (!blank(c.resultPath())) Paths.checkPath("resultPath", c.resultPath(), problems);
    if (!blank(c.textPath())) Paths.checkPath("textPath", c.textPath(), problems);
    if (templated) {
      List<String> triggers = draft == null ? List.of() : draft.outsideInputTriggersUpstream();
      if (!triggers.isEmpty())
        problems.add(
            Problem.warning(
                "script",
                "The script's name, arguments or environment take values from the message, and the message comes from "
                    + String.join(", ", triggers)
                    + ", where someone outside the server wrote it. They choose what the script is given, and may choose which"
                    + " of the folder's scripts runs. A script runs as Modcron's own user: check every value before it reaches the script."));
    }
    return problems;
  }

  private static boolean hasTemplate(String s) {
    return s != null && s.contains("{{");
  }

  @Override
  public com.modcron.node.Facts facts(Config c) {
    return com.modcron.node.Facts.script();
  }
}
