/**
 * Dependency-free policy for the OpenCode Promise plugin API (2.2.1).
 *
 * This is an anti-footgun text scanner, NOT a security boundary. A process with
 * the same UID can bypass shell scanning through another program, D-Bus, or OS
 * APIs. Filesystem, systemd and release interlocks remain necessary. No claim
 * of complete coverage is made. All production mutations are denied, never ask.
 */
import fs from "node:fs";
import path from "node:path";

export const PRODUCTION_ROOTS = Object.freeze([
  "/home/pc/services/freerouter",
  "/home/pc/services/nim-images",
  "/home/pc/.config/systemd/user",
  "/home/pc/projects/intercept_nvidia_nim_web",
]);
export const WORKTREE_ROOT =
  "/home/pc/projects/intercept_nvidia_nim_web/.worktree";

export const RULES = Object.freeze([
  { id: "systemd-mutation", description: "Only narrowly allowlisted read-only systemctl invocations pass; every other systemctl form is denied." },
  { id: "systemd-indirect", description: "Deny unresolved or indirect systemctl, systemd-run and unresolved journalctl execution, including interpreter/wrapper indirection." },
  { id: "systemd-dbus", description: "Deny systemd lifecycle mutations through dbus-send, gdbus, busctl and equivalent D-Bus method calls." },
  { id: "production-process", description: "Deny signals and process lookup pipelines targeting production service/process names; ordinary unrelated signals are not blocked." },
  { id: "clash-reload", description: "Deny production Clash/Mihomo reload, restart and lifecycle API requests." },
  { id: "release-live", description: "Deny FreeRouter release deploy/rollback --apply or --live-systemd and every non-false FREEROUTER_LIVE_SYSTEMD value; dry-runs remain available." },
  { id: "production-write", description: "Deny edit/write/patch and shell writes beneath production roots, after .. and existing symlink resolution." },
  { id: "unresolved-suspicious", description: "Fail closed for dynamic command names/verbs, dangerous option values and path-like targets that cannot be resolved safely." },
]);

export class ProductionDenied extends Error {
  constructor(rule, reason) {
    super(`[freerouter.production-guard/${rule}] ${reason}`);
    this.name = "ProductionDenied";
    this.code = "FREEROUTER_PRODUCTION_DENIED";
    this.rule = rule;
  }
}

const deny = (rule, reason) => ({ decision: "deny", rule, reason });
const ALLOW = Object.freeze({ decision: "allow" });
const SYSTEMCTL_READ = new Set([
  "show", "status", "list-units", "list-timers", "is-active", "is-enabled",
  "list-unit-files", "list-dependencies", "list-jobs", "list-sockets", "cat",
]);
const SYSTEMCTL_MUTATION = new Set([
  "start", "stop", "restart", "try-restart", "reload", "reload-or-restart",
  "try-reload-or-restart", "force-reload", "enable", "disable", "reenable",
  "mask", "unmask", "daemon-reload", "daemon-reexec", "kill", "isolate",
  "default", "rescue", "emergency", "halt", "poweroff", "reboot", "kexec",
  "suspend", "hibernate", "hybrid-sleep", "suspend-then-hibernate", "sleep",
  "set-default", "preset", "preset-all", "revert", "set-property", "edit",
  "link", "add-wants", "add-requires", "cancel", "reset-failed", "import-environment",
  "set-environment", "unset-environment", "freeze", "thaw", "clean", "switch-root",
]);
const SYSTEMCTL_GLOBAL_FLAGS = new Set([
  "-h", "--help", "-V", "--version", "-t", "--type", "-p", "--property",
  "-P", "--value", "-a", "--all", "--state", "--full", "--no-pager",
  "--no-legend", "--plain", "--no-ask-password", "--no-block", "--now",
  "--failed", "--user", "--system", "--quiet", "--output", "--lines",
  "--reverse", "--after", "--before", "--recursive", "--glob", "--timestamp",
  "--pager", "--job-mode", "--kill-who", "--signal", "--runtime", "--force",
]);
const SYSTEMCTL_VALUE_FLAGS = new Set([
  "-t", "--type", "-p", "--property", "--state", "--output", "--lines",
  "--timestamp", "--job-mode", "--kill-who", "--signal",
]);
const JOURNALCTL_VALUE_FLAGS = new Set([
  "-u", "--unit", "-t", "--identifier", "-p", "--priority", "-n", "--lines",
  "-o", "--output", "--since", "--until", "--directory", "--file", "--machine",
  "-D", "-M", "--cursor", "--after-cursor", "-k", "--dmesg", "--user-unit",
  "--facility", "--root", "--namespace", "--boot", "-b", "--catalog",
]);
const PRODUCTION_SERVICE =
  /(?:freerouter|nim-openai|nim_openai|nim-images|nim_images|nim-image|nim-web|nim_web|mihomo|clash)/i;
const DBUS_MUTATION =
  /(?:^|[. ])(?:Start|Stop|Restart|TryRestart|Reload|ReloadOrRestart|TryReloadOrRestart|ForceReload|Enable|Disable|Reenable|Mask|Unmask|Preset|Revert|SetProperty|Kill|Freeze|Thaw|ResetFailed|SetDefault|DaemonReload|DaemonReexec)(?:Unit|UnitFiles|Files|Environment)?\b/i;
const PATH_TOKEN = /(?:^|[^\w])(?:\.{0,2}\/|\/|~\/|(?:\$HOME|\$\{HOME\})\/)/;
const UNSAFE_WRITE_COMMANDS = new Set([
  "rm", "rmdir", "mv", "cp", "install", "ln", "tee", "dd", "truncate",
  "chmod", "chown", "chgrp", "touch", "mkdir", "mkfifo", "mknod", "rename",
  "sed", "perl", "rsync", "patch", "git", "tar", "unzip", "python", "python3",
  "node", "ruby", "shred", "setfacl", "mount", "umount", "unlink", "sqlite3",
]);
const INTERPRETERS = new Set([
  "python", "python3", "python3.12", "pypy", "pypy3", "perl", "ruby", "php",
  "node", "nodejs", "bun", "deno", "lua", "awk", "gawk", "mawk", "nawk",
]);
const WRAPPERS = new Set(["env", "nice", "nohup", "timeout", "stdbuf", "ionice"]);
const SHELLS = new Set(["sh", "bash", "dash", "zsh", "ksh", "fish"]);

function contained(root, candidate) {
  const rel = path.relative(root, candidate);
  return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
}

function inside(candidate, root) {
  return contained(root, candidate);
}

function pathText(value) {
  return value.replaceAll("\0", "").replace(/[,\s]+$/, "");
}

function resolveLinkChain(fsApi, target, depth = 0) {
  if (depth > 40) return null;
  const parts = path.resolve(target).split(path.sep).filter(Boolean);
  for (let i = 1; i <= parts.length; i += 1) {
    const prefix = path.join(path.sep, ...parts.slice(0, i));
    try {
      if (!fsApi.lstatSync(prefix).isSymbolicLink()) continue;
      const link = fsApi.readlinkSync(prefix);
      return resolveLinkChain(fsApi, path.resolve(path.dirname(prefix), link, ...parts.slice(i)), depth + 1);
    } catch (error) {
      if (error?.code === "ENOENT") return path.resolve(target);
      return null;
    }
  }
  return path.resolve(target);
}

function canonicalize(fsApi, target) {
  const realpath = fsApi.realpathSync.native ?? fsApi.realpathSync;
  try { return realpath.call(fsApi.realpathSync, target); }
  catch (error) {
    if (error?.code !== "ENOENT") return null;
    return resolveLinkChain(fsApi, target);
  }
}

function protectedPath(value, cwd, fsApi = fs) {
  if (typeof value !== "string") return null;
  let text = value.trim();
  if (text.startsWith("file://")) {
    try { text = decodeURIComponent(new URL(text).pathname); }
    catch { return "unresolved"; }
  }
  if (text.includes("$") || text.includes("`") || /[?*[{]/.test(text)) return "unresolved";
  if (!text || text.includes("\0")) return "unresolved";
  const normalized = path.resolve(cwd, pathText(text));
  const real = canonicalize(fsApi, normalized);
  if (real === null) return "unresolved";
  if (contained(WORKTREE_ROOT, real)) return null;
  if (PRODUCTION_ROOTS.some((root) => inside(real, root))) return "protected";
  // canonicalize also handles a missing leaf and dangling symlink chains.
  // Literal .worktree/.. paths must not escape by lexically starting with the
  // worktree prefix. Existing paths were canonicalized above; a missing path
  // that still resolves lexically into a worktree is safe.
  if (contained(WORKTREE_ROOT, normalized)) return null;
  if (PRODUCTION_ROOTS.some((root) => inside(normalized, root))) return "protected";
  return null;
}

function shellTokens(text) {
  const tokens = [];
  let current = "";
  let quote = null;
  let escaped = false;
  const push = () => {
    if (current) { tokens.push(current); current = ""; }
  };
  for (let i = 0; i < text.length; i += 1) {
    const char = text[i];
    if (escaped) { current += char; escaped = false; continue; }
    if (char === "\\" && quote !== "'") { escaped = true; continue; }
    if (quote) {
      if (char === quote) quote = null;
      else current += char;
      continue;
    }
    if (char === "'" || char === '"') { quote = char; continue; }
    if (char === "\n" || char === ";" || char === "|" || char === "&" ||
        char === "(" || char === ")" || char === "<" || char === ">") {
      push();
      tokens.push(char === "\n" ? ";" : char);
      continue;
    }
    if (/\s/.test(char)) { push(); continue; }
    current += char;
  }
  if (escaped || quote) return { tokens: [], malformed: true };
  push();
  return { tokens, malformed: false };
}

const executable = (token) => {
  const clean = token.replace(/^\{+/, "").replace(/[}\]]+$/, "");
  if (clean.includes("/")) return path.basename(clean);
  if (/^[A-Za-z_][A-Za-z0-9_]*=/.test(clean)) return null;
  return clean;
};

function commandSegments(tokens) {
  const segments = [];
  let current = [];
  const flush = () => {
    if (current.length) segments.push(current);
    current = [];
  };
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i];
    if ([";", "|", "&", "&&", "||", "(", ")"].includes(token)) { flush(); continue; }
    if (token === "<" || token === ">") {
      current.push(token);
      continue;
    }
    if (token === ">" && tokens[i + 1] === ">") continue;
    current.push(token);
  }
  flush();
  return segments;
}

function unwrap(tokens) {
  let effectiveCwd;
  let args = tokens.filter((token) => !["!", "time", "command", "builtin", "exec", "do", "then"].includes(token));
  if (["if", "while", "until"].includes(args[0])) args = args.slice(1);
  // VAR=value is a shell command prefix even without the `env` executable.
  while (/^[A-Za-z_][A-Za-z0-9_]*=/.test(args[0] ?? "")) args = args.slice(1);
  let suspicious = false;
  for (let rounds = 0; rounds < 5; rounds += 1) {
    if (SHELLS.has(executable(args[0] ?? ""))) {
      const index = args.findIndex((arg, i) => i > 0 && arg === "-c");
      if (index < 0 || !args[index + 1]) return { args, nested: [], suspicious: true, effectiveCwd };
      return { args, nested: [args[index + 1]], suspicious: false, effectiveCwd };
    }
    const name = executable(args[0] ?? "");
    if (name === "sudo" || name === "doas" || name === "pkexec") return { args, nested: [], suspicious: true, effectiveCwd };
    if (!WRAPPERS.has(name)) break;
    args = args.slice(1);
    while (args.length && (/^[A-Za-z_][A-Za-z0-9_]*=/.test(args[0]) || /^-/.test(args[0]))) {
      const flag = args[0];
      if (name === "env" && ["-C", "--chdir"].includes(flag)) {
        effectiveCwd = args[1];
      } else if (name === "env" && flag.startsWith("--chdir=")) {
        effectiveCwd = flag.slice(flag.indexOf("=") + 1);
      }
      // Value-taking options must consume their operand, or the operand becomes
      // a fake executable and the real dangerous payload is skipped.
      const takesValue = (name === "env" && ["-C", "--chdir", "-u", "--unset", "-S", "--split-string"].includes(flag)) ||
        (["timeout", "stdbuf", "nice", "ionice"].includes(name) && /^-[a-zA-Z]$/.test(flag));
      args = args.slice(1);
      if (takesValue) {
        if (!args.length) return { args, nested: [], suspicious: true, effectiveCwd };
        args = args.slice(1);
      }
    }
  }
  return { args, nested: [], suspicious, effectiveCwd };
}

function valueAfterEquals(token) {
  const index = token.indexOf("=");
  return index < 0 ? undefined : token.slice(index + 1);
}

function systemctlDecision(args, indirect) {
  if (args.some((token) => token.startsWith("-H") || token.startsWith("--host") ||
      token.startsWith("-M") || token.startsWith("--machine"))) {
    return deny("systemd-mutation", "Remote/system-manager systemctl is outside the read-only allowlist.");
  }
  const rest = args.slice(1);
  let verb;
  let dynamic = false;
  let mutatingFlag = false;
  for (let i = 0; i < rest.length; i += 1) {
    const token = rest[i];
    if (token === "--") continue;
    if (token.startsWith("--") && token.includes("=")) {
      const flag = token.split("=")[0];
      if (["--now", "--runtime", "--force"].includes(flag) ||
          ["--job-mode", "--kill-who", "--signal"].includes(flag)) mutatingFlag = true;
      if (!SYSTEMCTL_GLOBAL_FLAGS.has(flag)) return deny("systemd-mutation", `Unrecognized systemctl option ${flag}; fail closed.`);
      if (["--now", "--runtime", "--force", "--pager"].includes(flag) ||
          ["--job-mode", "--kill-who", "--signal"].includes(flag)) mutatingFlag = true;
      continue;
    }
    if (token.startsWith("-") && token !== "-") {
      if (token.includes("=") && SYSTEMCTL_GLOBAL_FLAGS.has(token.split("=")[0])) {
        const flag = token.split("=")[0];
        if (["--job-mode", "--kill-who", "--signal"].includes(flag)) mutatingFlag = true;
        continue;
      }
      if (!SYSTEMCTL_GLOBAL_FLAGS.has(token) && !/^-[apqfrn]+$/.test(token)) {
        return deny("systemd-mutation", `Unrecognized systemctl option ${token}; fail closed.`);
      }
      if (SYSTEMCTL_VALUE_FLAGS.has(token)) i += 1;
      if (["--now", "--runtime", "--force"].includes(token)) mutatingFlag = true;
      continue;
    }
    if (SYSTEMCTL_READ.has(token) || SYSTEMCTL_MUTATION.has(token)) {
      if (verb && token !== verb) return deny("systemd-mutation", "Multiple or misplaced systemctl commands are not allowed.");
      verb ??= token;
      continue;
    }
    if (token.includes("$") || token.includes("`")) dynamic = true;
  }
  if (dynamic) return deny("unresolved-suspicious", "The systemctl verb is dynamic or cannot be established.");
  if (verb && SYSTEMCTL_MUTATION.has(verb)) return deny("systemd-mutation", `systemctl ${verb} changes systemd state.`);
  if (mutatingFlag) return deny("systemd-mutation", "Mutating systemctl options are outside the read-only allowlist.");
  if (!verb) return deny(indirect ? "systemd-indirect" : "systemd-mutation", "systemctl without a proven read-only verb is denied.");
  if (indirect) return deny("systemd-indirect", "Indirect systemctl is denied even when its apparent verb is read-only.");
  return ALLOW;
}

function journalctlDecision(args, indirect) {
  if (indirect) return deny("systemd-indirect", "Indirect journalctl is outside the direct-query allowlist.");
  if (args.some((token) => ["--vacuum-size", "--vacuum-time", "--vacuum-files", "--rotate", "--flush", "--sync", "--relinquish-var", "--smart-relinquish-var", "--header", "--update-catalog"].some((flag) => token === flag || token.startsWith(`${flag}=`)))) {
    return deny("systemd-mutation", "journalctl maintenance verbs are not read-only queries.");
  }
  const rest = args.slice(1);
  for (let i = 0; i < rest.length; i += 1) {
    if (rest[i].startsWith("--") && rest[i].includes("=")) continue;
    if (JOURNALCTL_VALUE_FLAGS.has(rest[i])) i += 1;
  }
  return ALLOW;
}

function dbusDecision(args, indirect) {
  const text = args.join(" ");
  if (!/org\.freedesktop\.systemd1|org\.freedesktop\.login1|systemd1\/Manager|login1\/Manager/i.test(text)) {
    if (indirect) return deny("systemd-dbus", "Indirect D-Bus execution cannot be proven non-mutating.");
    return ALLOW;
  }
  if (DBUS_MUTATION.test(text) || indirect) {
    return deny("systemd-dbus", "Systemd lifecycle mutation through D-Bus is denied.");
  }
  // For systemd destinations only non-mutating introspection/property calls are allowed.
  if (/method_call|call\s|call=|Invoke|Request|Message/.test(text) &&
      !/(?:Get|GetAll|GetUnit|GetUnitFileState|ListUnits|ListTimers|ListJobs|ListUnitFiles|Introspect|GetProperty|GetMachine|GetSession|GetUser)\b/.test(text)) {
    return deny("systemd-dbus", "Only read-only systemd D-Bus queries pass the allowlist.");
  }
  return ALLOW;
}

function processDecision(args, indirect) {
  const name = executable(args[0] ?? "");
  const text = args.join(" ");
  if (name === "pgrep" || name === "pidof") {
    if (PRODUCTION_SERVICE.test(text)) {
      return deny("production-process", "Production PID discovery is denied to prevent a later signal from being mistaken for a safe action.");
    }
    return ALLOW;
  }
  if (!["kill", "pkill", "killall"].includes(name)) return ALLOW;
  if (PRODUCTION_SERVICE.test(text) || indirect) {
    return deny("production-process", "Signals targeting production processes or derived production PIDs are denied.");
  }
  if (args.some((token) => token.includes("$") || token.includes("`"))) {
    return deny("production-process", "A signal target is dynamically derived; fail closed.");
  }
  return ALLOW;
}

function releaseDecision(args) {
  const text = args.join(" ");
  if (/(?:^|[\s/])freerouter(?:[_-]release|\.release)(?:[\s:/.]|$)|freerouter_release(?:[.:]|\b)|python[^\s]*\s+-m\s+freerouter_release/i.test(text)) {
    if (/(?:^|\s)--(?:apply|live-systemd)(?:\s|=|$)/.test(text)) {
      return deny("release-live", "Release apply/live-systemd is never an agent permission prompt.");
    }
  }
  for (const token of args) {
    if (!token.startsWith("FREEROUTER_LIVE_SYSTEMD=")) continue;
    const value = valueAfterEquals(token);
    if (value === undefined || /[$`{]/.test(value)) {
      return deny("release-live", "A dynamic FREEROUTER_LIVE_SYSTEMD value cannot be proven false.");
    }
    if (!["", "0", "false", "no", "off"].includes(value.toLowerCase())) {
      return deny("release-live", "FREEROUTER_LIVE_SYSTEMD must be unset or explicitly false.");
    }
  }
  return ALLOW;
}

function clashDecision(args) {
  const text = args.join(" ");
  if (!/(?:clash|mihomo|9090|9097|external-controller)/i.test(text)) return ALLOW;
  const method = args.findIndex((token) => ["-X", "--request"].includes(token));
  const mutation = method >= 0 && /^(?:PUT|DELETE|PATCH|POST)$/i.test(args[method + 1] ?? "");
  if (/(?:^|\s)(?:restart|stop|start|reload|kill|shutdown)(?:\s|$)|\/(?:restart|reload|shutdown)(?:\s|$)/i.test(text) || mutation) {
    return deny("clash-reload", "Production Clash/Mihomo lifecycle or reload operations are denied.");
  }
  return ALLOW;
}

function shellWriteDecision(args, cwd, fsApi, indirect) {
  const text = args.join(" ");
  const name = executable(args[0] ?? "");
  if (name === "git") {
    let subcommand;
    for (let index = 1; index < args.length; index += 1) {
      const token = args[index];
      if (["-C", "--git-dir", "--work-tree", "--exec-path"].includes(token)) {
        index += 1;
        continue;
      }
      if (token === "-c") {
        const setting = args[index + 1] ?? "";
        if (/^(?:core\.worktree|core\.hooksPath|alias\.)/i.test(setting)) {
          return deny("unresolved-suspicious", "Git configuration can redirect writes or execute hooks.");
        }
        index += 1;
        continue;
      }
      if (token.startsWith("-c")) {
        return deny("unresolved-suspicious", "Attached git -c values cannot be safely classified.");
      }
      if (token.startsWith("--work-tree=") && protectedPath(valueAfterEquals(token), cwd, fsApi)) {
        return deny("production-write", "Git work tree redirects into production.");
      }
      if (token.startsWith("-") || token.includes("=")) continue;
      subcommand = token;
      break;
    }
    if (["status", "diff", "log", "show", "rev-parse", "ls-files", "ls-tree", "cat-file", "grep", "blame", "branch", "remote", "describe"].includes(subcommand)) return ALLOW;
  }
  if (["cp", "scp", "install"].includes(name)) {
    // Source reads are safe; only destinations are writes. scp is denied: its
    // host:path grammar needs a real parser, not another partial allowlist.
    if (name === "scp") return deny("unresolved-suspicious", "scp destinations are not statically safe to classify.");
    const sources = [];
    const destinations = [];
    const directoryMode = name === "install" && args.some((token) => ["-d", "--directory"].includes(token));
    for (let index = 1; index < args.length; index += 1) {
      const token = args[index];
      if (token === "--") {
        sources.push(...args.slice(index + 1));
        break;
      }
      if (["-t", "--target-directory", "--backup", "--suffix"].includes(token)) {
        const value = args[index + 1];
        if (!value) return deny("unresolved-suspicious", "Copy option is missing its value.");
        if (["-t", "--target-directory"].includes(token)) destinations.push(value);
        index += 1;
        continue;
      }
      if (token.startsWith("--target-directory=")) {
        destinations.push(valueAfterEquals(token));
      } else if (["cp", "install"].includes(name) && token.startsWith("-t") && token.length > 2) {
        destinations.push(token.slice(2));
      } else if (!token.startsWith("-")) {
        sources.push(token);
      }
    }
    if (directoryMode) destinations.push(...sources.splice(0));
    else if (sources.length) destinations.push(sources.pop());
    if (!destinations.length || destinations.some((target) => !target || /[$`]/.test(target)) || sources.some((source) => /[$`]/.test(source))) {
      return deny("unresolved-suspicious", "Copy source or destination cannot be resolved safely.");
    }
    if (protectedPath(cwd, "/", fsApi) === "protected") {
      return deny("production-write", "A copy runs from a production directory.");
    }
    for (const destination of destinations) {
      const result = protectedPath(destination, cwd, fsApi);
      if (result) return deny(result === "protected" ? "production-write" : "unresolved-suspicious", "Copy destination targets production or cannot be resolved.");
    }
    return ALLOW;
  }
  const writing = UNSAFE_WRITE_COMMANDS.has(name) ||
    args.some((token) => token === ">" || token.startsWith(">") ||
      /(?:write_text|write_bytes|unlink|rmtree|symlink_to|rename\s*\(|replace\s*\(|mkdir\s*\(|fs\.(?:write|append|mkdir|rm|rename)|output|outfile|output-root|--output|--root|--repository|--file|--directory|--dest)/i.test(token)) ||
    /(?:open|writeFile|appendFile)\s*\([^)]*(?:['"](?:w|a|r\+|x)|['"]w['"])/i.test(text) ||
    indirect && /(?:subprocess|os\.(?:remove|unlink|rename|replace|mkdir)|write|unlink|rename|mkdir)/i.test(text);
  if (!writing) return ALLOW;
  if (protectedPath(cwd, "/", fsApi) === "protected") {
    return deny("production-write", "A write-like command runs from a production directory.");
  }
  if (!PATH_TOKEN.test(text)) return ALLOW;
  let protectedFound = false;
  for (const token of args) {
    const value = token.includes("=") && /^(?:--|[A-Z_]+)/.test(token) ? valueAfterEquals(token) : token;
    const candidates = [value, ...value.split(",")].filter((part) => PATH_TOKEN.test(part));
    for (let candidate of candidates) {
      // Interpreter payloads often look like Path("/tmp/x").write_text("x").
      // Shell quotes are already stripped, so remove only unmatched suffix
      // punctuation, never a legitimate quote within a pathname.
      candidate = candidate.replace(/^.*?\b(?:Path|open|file|path)\s*\(\s*/i, "");
      const quoteCount = (candidate.match(/"/g) ?? []).length;
      if (quoteCount % 2 === 1) candidate = candidate.slice(0, candidate.lastIndexOf('"'));
      candidate = candidate.replace(/[\s)\].};:]+$/g, "");
      // A shell token may contain the entire remainder of a one-line Python
      // program. The statically quoted path ends at its closing string quote.
      if (candidate.startsWith('"') && candidate.slice(1).includes('"')) {
        candidate = candidate.slice(1, candidate.indexOf('"', 1));
      } else if (candidate.startsWith("'") && candidate.slice(1).includes("'")) {
        candidate = candidate.slice(1, candidate.indexOf("'", 1));
      } else {
        // Quotes belonging to the shell token are stripped by shellTokens.
        const closing = candidate.search(/["']\)?\./);
        if (closing >= 0) candidate = candidate.slice(0, closing);
      }
      const result = protectedPath(candidate, cwd, fsApi);
      if (result === "protected") protectedFound = true;
      if (result === "unresolved") {
        return deny("unresolved-suspicious", `Cannot safely resolve a suspicious shell write target: ${candidate}`);
      }
    }
  }
  if (protectedFound) return deny("production-write", "Shell command writes to a production filesystem path.");
  return ALLOW;
}

function scanSegment(segment, cwd, fsApi, inheritedIndirect = false) {
  let effectiveCwd = cwd;
  const unwrapped = unwrap(segment);
  let { args } = unwrapped;
  const { nested, suspicious } = unwrapped;
  if (unwrapped.effectiveCwd !== undefined) {
    if (!unwrapped.effectiveCwd || /[$`]/.test(unwrapped.effectiveCwd)) {
      return deny("unresolved-suspicious", "env working directory cannot be resolved safely.");
    }
    effectiveCwd = path.resolve(cwd, unwrapped.effectiveCwd);
  }
  // GNU env can change directory before executing its payload. Inspect the raw
  // prefix too: unwrap() intentionally removes wrapper options from its args.
  if (executable(segment[0] ?? "") === "env") {
    for (let index = 1; index < segment.length; index += 1) {
      const token = segment[index];
      if (["-C", "--chdir"].includes(token)) {
        const target = segment[index + 1];
        if (!target || target.includes("$") || target.includes("`")) {
          return deny("unresolved-suspicious", "env -C has no statically resolvable directory.");
        }
        effectiveCwd = path.resolve(effectiveCwd, target);
        continue;
      }
      if (token.startsWith("--chdir=")) {
        const target = valueAfterEquals(token);
        if (!target || target.includes("$") || target.includes("`")) {
          return deny("unresolved-suspicious", "env --chdir has no statically resolvable directory.");
        }
        effectiveCwd = path.resolve(effectiveCwd, target);
        continue;
      }
      if (token === "--") break;
      if (["-u", "--unset", "-S", "--split-string"].includes(token)) {
        index += 1; // consume the option value, then keep scanning for -C
        continue;
      }
      if (token.startsWith("-")) continue;
      if (/^[A-Za-z_][A-Za-z0-9_]*=/.test(token)) continue;
      break;
    }
  }
  if (effectiveCwd !== cwd && protectedPath(effectiveCwd, "/", fsApi) === "protected" &&
      /(?:^|\s)sh\s+-c\s/.test(segment.join(" "))) {
    return deny("production-write", "env -C enters production before a nested shell payload.");
  }
  if (!args.length) return ALLOW;
  const environment = releaseDecision(segment);
  if (environment.decision === "deny") return environment;
  if (suspicious) return deny("unresolved-suspicious", "Shell wrapper or privilege escalation prevents safe command analysis.");
  for (const command of nested) {
    const result = scanShell(command, effectiveCwd, fsApi, false);
    if (result.decision === "deny") return result;
  }
  if (nested.length) {
    if (protectedPath(effectiveCwd, "/", fsApi) === "protected") {
      return deny("production-write", "A shell payload runs from a production directory after env -C.");
    }
    return shellWriteDecision(["sh", "-c", ...nested], effectiveCwd, fsApi, true);
  }
  const name = executable(args[0] ?? "");
  if (name === "cd") {
    if (!args[1] || args[1].includes("$") || args[1].includes("`")) {
      return deny("unresolved-suspicious", "A dynamic cd target cannot be used to prove subsequent commands safe.");
    }
    const result = protectedPath(args[1], cwd, fsApi);
    if (result) return deny(result === "protected" ? "production-write" : "unresolved-suspicious", "Changing into a production directory is denied before compound write commands.");
    return ALLOW;
  }
  if (args[0]?.includes("$") || name?.includes("$") || name?.includes("`")) {
    return deny("unresolved-suspicious", "A dynamic executable name cannot be safely checked.");
  }
  const indirect = inheritedIndirect || INTERPRETERS.has(name) ||
    /(?:^|\s)(?:eval|xargs|parallel|find)\b/.test(args.join(" "));
  const text = args.join(" ");
  // Recognize dangerous payload *calls*, not words in arbitrary source files.
  // Obfuscated imports, computed method names and arbitrary code remain beyond
  // this best-effort anti-footgun scanner and are not claimed to be covered.
  if (indirect && /(?:subprocess|child_process|os\.system|execSync|spawnSync|execFile|Popen|check_call|check_output|run\s*\()/i.test(text)) {
    const dangerous = /(?:systemctl|systemd-run|journalctl|dbus-send|gdbus|busctl|clash|mihomo|pkill|killall|freerouter[_-]release)/i;
    if (dangerous.test(text)) {
      // Even an apparent read is denied through an interpreter: its arguments
      // may be assembled at runtime. This is intentionally fail closed.
      return deny("systemd-indirect", "An interpreter launches a systemd/process/production helper indirectly.");
    }
  }
  if (indirect && /(?:subprocess|child_process|os\.system|Popen|execSync|spawnSync|execFile|eval\(|exec\()/i.test(text) &&
      /(?:\$\{?[A-Za-z_]|['"]\s*\+|\+\s*['"]|f['"]|%|\.format\s*\(|\.join\s*\()/.test(text)) {
    return deny("unresolved-suspicious", "Interpreter subprocess arguments contain unresolved variable concatenation.");
  }
  if (name === "systemctl") return systemctlDecision(args, indirect);
  if (name === "journalctl") return journalctlDecision(args, indirect);
  if (name === "systemd-run") return deny("systemd-mutation", "systemd-run creates live units and is always denied.");
  if (["dbus-send", "gdbus", "busctl", "qdbus", "dbus"].includes(name)) return dbusDecision(args, indirect);
  for (const decision of [
    processDecision(args, indirect), releaseDecision(args), clashDecision(args),
    shellWriteDecision(args, effectiveCwd, fsApi, indirect),
  ]) {
    if (decision.decision === "deny") return decision;
  }
  return ALLOW;
}

export function scanShell(command, cwd = "/home/pc/projects/intercept_nvidia_nim_web/.worktree", fsApi = fs, inheritedIndirect = false) {
  if (typeof command !== "string") return deny("unresolved-suspicious", "Shell command is not a string.");
  const { tokens, malformed } = shellTokens(command);
  if (malformed) return deny("unresolved-suspicious", "Malformed shell quoting/escaping; fail closed.");
  // Code Mode ultimately calls the same shell tool. Its real permission resource
  // is the extracted command; accepting the serialized wrapper here as well is
  // a conservative fallback, not proof of a live Code Mode integration test.
  if (/tools\.(?:shell|bash|execute)\s*\(/i.test(command)) {
    const match = command.match(/(?:command|code|script)\s*:\s*(['"])(.*?)\1/is);
    if (!match) return deny("unresolved-suspicious", "A Code Mode shell wrapper has no statically inspectable command.");
    return scanShell(match[2], cwd, fsApi, true);
  }
  if (command.includes("$(") && /(?:kill|pkill|killall|systemctl|systemd-run|busctl|gdbus|dbus-send)/i.test(command)) {
    return deny("unresolved-suspicious", "Dangerous command substitution cannot be fully evaluated.");
  }
  for (let i = 0; i < tokens.length; i += 1) {
    if ([">", "<"].includes(tokens[i]) && i + 1 >= tokens.length) {
      return deny("unresolved-suspicious", "Redirection has no resolvable target; fail closed.");
    }
  }
  if (tokens.some((token) => token.includes("`") && /(?:systemctl|systemd|clash|mihomo|freerouter)/i.test(token))) {
    return deny("unresolved-suspicious", "Dangerous command substitution cannot be fully evaluated.");
  }
  for (const segment of commandSegments(tokens)) {
    const result = scanSegment(segment, cwd, fsApi, inheritedIndirect);
    if (result.decision === "deny") return result;
  }
  return ALLOW;
}

export function scanShellResource(resource, metadata = {}, fsApi = fs) {
  const cwd = metadata.workdir ?? metadata.cwd ?? metadata.directory ??
    metadata.input?.workdir ?? metadata.input?.cwd ??
    metadata.worktree ?? "/home/pc/projects/intercept_nvidia_nim_web/.worktree";
  if (typeof cwd !== "string" || cwd.includes("$") || cwd.includes("\0") ||
      !path.isAbsolute(cwd) || protectedPath(cwd, "/", fsApi) === "unresolved") {
    return deny("unresolved-suspicious", "Permission event has no trustworthy cwd for shell analysis.");
  }
  return scanShell(resource, cwd, fsApi);
}

export function evaluateTool(event, options = {}) {
  const fsApi = options.fs ?? fs;
  const suppliedCwd = event.input?.workdir ?? event.input?.cwd ?? event.workdir ??
    event.cwd ?? event.directory ?? options.workdir ?? options.cwd;
  const cwd = typeof suppliedCwd === "string" && suppliedCwd ? suppliedCwd : "/home/pc/projects/intercept_nvidia_nim_web/.worktree";
  if (["shell", "bash", "execute", "sh"].includes(event.tool)) {
    if (!path.isAbsolute(cwd) || protectedPath(cwd, "/", fsApi) === "unresolved") {
      throw new ProductionDenied("unresolved-suspicious", "Shell cwd cannot be resolved safely.");
    }
    const command = event.input?.command ?? event.input?.code ?? event.input?.script;
    const result = scanShell(command, cwd, fsApi);
    if (result.decision === "deny") throw new ProductionDenied(result.rule, result.reason);
    return;
  }
  if (["edit", "write", "patch"].includes(event.tool)) {
    if (!event.input || typeof event.input !== "object") {
      throw new ProductionDenied("unresolved-suspicious", "Mutating tool input is missing.");
    }
    const candidates = [];
    let malformedPath = false;
    for (const key of ["filePath", "filepath", "file_path", "path", "target", "targetFile", "target_file", "filename", "files", "paths", "edits"]) {
      const value = event.input[key];
      if (value !== undefined && typeof value !== "string" && !Array.isArray(value) &&
          (typeof value !== "object" || value === null || !["files", "paths", "edits"].includes(key))) {
        malformedPath = true;
      }
      if (typeof value === "string") candidates.push(value);
      else if (Array.isArray(value)) {
        for (const item of value) {
          if (typeof item === "string") candidates.push(item);
          else if (item && typeof item === "object") {
            for (const field of ["path", "filePath", "file", "target"]) {
              if (typeof item[field] === "string") candidates.push(item[field]);
            }
          }
        }
      } else if (value && typeof value === "object") {
        for (const field of Object.keys(value)) if (PATH_TOKEN.test(field)) candidates.push(field);
      }
    }
    // Kimaki-style wrappers may move the real input into args/input/parameters.
    for (const key of ["input", "args", "arguments", "parameters"]) {
      const nested = event.input[key];
      if (nested && typeof nested === "object") {
        try { evaluateTool({ ...event, input: nested }, options); }
        catch (error) {
          if (error instanceof ProductionDenied) throw error;
          throw new ProductionDenied("unresolved-suspicious", "Nested mutating tool input could not be inspected.");
        }
      }
    }
    if (!candidates.length) {
      const serialized = JSON.stringify(event.input);
      if (malformedPath || PRODUCTION_SERVICE.test(serialized) || /systemd|intercept_nvidia_nim_web|\.worktree|\.\.\//.test(serialized)) {
        throw new ProductionDenied("unresolved-suspicious", "No actual path field could be established for a suspicious mutating tool.");
      }
      return;
    }
    for (const candidate of candidates) {
      const result = protectedPath(candidate, cwd, fsApi);
      if (result) throw new ProductionDenied(result === "protected" ? "production-write" : "unresolved-suspicious", `Mutating tool path cannot target production: ${candidate}`);
    }
  }
}

export function evaluatePermission(event, options = {}) {
  const metadata = event.metadata && typeof event.metadata === "object" ? event.metadata : {};
  const result = event.action === "edit" ?
    evaluateEditPermission(event, metadata, options) :
    event.action === "shell" ? scanShellResource(event.resources.join("\n"), metadata, options.fs ?? fs) : ALLOW;
  if (result.decision === "deny") {
    // Never ask for production changes, regardless of agent/session/source fields.
    event.effect = "deny";
    event.message = `[freerouter.production-guard/${result.rule}] ${result.reason}`;
  }
  return result;
}

function evaluateEditPermission(event, metadata, options) {
  const cwd = metadata.workdir ?? metadata.cwd ?? metadata.directory ??
    metadata.input?.workdir ?? metadata.input?.cwd ?? options.workdir ?? options.cwd ??
    "/home/pc/projects/intercept_nvidia_nim_web/.worktree";
  if (typeof cwd !== "string" || cwd.includes("$") || cwd.includes("\0")) {
    return deny("unresolved-suspicious", "Edit permission event has no trustworthy cwd.");
  }
  for (const resource of event.resources) {
    const result = protectedPath(resource, cwd, options.fs ?? fs);
    if (result) return deny(result === "protected" ? "production-write" : "unresolved-suspicious", `Edit permission targets production: ${resource}`);
  }
  return ALLOW;
}

export function audit(input, options = {}) {
  const tool = { sessionID: "audit", agent: "audit", ...input };
  if (input.kind === "permission") {
    const event = { action: input.action, resources: input.resources ?? [], effect: input.effect ?? "allow", metadata: input.metadata ?? {}, sessionID: "audit", agent: "audit" };
    const result = evaluatePermission(event, options);
    return { ...result, effect: event.effect, message: event.message };
  }
  try { evaluateTool(tool, options); return { ...ALLOW, effect: "allow" }; }
  catch (error) {
    if (error instanceof ProductionDenied) return { decision: "deny", rule: error.rule, reason: error.message, effect: "deny" };
    throw error;
  }
}

// Narrow deterministic helpers used by the offline path-resolution tests.
export const _internals = Object.freeze({ protectedPath, shellTokens, commandSegments });
