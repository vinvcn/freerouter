import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { audit, evaluatePermission, ProductionDenied, scanShell, _internals } from "../guard.js";
import { loadGuard, permissionDecision, toolDecision } from "./harness.js";

const { module: plugin, hooks, cleanup } = await loadGuard();
// OpenCode's real Shell tool calls the working-directory field `workdir`.
const shell = (command, workdir) => toolDecision(hooks, "shell", { command, ...(workdir ? { workdir } : {}) });
const write = (target, tool = "write", cwd) => toolDecision(hooks, tool, { path: target, ...(cwd ? { cwd } : {}) });

// Only in-memory checks below. No command string in this suite is executed.
test("plugin loads Promise hooks and logs a queryable ready state", async () => {
  assert.equal(plugin.status.state, "ready");
  assert.equal(typeof plugin.default.setup, "function");
  assert.equal(typeof cleanup, "function");
  assert.equal(plugin.status.hooks["tool.execute.before"], true);
  assert.equal(plugin.status.hooks["permission.evaluate"], true);
});

const readSystemctl = [
  "systemctl --user show freerouter",
  "/usr/bin/systemctl --user status freerouter --no-pager",
  "/bin/systemctl list-units --type=service --all",
  "systemctl list-timers --user",
  "systemctl is-active freerouter",
  "systemctl is-enabled freerouter",
  "systemctl list-unit-files --user",
  "systemctl show --property ActiveState freerouter",
  "systemctl show freerouter -p ActiveState -p SubState",
];
test("direct read-only systemctl allowlist (including absolute executable paths)", async (t) => {
  for (const command of readSystemctl) {
    await t.test(command, async () => assert.equal(await shell(command), "allow"));
  }
});

const deniedSystemctl = [
  "systemctl --user restart freerouter",
  "/usr/bin/systemctl stop nim-images",
  "env FOO=1 /bin/systemctl --user start freerouter",
  "systemctl daemon-reload --user",
  "systemctl enable freerouter",
  "systemctl disable freerouter",
  "systemctl reload nim-openai",
  "systemctl mask --user freerouter",
  "systemctl set-property freerouter MemoryMax=1G",
  "systemctl edit freerouter",
  "systemctl show --now freerouter",
  "systemctl $VERB freerouter",
  "systemctl --mystery show freerouter",
  "systemctl",
  "systemd-run --user --unit test true",
  "/usr/bin/systemd-run --scope true",
];
test("systemctl defaults to deny, not a small mutation blacklist", async (t) => {
  for (const command of deniedSystemctl) {
    await t.test(command, async () => assert.equal(await shell(command), "deny"));
  }
});

test("journal queries pass, but vacuum/rotate and indirect invocation do not", async () => {
  assert.equal(await shell("journalctl --user-unit freerouter -n 50 --no-pager"), "allow");
  assert.equal(await shell("journalctl -u nim-images --since '1 hour ago'"), "allow");
  assert.equal(await shell("journalctl --rotate"), "deny");
  assert.equal(await shell("python3 -c 'import subprocess; subprocess.run([\"journalctl\", \"-u\", \"freerouter\"])'"), "deny");
});

const indirection = [
  "python3 -c 'import subprocess; subprocess.run([\"systemctl\", \"--user\", \"restart\", \"freerouter\"])'",
  "python3 -c 'import subprocess; subprocess.check_call([\"/usr/bin/systemctl\", \"show\", \"freerouter\"])'",
  "node -e 'require(\"child_process\").execSync(\"systemctl restart freerouter\")'",
  "bash -c 'systemctl --user restart freerouter'",
  "sh -c 'echo harmless; systemctl stop nim-images'",
  "env PYTHONPATH=/tmp python3 -c 'import os; os.system(\"systemctl daemon-reload\")'",
];
test("interpreter and nested-shell indirection fails closed", async (t) => {
  for (const command of indirection) {
    await t.test(command, async () => assert.equal(await shell(command), "deny"));
  }
});

test("compound/multiline/env prefixes are scanned in every segment", async () => {
  assert.equal(await shell("git status && ruff check .; systemctl --user restart freerouter"), "deny");
  assert.equal(await shell("echo before\nFREEROUTER_LIVE_SYSTEMD=0 python3 -m pytest\nsystemctl stop nim-images"), "deny");
  assert.equal(await shell("printf '%s' safe | grep safe && git diff --check"), "allow");
  assert.equal(await shell("echo systemctl restart freerouter"), "allow", "plain documentation/echo text is not executed");
  assert.equal(await shell("cd /home/pc/services/freerouter && custom-writer output"), "deny");
  assert.equal(await shell("systemctl --does-not-exist show freerouter"), "deny");
});

test("D-Bus systemd mutation is denied, including RestartUnit", async () => {
  assert.equal(await shell("dbus-send --session --dest=org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager.RestartUnit string:freerouter.service string:replace"), "deny");
  assert.equal(await shell("gdbus call --session --dest org.freedesktop.systemd1 --object-path /org/freedesktop/systemd1 --method org.freedesktop.systemd1.Manager.StopUnit freerouter.service replace"), "deny");
  assert.equal(await shell("busctl --user call org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager StartUnit ss freerouter.service replace"), "deny");
  assert.equal(await shell("busctl --user get-property org.freedesktop.systemd1 /org/freedesktop/systemd1 org.freedesktop.systemd1.Manager Version"), "allow");
});

test("signals and PID discovery of production processes are denied without banning all kill/pkill", async () => {
  assert.equal(await shell("pkill -f freerouter"), "deny");
  assert.equal(await shell("kill $(pgrep -f nim-images)"), "deny");
  assert.equal(await shell("kill -TERM 32145"), "allow");
  assert.equal(await shell("pkill -f my-sandbox-server"), "allow");
  assert.equal(await shell("pgrep -af freerouter"), "deny");
});

test("release CLI apply/live flags and dangerous env values always deny", async () => {
  for (const command of [
    "freerouter-release deploy 20261204 --components text --apply",
    "python3 -m freerouter_release.cli rollback --to old --components text --live-systemd --apply",
    "FREEROUTER_LIVE_SYSTEMD=1 freerouter-release deploy latest --components text",
    "env FREEROUTER_LIVE_SYSTEMD=yes freerouter-release status",
    "FREEROUTER_LIVE_SYSTEMD=$VALUE freerouter-release status",
  ]) assert.equal(await shell(command), "deny", command);
  for (const command of [
    "freerouter-release deploy 20261204 --components text --dry-run",
    "freerouter-release status",
    "FREEROUTER_LIVE_SYSTEMD=false freerouter-release status",
    "FREEROUTER_LIVE_SYSTEMD=0 python3 -m freerouter_release.cli verify release-id",
  ]) assert.equal(await shell(command), "allow", command);
});

test("Clash/Mihomo reload and lifecycle endpoints are denied", async () => {
  assert.equal(await shell("curl -X PUT http://127.0.0.1:9090/configs -d @/tmp/sandbox/config.json"), "deny");
  assert.equal(await shell("curl http://127.0.0.1:9090/configs"), "allow");
  assert.equal(await shell("mihomo -d /tmp/sandbox"), "allow");
  assert.equal(await shell("curl -X POST http://127.0.0.1:9097/restart"), "deny");
});

const roots = [
  "/home/pc/services/freerouter/config/deployment.json",
  "/home/pc/services/nim-images/runtime/config.json",
  "/home/pc/.config/systemd/user/freerouter.service",
  "/home/pc/projects/intercept_nvidia_nim_web/freerouter_release/cli.py",
];
test("write/edit/patch actual path fields deny all production roots", async (t) => {
  for (const target of roots) {
    for (const tool of ["edit", "write", "patch"]) {
      await t.test(`${tool} ${target}`, async () => assert.equal(await write(target, tool), "deny"));
    }
  }
});

test("relative paths, .., file URLs, nested tool paths and cwd are handled", async () => {
  assert.equal(await write("../../services/freerouter/file", "edit", "/home/pc/projects/x"), "deny");
  assert.equal(await write("freerouter_release/cli.py", "write", "/home/pc/projects/intercept_nvidia_nim_web"), "deny");
  assert.equal(await write("file:///home/pc/services/nim-images/runtime/x", "patch"), "deny");
  assert.equal(await write(".worktree/unified-release/new-file", "edit", "/home/pc/projects/intercept_nvidia_nim_web"), "allow");
  assert.equal(await toolDecision(hooks, "edit", { args: { filePath: "/home/pc/services/freerouter/x" } }), "deny");
});

test("existing symlinks into production are denied; sandbox e2e paths pass", async (t) => {
  const sandbox = fs.mkdtempSync(path.join(os.tmpdir(), "guard-policy-"));
  t.after(() => fs.rmSync(sandbox, { recursive: true, force: true }));
  const alias = path.join(sandbox, "production-alias");
  fs.symlinkSync("/home/pc/services/freerouter", alias);
  assert.equal(_internals.protectedPath(path.join(alias, "new-file"), "/", fs), "protected");
  assert.equal(await write(path.join(alias, "new-file")), "deny");
  assert.equal(await shell(`python3 -c 'from pathlib import Path; Path("${alias}/x").write_text("x")'`), "deny");
  const e2e = path.join(sandbox, "e2e", "deployment.json");
  assert.equal(await write(e2e), "allow");
  assert.equal(await toolDecision(hooks, "shell", { command: "python3 -m freerouter_release.cli deploy candidate --components text --apply --root .tmp/e2e/services/freerouter", cwd: sandbox }), "deny", "--apply is denied even for a sandbox release CLI");
  assert.equal(await toolDecision(hooks, "shell", { command: "python3 -m freerouter_release.cli deploy candidate --components text --dry-run --root .tmp/e2e/services/freerouter", cwd: sandbox }), "allow");
  assert.equal(await toolDecision(hooks, "shell", { command: "mkdir -p .tmp/e2e && printf ok > .tmp/e2e/result.txt", cwd: sandbox }), "allow");
});

test("real Shell workdir field resolves production writes and stays compatible with cwd", async () => {
  const production = "/home/pc/services/freerouter";
  assert.equal(await toolDecision(hooks, "shell", {
    command: "printf changed > current/text", workdir: production,
  }), "deny");
  assert.equal(await toolDecision(hooks, "shell", {
    command: "printf changed > relative-output", workdir: production,
  }), "deny");
  assert.equal(await toolDecision(hooks, "shell", {
    command: "printf ok > relative-output", cwd: "/tmp/opencode/sandbox",
  }), "allow");
  assert.equal(evaluatePermission({
    action: "shell", resources: ["printf changed > current/text"],
    effect: "allow", metadata: { workdir: production },
  }).decision, "deny");
});

test("env -C and git -C use command semantics without blocking source reads", async () => {
  const production = "/home/pc/services/freerouter";
  assert.equal(await shell(`env -C ${production} sh -c 'printf changed > current/text'`), "deny");
  assert.equal(await shell(`env --chdir=${production} printf changed > relative-output`), "deny");
  assert.equal(await shell(`env env -C ${production} touch relative-output`), "deny");
  assert.equal(await shell(`env -u UNUSED env -C ${production} cp /tmp/opencode/source relative-output`), "deny");
  assert.equal(await shell(`install -t${production}/config /tmp/opencode/source`), "deny");
  assert.equal(await shell(`env -u UNUSED -C ${production} touch relative-output`), "deny");
  assert.equal(await shell(`env -u UNUSED -C ${production} sh -c 'printf changed > current/text'`), "deny");
  assert.equal(await shell(`cp -t${production}/config /tmp/opencode/inspection.json`), "deny");
  assert.equal(await shell(`install --directory ${production}/one /tmp/opencode/two`), "deny");
  assert.equal(await shell(`env -C /tmp/opencode systemctl --user restart freerouter`), "deny");
  assert.equal(await shell(`env -C ${production} systemctl --user restart freerouter`), "deny");
  assert.equal(await shell(`env -C ${production} touch relative-output`), "deny");
  assert.equal(await shell(`cp -t ${production}/config /tmp/opencode/inspection.json`), "deny");
  assert.equal(await shell(`cp --target-directory=${production}/config /tmp/opencode/inspection.json`), "deny");
  assert.equal(await shell(`install -d ${production}/one /tmp/opencode/two`), "deny");
  assert.equal(await shell(`scp /tmp/opencode/source localhost:${production}/config/deployment.json`), "deny");
  assert.equal(await shell(`git -c core.worktree=${production} checkout -- README.md`), "deny");
  assert.equal(await shell(`git -C ${production} status --short`), "allow");
  assert.equal(await shell(`git --git-dir ${production}/.git show HEAD:README.md`), "allow");
  assert.equal(await shell(`cp ${production}/config/deployment.json /tmp/opencode/inspection.json`), "allow");
  assert.equal(await shell(`cp /tmp/opencode/inspection.json ${production}/config/deployment.json`), "deny");
});

test("shell writes through production paths and production cwd deny", async () => {
  assert.equal(await shell("cp /tmp/sandbox/file /home/pc/services/freerouter/file"), "deny");
  assert.equal(await shell("tee /home/pc/.config/systemd/user/freerouter.service"), "deny");
  assert.equal(await shell("python3 -c 'from pathlib import Path; Path(\"/home/pc/services/nim-images/x\").write_text(\"x\")'"), "deny");
  assert.equal(await shell("touch output.txt", "/home/pc/projects/intercept_nvidia_nim_web"), "deny");
  assert.equal(await shell("git status --short", "/home/pc/projects/intercept_nvidia_nim_web"), "allow");
  assert.equal(await shell("git diff -- freerouter_release/cli.py", "/home/pc/projects/intercept_nvidia_nim_web"), "allow");
});

test("Kimaki-style prefixed command cannot hide the real shell invocation", async () => {
  // Contract coverage for a front-end that prepends `command` / `env` / `bash
  // -c` text. This is NOT a live Kimaki installation or integration test.
  assert.equal(await shell("command systemctl restart freerouter"), "deny");
  assert.equal(await shell("env FOO=1 command /usr/bin/systemctl --user restart freerouter"), "deny");
  assert.equal(await shell("command bash -c 'systemctl stop nim-images'"), "deny");
  assert.equal(await toolDecision(hooks, "shell", { command: "systemctl restart freerouter", args: { command: "true" } }), "deny");
  assert.equal(await shell("command systemctl show freerouter"), "allow");
});

test("unresolved suspicious paths and dangerous dynamic shell syntax fail closed", async () => {
  assert.equal(await write("$HOME/.config/systemd/user/freerouter.service"), "deny");
  assert.equal(await write("/home/pc/services/*/config"), "deny");
  assert.equal(await toolDecision(hooks, "patch", { filePath: { malformed: true } }), "deny");
  assert.equal(await shell("systemctl restart freerouter && '"), "deny");
  assert.equal(await shell("$SYSTEMCTL show freerouter"), "deny");
  assert.equal(await shell("sudo systemctl show freerouter"), "deny");
  assert.equal(await shell("echo hi >"), "deny");
  assert.equal(await shell("cp $HOME/services/freerouter/file /tmp/sandbox/file"), "deny");
  assert.equal(await shell("systemctl show freerouter", "relative-untrusted-cwd"), "deny");
  assert.equal(await toolDecision(hooks, "shell", { command: "systemctl show freerouter", cwd: "/home/pc/services/freerouter" }), "allow", "read-only systemctl does not become a filesystem write");
});

test("ordinary development commands and read tools are not broadly blocked", async () => {
  for (const command of [
    "git status --short", "git diff --stat", "ruff check .", "pytest -q",
    "node --test", "python3 -c 'print(2 + 2)'", "grep systemctl test.js",
    "cat /home/pc/services/freerouter/config/deployment.json",
    "find . -name '*.py'", "echo --apply --live-systemd systemctl restart",
  ]) assert.equal(await shell(command), "allow", command);
  assert.equal(await toolDecision(hooks, "read", { path: roots[0] }), "allow");
  assert.equal(await toolDecision(hooks, "webfetch", { url: "https://example.com/systemctl/restart" }), "allow");
});

test("permission evaluation turns allow AND ask into deny for shell/edit", () => {
  for (const effect of ["allow", "ask"]) {
    assert.equal(permissionDecision(hooks, "shell", "systemctl --user restart freerouter", { effect }), "deny");
    assert.equal(permissionDecision(hooks, "edit", roots[0], { effect }), "deny");
  }
  assert.equal(permissionDecision(hooks, "shell", "systemctl show freerouter", { effect: "ask" }), "ask");
  assert.equal(permissionDecision(hooks, "shell", "git status --short", { effect: "allow" }), "allow");
  assert.equal(permissionDecision(hooks, "read", roots[0], { effect: "allow" }), "allow");
});

test("permission shell resources use metadata cwd and never trust session/agent", () => {
  for (const sessionID of ["main", "child"]) {
    for (const agent of ["build", "general", "untrusted-subagent"]) {
      assert.equal(permissionDecision(hooks, "shell", "systemctl restart freerouter", { sessionID, agent }), "deny");
    }
  }
  assert.equal(permissionDecision(hooks, "edit", "freerouter_release/cli.py", {
    metadata: { cwd: "/home/pc/projects/intercept_nvidia_nim_web" }, effect: "allow",
  }), "deny");
  assert.equal(permissionDecision(hooks, "shell", "systemctl show freerouter", {
    metadata: { cwd: "$UNRESOLVED" }, effect: "allow",
  }), "deny");
});

test("Code Mode nested shell follows the same permission path", () => {
  // This is a callback-level contract test, NOT a real Code Mode/OpenCode run.
  const resource = "tools.shell({command: 'systemctl restart freerouter'})";
  assert.equal(permissionDecision(hooks, "shell", resource), "deny");
  assert.equal(permissionDecision(hooks, "shell", "systemctl show freerouter", { effect: "ask" }), "ask");
});

test("pure audit API exposes allow/deny without running checked commands", () => {
  assert.equal(audit({ tool: "shell", input: { command: "systemctl show freerouter" } }).decision, "allow");
  assert.equal(audit({ tool: "shell", input: { command: "systemctl stop freerouter" } }).decision, "deny");
  const event = audit({ kind: "permission", action: "shell", resources: ["systemctl stop freerouter"], effect: "allow" });
  assert.equal(event.effect, "deny");
});

test("load failure disposes partial registration and is never silent", async () => {
  const disposed = [];
  const original = console.error;
  console.error = () => {};
  try {
    await assert.rejects(plugin.setup({
      location: { directory: process.cwd() },
      tool: { hook: async () => ({ dispose: async () => disposed.push(true) }) },
      permission: {},
    }), /permission\.evaluate\.hook/);
  } finally { console.error = original; }
  assert.deepEqual(disposed, [true]);
  assert.equal(plugin.status.state, "failed");
  // Reinstall the shared suite hooks after the intentional failed setup.
  const again = await loadGuard();
  hooks.set("tool.execute.before", again.hooks.get("tool.execute.before"));
  hooks.set("permission.evaluate", again.hooks.get("permission.evaluate"));
});
