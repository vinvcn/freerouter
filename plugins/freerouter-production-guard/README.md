# FreeRouter production guard

OpenCode **2.2.5** server plugin using the **Promise** API from
`@opencode/plugin` **2.2.1** (exact dependency). It is an anti-footgun layer,
not a sandbox or authorization boundary.

## Behavior

- `ctx.tool.hook("execute.before", ...)` is the primary defense and throws
  `ProductionDenied` synchronously. It reads the actual `tool` and `input`,
  including `command` and `cwd`, not session/agent identity.
- `ctx.permission.hook("evaluate", ...)` applies the same shell and edit path
  policy to scanner-produced resources. Both a configured `allow` and an `ask`
  become `deny` for protected actions. There is no production-deploy prompt.
- Systemd has a **narrow read allowlist** for direct `systemctl show`, `status`,
  `list-units`, `list-timers`, `is-active`, `is-enabled` and a small number of
  related listing commands. All other `systemctl` forms fail closed; indirect
  interpreter/wrapper calls are denied even if their apparent verb is read-only.
  Ordinary `journalctl` queries pass, while maintenance options do not.
- Production filesystem writes, lifecycle D-Bus methods, production process
  signals, Clash/Mihomo reload, `freerouter-release --apply/--live-systemd` and
  non-false `FREEROUTER_LIVE_SYSTEMD` are denied. Release dry-runs are allowed.
- Main checkout writes are denied, but paths canonically under its `.worktree`
  directory are allowed. Relative paths, `..`, file URLs and existing/dangling
  symlinks are handled without reading file contents.
- Ordinary reads, `git status/diff`, lint, tests and non-production temporary
  directory writes are not subject to a blanket command ban.

**Limit:** Shell/source scanning is inherently incomplete. Dynamic code,
obfuscation, another executable, same-UID D-Bus clients, language bindings and
OS APIs can bypass it. No 100% prevention is claimed. Keep OS permissions and
the release manager's own interlocks as independent controls. Treat Code Mode
as the same nested shell permission path; its wrapper fallback is conservative.

## Load self-check

Successful setup logs a single JSON status with `state: "ready"`, both hook
names, SDK/API versions and `ruleCount`. A missing or malformed hook registration
throws, disposes partial registrations and logs `state: "failed"`; it never
continues silently. The exported `status` is intended for diagnostics, not as a
remote API or a claim that a real installation was tested.

For later human-controlled installation acceptance, from this directory only:

```sh
node cli.js --list-rules
node cli.js --self-check
```

These commands only print metadata or evaluate in-memory strings. They do not
install the plugin, edit `~/.config/opencode`, restart OpenCode, execute the
checked commands, invoke systemctl or write production resources. No installation
instructions are included here intentionally; perform that separately after review.

## Offline verification

No `npm install` or real OpenCode process is needed:

```sh
node --test test/*.test.js
node --check guard.js
node --check index.js
```

From the repository root, `pytest -q tests/test_opencode_production_guard.py`
replays the same Node matrix when Node is installed. The test loader intercepts
only `@opencode/plugin` and supplies its identity `Plugin.define` function from
the published 2.2.1 source; the real `index.js` and all guard rules execute.
Mocks capture the two Promise callbacks and verify decisions, including
allow-to-deny and ask-to-deny, main/child session and agent variations.

Not covered: real OpenCode 2.2.5 package loading, live hook composition/order,
real Kimaki installation, live Code Mode, real systemctl/D-Bus calls or
production integration. The Kimaki-style prepended-command case is a mocked
input contract test only. No test claims otherwise.
