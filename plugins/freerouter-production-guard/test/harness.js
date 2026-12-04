import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import { audit, ProductionDenied, RULES } from "../guard.js";

// Intercept only the SDK identity wrapper. No package installation, network,
// OpenCode process or node_modules is needed. @opencode/plugin@2.2.1's actual
// Plugin.define implementation is `return plugin`, checked against its source.
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "@opencode/plugin") {
      return {
        url: "data:text/javascript,export const Plugin={define:value=>value}",
        shortCircuit: true,
      };
    }
    return nextResolve(specifier, context);
  },
});

async function loadPlugin() {
  return import("../index.js");
}

export async function loadGuard() {
  const module = await loadPlugin();
  const hooks = new Map();
  const logs = [];
  const ctx = {
    location: { directory: process.cwd() },
    tool: { hook: async (name, callback) => {
      hooks.set(`tool.${name}`, callback);
      return { dispose: async () => hooks.delete(`tool.${name}`) };
    } },
    permission: { hook: async (name, callback) => {
      hooks.set(`permission.${name}`, callback);
      return { dispose: async () => hooks.delete(`permission.${name}`) };
    } },
  };
  const oldLog = console.log;
  console.log = (line) => logs.push(line);
  let cleanup;
  try { cleanup = await module.setup(ctx); }
  finally { console.log = oldLog; }
  assert.equal(module.default.id, "freerouter.production-guard");
  assert.equal(module.status.state, "ready");
  assert.deepEqual(module.status.hooks, { "tool.execute.before": true, "permission.evaluate": true });
  assert.ok(logs.some((line) => line.includes('"state":"ready"')));
  assert.equal(RULES.length, module.status.ruleCount);
  return { module, hooks, cleanup };
}

export async function toolDecision(hooks, tool, input, fields = {}) {
  try {
    await hooks.get("tool.execute.before")({
      tool, input, sessionID: "main-or-child", agent: "main-or-subagent", ...fields,
    });
    return "allow";
  } catch (error) {
    assert.ok(error instanceof ProductionDenied, String(error));
    assert.match(error.message, /freerouter\.production-guard/);
    return "deny";
  }
}

export function permissionDecision(hooks, action, resources, fields = {}) {
  const event = {
    action, resources: Array.isArray(resources) ? resources : [resources],
    effect: fields.effect ?? "ask", sessionID: fields.sessionID ?? "child", agent: fields.agent ?? "subagent",
    metadata: fields.metadata ?? {},
  };
  hooks.get("permission.evaluate")(event);
  return event.effect;
}

export function offlineDecision(input) {
  return audit(input).decision;
}
