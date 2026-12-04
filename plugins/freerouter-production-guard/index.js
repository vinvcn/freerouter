import { Plugin } from "@opencode/plugin";
import { audit, evaluatePermission, evaluateTool, ProductionDenied, RULES } from "./guard.js";

export { audit, evaluatePermission, evaluateTool, ProductionDenied, RULES };

export const status = {
  id: "freerouter.production-guard",
  api: "promise",
  state: "defined",
  hooks: { "tool.execute.before": false, "permission.evaluate": false },
  registrations: [],
  ruleCount: RULES.length,
  error: null,
};

const stateSnapshot = () => JSON.stringify({
  id: status.id,
  state: status.state,
  api: status.api,
  hooks: status.hooks,
  ruleCount: status.ruleCount,
  opencode: "2.2.5",
  pluginSDK: "2.2.1",
  boundary: "anti-footgun scanner; same-UID D-Bus/OS/interpreter paths can bypass it",
  integration: "not tested with a live OpenCode instance",
});

async function register(domain, name, callback, statusKey) {
  if (typeof domain?.hook !== "function") {
    throw new TypeError(`OpenCode 2.2.1 Promise API is missing ${statusKey}.hook()`);
  }
  const registration = await domain.hook(name, callback);
  if (!registration || typeof registration.dispose !== "function") {
    throw new TypeError(`${statusKey}.hook() did not return a disposable registration`);
  }
  status.hooks[statusKey] = true;
  status.registrations.push(registration);
}

/** Promise API (not the old V1 hooks object, nor the Effect API). */
export async function setup(ctx) {
  status.state = "loading";
  status.error = null;
  try {
    await register(ctx.tool, "execute.before", (event) => {
      // Throw synchronously before tool execution. A permission prompt is not
      // authorization for production. sessionID/agent are deliberately ignored.
      evaluateTool(event, { cwd: ctx.location?.directory });
    }, "tool.execute.before");
    await register(ctx.permission, "evaluate", (event) => {
      // This receives scanner-produced command resources, including nested Code
      // Mode tool calls that use the same shell tool/permission path.
      evaluatePermission(event, {
        cwd: ctx.location?.directory,
      });
    }, "permission.evaluate");
    if (Object.values(status.hooks).some((loaded) => !loaded)) {
      throw new Error("A production-guard hook was not registered");
    }
    status.state = "ready";
    console.log(`[freerouter.production-guard] ${stateSnapshot()}`);
  } catch (error) {
    status.state = "failed";
    status.error = String(error);
    await Promise.allSettled(status.registrations.map((item) => item.dispose()));
    status.hooks["tool.execute.before"] = false;
    status.hooks["permission.evaluate"] = false;
    status.registrations = [];
    console.error(`[freerouter.production-guard] load failed closed: ${status.error}`);
    throw error;
  }
  return async () => {
    await Promise.allSettled(status.registrations.map((item) => item.dispose()));
    status.registrations = [];
    status.hooks["tool.execute.before"] = false;
    status.hooks["permission.evaluate"] = false;
    status.state = "disposed";
    console.log(`[freerouter.production-guard] ${stateSnapshot()}`);
  };
}

const definition = Plugin.define({ id: "freerouter.production-guard", setup });
export default definition;
