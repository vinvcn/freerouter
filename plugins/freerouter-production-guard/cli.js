#!/usr/bin/env node
/** Offline metadata/self-check CLI; no OpenCode SDK, config or live commands. */
import { audit, PRODUCTION_ROOTS, RULES } from "./guard.js";

const args = process.argv.slice(2);
const metadata = {
  id: "freerouter.production-guard",
  api: "promise",
  opencode: "2.2.5",
  pluginSDK: "2.2.1",
  productionRoots: PRODUCTION_ROOTS,
  ruleCount: RULES.length,
  boundary: "anti-footgun scanner; same-UID D-Bus/OS/interpreter paths can bypass it",
  integration: "not tested with a live OpenCode instance",
};

if (args.includes("--list-rules")) {
  console.log(JSON.stringify({ ...metadata, rules: RULES }, null, 2));
} else if (args.includes("--self-check")) {
  const cases = [
    { input: { tool: "shell", input: { command: "systemctl show freerouter" } }, expect: "allow" },
    { input: { tool: "shell", input: { command: "/usr/bin/systemctl --user restart freerouter" } }, expect: "deny" },
    { input: { tool: "write", input: { path: "/home/pc/services/freerouter/current/x" } }, expect: "deny" },
    { input: { tool: "write", input: { path: "/tmp/opencode/freerouter-guard-self-check" } }, expect: "allow" },
  ];
  let failed = false;
  for (const item of cases) {
    const result = audit(item.input);
    console.log(`${result.decision === item.expect ? "ok" : "not ok"} ${result.decision} ${item.input.input.command ?? item.input.input.path}`);
    failed ||= result.decision !== item.expect;
  }
  console.log(JSON.stringify(metadata));
  if (failed) process.exitCode = 1;
} else {
  console.error("usage: node cli.js --list-rules | --self-check");
  process.exitCode = 2;
}
