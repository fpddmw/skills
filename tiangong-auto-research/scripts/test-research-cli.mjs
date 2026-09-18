#!/usr/bin/env node

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { chmod, mkdir, mkdtemp, readFile, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const script = join(dirname(fileURLToPath(import.meta.url)), "research_cli.mjs");
const resolverSource = await readFile(script, "utf8");
assert.match(resolverSource, /AUTO_RESEARCH_NODE_VERSION_INVALID/);
assert.match(resolverSource, /dirname\(process\.execPath\).*npx/s);
const workBuddyLauncher = join(
  dirname(script),
  "..",
  "..",
  "tiangong-auto-research-workbuddy",
  "scripts",
  "workbuddy_research_cli.sh",
);
const workBuddyLauncherSource = await readFile(workBuddyLauncher, "utf8");
for (const marker of [
  "/usr/local/bin/node",
  "/opt/homebrew/bin/node",
  ".nvm/versions/node/v24",
  "AUTO_RESEARCH_NODE",
  "process.versions.node",
  "research_cli.mjs",
]) {
  assert.ok(workBuddyLauncherSource.includes(marker), `WorkBuddy launcher must include ${marker}`);
}
const root = await mkdtemp(join(tmpdir(), "tiangong-auto-research-resolver-"));
const fakeBin = join(root, "bin");
const auditPath = join(root, "npx-args.json");
const environmentAuditPath = join(root, "npx-environment.json");
const cliPackage = "@tiangong-ai/cli";
const lockedVersion = "9.8.7";
await mkdir(fakeBin);
const fakeNpx = join(fakeBin, "npx");
await writeFile(
  fakeNpx,
  `#!/bin/sh\nprintf '%s\\n' \"$@\" | node -e 'const fs=require("node:fs"); const lines=fs.readFileSync(0,"utf8").trimEnd().split("\\n"); fs.writeFileSync(process.env.FAKE_NPX_AUDIT, JSON.stringify(lines));'\nnode -e 'const fs=require("node:fs"); fs.writeFileSync(process.env.FAKE_NPX_ENV_AUDIT, JSON.stringify({audit:process.env.npm_config_audit,fund:process.env.npm_config_fund,preferOffline:process.env.npm_config_prefer_offline,updateNotifier:process.env.npm_config_update_notifier}));'\n`,
  "utf8",
);
await chmod(fakeNpx, 0o700);

async function createWorkspace(name, lock) {
  const workspace = join(root, name);
  const control = join(workspace, ".tiangong-research");
  await mkdir(control, { recursive: true });
  if (lock !== undefined) {
    await writeFile(join(control, "runtime-lock.json"), JSON.stringify(lock), "utf8");
  }
  return workspace;
}

function invoke(workspace, extraEnv = {}) {
  return spawnSync(
    process.execPath,
    [script, "--workspace", workspace, "--", "research", "setup", "status", "--json"],
    {
      encoding: "utf8",
      env: {
        ...process.env,
        ...extraEnv,
        AUTO_RESEARCH_NPX: fakeNpx,
        FAKE_NPX_AUDIT: auditPath,
        FAKE_NPX_ENV_AUDIT: environmentAuditPath,
        // Model an outer IDE whose PATH has no usable Node.js. The resolver is
        // responsible for keeping its selected Node 24 runtime authoritative
        // when npx and the installed CLI bin follow /usr/bin/env node shebangs.
        PATH: `${fakeBin}:/usr/bin:/bin`,
      },
    },
  );
}

const validWorkspace = await createWorkspace("valid", {
  schemaVersion: 1,
  protocolVersion: 1,
  packageName: cliPackage,
  packageVersion: lockedVersion,
  workspaceId: "resolver-test",
});
const valid = invoke(validWorkspace);
assert.equal(valid.status, 0, valid.stderr);
assert.deepEqual(JSON.parse(await readFile(auditPath, "utf8")), [
  "--yes",
  "--package",
  `${cliPackage}@${lockedVersion}`,
  "--",
  "tiangong-ai",
  "research",
  "setup",
  "status",
  "--json",
]);
assert.deepEqual(JSON.parse(await readFile(environmentAuditPath, "utf8")), {
  audit: "false",
  fund: "false",
  preferOffline: "true",
  updateNotifier: "false",
});

const plannedWorkspace = await createWorkspace("planned");
await writeFile(
  join(plannedWorkspace, ".tiangong-research", "setup-plan.json"),
  JSON.stringify({
    schemaVersion: 1,
    kind: "tiangong-research-setup-plan",
    cli: { package: cliPackage, version: "8.7.6" },
    planSha256: "a".repeat(64),
  }),
  "utf8",
);
await writeFile(
  join(plannedWorkspace, ".tiangong-research", "setup-state.json"),
  JSON.stringify({
    schemaVersion: 1,
    status: "pending",
    currentStep: null,
    lastError: null,
  }),
  "utf8",
);
const planned = invoke(plannedWorkspace);
assert.equal(planned.status, 0, planned.stderr);
assert.deepEqual(JSON.parse(await readFile(auditPath, "utf8")), [
  "--yes",
  "--package",
  `${cliPackage}@8.7.6`,
  "--",
  "tiangong-ai",
  "research",
  "setup",
  "status",
  "--json",
]);

const localVersion = "9.8.8-local.1";
const localWorkspace = await createWorkspace("local", {
  schemaVersion: 1,
  protocolVersion: 1,
  packageName: cliPackage,
  packageVersion: localVersion,
  workspaceId: "local-resolver-test",
});
const localPackageBytes = Buffer.from("exact-local-cli-package\n");
const localPackageSha256 = createHash("sha256").update(localPackageBytes).digest("hex");
const localRelativePath = `runtime/cli-packages/${localPackageSha256}.tgz`;
const localPackagePath = join(
  localWorkspace,
  ".tiangong-research",
  ...localRelativePath.split("/"),
);
await mkdir(dirname(localPackagePath), { recursive: true });
await writeFile(localPackagePath, localPackageBytes);
await writeFile(
  join(localWorkspace, ".tiangong-research", "local-runtime.json"),
  JSON.stringify({
    schemaVersion: 1,
    kind: "tiangong-research-local-runtime",
    packageName: cliPackage,
    packageVersion: localVersion,
    packageRelativePath: localRelativePath,
    packageSha256: localPackageSha256,
    packageBytes: localPackageBytes.byteLength,
    workspaceId: "local-resolver-test",
    boundAt: "2026-09-01T00:00:00.000Z",
    priorPackageVersion: "9.8.7",
  }),
  "utf8",
);
const local = invoke(localWorkspace);
assert.equal(local.status, 0, local.stderr);
assert.deepEqual(JSON.parse(await readFile(auditPath, "utf8")), [
  "--yes",
  "--package",
  localPackagePath,
  "--",
  "tiangong-ai",
  "research",
  "setup",
  "status",
  "--json",
]);

await writeFile(localPackagePath, Buffer.from("tampered-local-cli-package\n"));
const tamperedLocal = invoke(localWorkspace);
assert.equal(tamperedLocal.status, 2);
assert.match(tamperedLocal.stderr, /AUTO_RESEARCH_LOCAL_RUNTIME_INVALID/);

const injectionWorkspace = await createWorkspace("injection", {
    schemaVersion: 1,
    packageName: cliPackage,
    packageVersion: "9.8.7;echo-token",
});
const injection = invoke(injectionWorkspace);
assert.equal(injection.status, 2);
assert.match(injection.stderr, /AUTO_RESEARCH_RUNTIME_VERSION_INVALID/);
assert.doesNotMatch(injection.stderr, /echo-token/);

const missingWorkspace = await createWorkspace("missing");
const missing = invoke(missingWorkspace);
assert.equal(missing.status, 2);
assert.match(missing.stderr, /AUTO_RESEARCH_RUNTIME_LOCK_REQUIRED/);

const symlinkWorkspace = await createWorkspace("symlink");
const realLock = join(root, "real-lock.json");
await writeFile(
  realLock,
  JSON.stringify({
    schemaVersion: 1,
    packageName: cliPackage,
    packageVersion: lockedVersion,
  }),
  "utf8",
);
await symlink(realLock, join(symlinkWorkspace, ".tiangong-research", "runtime-lock.json"));
const linked = invoke(symlinkWorkspace);
assert.equal(linked.status, 2);
assert.match(linked.stderr, /AUTO_RESEARCH_RUNTIME_LOCK_INVALID/);

for (const result of [injection, missing, linked, tamperedLocal]) {
  const parsed = JSON.parse(result.stderr);
  assert.equal(parsed.error.details.executionMode, "workspace-locked");
  assert.equal(parsed.error.details.credentialScope, "broker");
  assert.equal(parsed.error.details.networkAttempted, false);
  assert.equal(typeof parsed.error.details.minimumAction, "string");
}

process.stdout.write("tiangong-auto-research runtime resolver tests passed\n");
