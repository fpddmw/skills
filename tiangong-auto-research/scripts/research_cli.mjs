#!/usr/bin/env node

import { createHash } from "node:crypto";
import { constants as fsConstants } from "node:fs";
import { access, lstat, readFile, realpath } from "node:fs/promises";
import { spawn } from "node:child_process";
import { delimiter, dirname, isAbsolute, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

const MAX_RUNTIME_LOCK_BYTES = 64 * 1024;
const EXACT_STABLE_SEMVER = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/;
const EXACT_LOCAL_SEMVER =
  /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)-local\.(0|[1-9]\d*)$/;
const SHA256 = /^[0-9a-f]{64}$/;
const CLI_PACKAGE = "@tiangong-ai/cli";

class ResolverError extends Error {
  constructor(code, message, minimumAction) {
    super(message);
    this.name = "ResolverError";
    this.code = code;
    this.minimumAction = minimumAction;
  }
}

function resolverError(code, message, minimumAction) {
  return new ResolverError(code, message, minimumAction);
}

function requireNode24() {
  if (Number(process.versions.node.split(".")[0]) === 24) return;
  throw resolverError(
    "AUTO_RESEARCH_NODE_VERSION_INVALID",
    `Auto Research requires Node.js 24; the current process is Node ${process.versions.node}.`,
    "Run this resolver with an explicit Node.js 24 executable. In WorkBuddy/CodeBuddy use the installed workbuddy_research_cli.sh adapter instead of ambient node/npx.",
  );
}

async function resolveNpxExecutable() {
  const configured = process.env.AUTO_RESEARCH_NPX;
  const candidate = configured ?? join(dirname(process.execPath), process.platform === "win32" ? "npx.cmd" : "npx");
  if (!isAbsolute(candidate) || candidate.includes("\0")) {
    throw resolverError(
      "AUTO_RESEARCH_NPX_INVALID",
      "The locked Auto Research resolver requires an absolute npx executable beside Node.js 24.",
      "Install npx beside the selected Node.js 24 runtime or set AUTO_RESEARCH_NPX to one reviewed absolute executable path.",
    );
  }
  try {
    const info = await lstat(candidate);
    if (!info.isFile() && !info.isSymbolicLink()) throw new Error("not-file");
    await access(candidate, fsConstants.X_OK);
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_NPX_INVALID",
      "The locked Auto Research resolver could not use the npx executable beside Node.js 24.",
      "Install npx beside the selected Node.js 24 runtime or set AUTO_RESEARCH_NPX to one reviewed absolute executable path.",
    );
  }
  return candidate;
}

export async function resolveWorkspaceRuntime(workspaceInput) {
  if (typeof workspaceInput !== "string" || !isAbsolute(workspaceInput) || workspaceInput.includes("\0")) {
    throw resolverError(
      "AUTO_RESEARCH_WORKSPACE_INVALID",
      "The Auto Research workspace must be an absolute existing directory.",
      "Pass the exact absolute workspace path selected by the user.",
    );
  }

  let workspace;
  try {
    workspace = await realpath(workspaceInput);
    const workspaceStat = await lstat(workspace);
    if (!workspaceStat.isDirectory()) {
      throw new Error("not-directory");
    }
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_WORKSPACE_INVALID",
      "The Auto Research workspace must be an absolute existing directory.",
      "Create or select the workspace directory, then run the reviewed bootstrap CLI once.",
    );
  }

  const lockPath = join(workspace, ".tiangong-research", "runtime-lock.json");
  let lockStat;
  try {
    lockStat = await lstat(lockPath);
  } catch {
    return resolvePlannedRuntime(workspace);
  }
  if (lockStat.isSymbolicLink() || !lockStat.isFile() || lockStat.size < 2 || lockStat.size > MAX_RUNTIME_LOCK_BYTES) {
    throw resolverError(
      "AUTO_RESEARCH_RUNTIME_LOCK_INVALID",
      "The Auto Research runtime lock must be a bounded regular non-symlink file.",
      "Restore the CLI-created runtime-lock.json or perform a reviewed setup upgrade; do not edit the lock by hand.",
    );
  }

  let lock;
  try {
    lock = JSON.parse(await readFile(lockPath, "utf8"));
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_RUNTIME_LOCK_INVALID",
      "The Auto Research runtime lock is not valid JSON.",
      "Restore the CLI-created runtime-lock.json or perform a reviewed setup upgrade; do not edit the lock by hand.",
    );
  }

  if (
    lock === null ||
    typeof lock !== "object" ||
    Array.isArray(lock) ||
    lock.schemaVersion !== 1 ||
    lock.packageName !== CLI_PACKAGE ||
    typeof lock.packageVersion !== "string"
  ) {
    throw resolverError(
      "AUTO_RESEARCH_RUNTIME_VERSION_INVALID",
      "The Auto Research runtime lock does not contain the supported exact CLI package and stable version.",
      "Use the CLI setup upgrade workflow to create a reviewed exact runtime lock; tags, ranges, paths, and command fragments are forbidden.",
    );
  }

  if (EXACT_LOCAL_SEMVER.test(lock.packageVersion)) {
    return resolveLocalRuntime(workspace, lock);
  }
  if (!EXACT_STABLE_SEMVER.test(lock.packageVersion)) {
    throw resolverError(
      "AUTO_RESEARCH_RUNTIME_VERSION_INVALID",
      "The Auto Research runtime lock does not contain a supported exact CLI version.",
      "Use a reviewed exact stable release, or bind an exact X.Y.Z-local.N package through `research setup local-runtime bind`; tags, ranges, arbitrary paths, and command fragments are forbidden.",
    );
  }

  return {
    packageName: CLI_PACKAGE,
    packageVersion: lock.packageVersion,
    packageSpecifier: `${CLI_PACKAGE}@${lock.packageVersion}`,
    source: "runtime-lock",
  };
}

async function resolveLocalRuntime(workspace, lock) {
  if (typeof lock.workspaceId !== "string" || lock.workspaceId.length === 0) {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The local Auto Research runtime lock is not bound to this workspace.",
      "Rebind the reviewed local package through `research setup local-runtime bind`; do not edit the lock or binding by hand.",
    );
  }
  const control = join(workspace, ".tiangong-research");
  const bindingPath = join(control, "local-runtime.json");
  let bindingStat;
  try {
    bindingStat = await lstat(bindingPath);
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The local Auto Research runtime binding is missing.",
      "Invoke the reviewed local package once with `research setup local-runtime bind`; do not substitute an ambient executable.",
    );
  }
  if (
    bindingStat.isSymbolicLink() ||
    !bindingStat.isFile() ||
    bindingStat.size < 2 ||
    bindingStat.size > MAX_RUNTIME_LOCK_BYTES
  ) {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The local Auto Research runtime binding must be a bounded regular non-symlink file.",
      "Restore the CLI-created local-runtime.json or bind the reviewed local package again.",
    );
  }
  let binding;
  try {
    binding = JSON.parse(await readFile(bindingPath, "utf8"));
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The local Auto Research runtime binding is not valid JSON.",
      "Restore the CLI-created local-runtime.json or bind the reviewed local package again.",
    );
  }
  if (
    binding === null ||
    typeof binding !== "object" ||
    Array.isArray(binding) ||
    binding.schemaVersion !== 1 ||
    binding.kind !== "tiangong-research-local-runtime" ||
    binding.packageName !== CLI_PACKAGE ||
    binding.packageVersion !== lock.packageVersion ||
    binding.workspaceId !== lock.workspaceId ||
    typeof binding.packageRelativePath !== "string" ||
    !/^runtime\/cli-packages\/[0-9a-f]{64}\.tgz$/.test(binding.packageRelativePath) ||
    typeof binding.packageSha256 !== "string" ||
    !SHA256.test(binding.packageSha256) ||
    !binding.packageRelativePath.includes(binding.packageSha256) ||
    !Number.isSafeInteger(binding.packageBytes) ||
    binding.packageBytes < 2 ||
    typeof binding.boundAt !== "string" ||
    typeof binding.priorPackageVersion !== "string"
  ) {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The local Auto Research runtime binding does not match the workspace lock.",
      "Restore the CLI-created binding or run the reviewed local package's bind command again.",
    );
  }
  const packagePath = join(control, ...binding.packageRelativePath.split("/"));
  let packageStat;
  try {
    packageStat = await lstat(packagePath);
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The bound local Auto Research CLI package is missing.",
      "Rebind the exact reviewed package; do not use an ambient CLI or registry fallback.",
    );
  }
  if (
    packageStat.isSymbolicLink() ||
    !packageStat.isFile() ||
    packageStat.size !== binding.packageBytes
  ) {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The bound local Auto Research CLI package is not the expected regular file.",
      "Restore or rebind the exact reviewed package before continuing.",
    );
  }
  const packageBytes = await readFile(packagePath);
  const actualSha256 = createHash("sha256").update(packageBytes).digest("hex");
  if (actualSha256 !== binding.packageSha256) {
    throw resolverError(
      "AUTO_RESEARCH_LOCAL_RUNTIME_INVALID",
      "The bound local Auto Research CLI package failed SHA-256 verification.",
      "Restore or rebind the exact reviewed package before continuing.",
    );
  }
  return {
    packageName: CLI_PACKAGE,
    packageVersion: lock.packageVersion,
    packageSpecifier: packagePath,
    source: "local-runtime",
  };
}

async function resolvePlannedRuntime(workspace) {
  const planPath = join(workspace, ".tiangong-research", "setup-plan.json");
  let planStat;
  try {
    planStat = await lstat(planPath);
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_RUNTIME_LOCK_REQUIRED",
      "No Auto Research runtime lock or reviewed setup plan is available for this workspace.",
      "For a new directory, explicitly choose a reviewed exact CLI version and run research setup. Do not use npm latest implicitly.",
    );
  }
  if (
    planStat.isSymbolicLink() ||
    !planStat.isFile() ||
    planStat.size < 2 ||
    planStat.size > MAX_RUNTIME_LOCK_BYTES
  ) {
    throw resolverError(
      "AUTO_RESEARCH_SETUP_PLAN_INVALID",
      "The Auto Research setup plan must be a bounded regular non-symlink file.",
      "Restore the CLI-created setup-plan.json or create a new reviewed plan; do not edit the plan by hand.",
    );
  }
  let plan;
  try {
    plan = JSON.parse(await readFile(planPath, "utf8"));
  } catch {
    throw resolverError(
      "AUTO_RESEARCH_SETUP_PLAN_INVALID",
      "The Auto Research setup plan is not valid JSON.",
      "Restore the CLI-created setup-plan.json or create a new reviewed plan; do not edit the plan by hand.",
    );
  }
  if (
    plan === null ||
    typeof plan !== "object" ||
    Array.isArray(plan) ||
    plan.schemaVersion !== 1 ||
    plan.kind !== "tiangong-research-setup-plan" ||
    plan.cli === null ||
    typeof plan.cli !== "object" ||
    Array.isArray(plan.cli) ||
    plan.cli.package !== CLI_PACKAGE ||
    typeof plan.cli.version !== "string" ||
    !EXACT_STABLE_SEMVER.test(plan.cli.version) ||
    typeof plan.planSha256 !== "string" ||
    !/^[0-9a-f]{64}$/.test(plan.planSha256)
  ) {
    throw resolverError(
      "AUTO_RESEARCH_SETUP_PLAN_INVALID",
      "The Auto Research setup plan does not declare the supported exact CLI runtime.",
      "Create a new immutable plan with a reviewed exact CLI version; tags, ranges, paths, and command fragments are forbidden.",
    );
  }
  return {
    packageName: CLI_PACKAGE,
    packageVersion: plan.cli.version,
    packageSpecifier: `${CLI_PACKAGE}@${plan.cli.version}`,
    source: "setup-plan",
  };
}

function parseArguments(argv) {
  const separator = argv.indexOf("--");
  if (separator < 0 || separator === argv.length - 1) {
    throw resolverError(
      "AUTO_RESEARCH_RUNTIME_ARGUMENT_INVALID",
      "The locked CLI resolver requires a command after `--`.",
      "Use: research_cli.mjs --workspace /absolute/path -- research <command>.",
    );
  }
  const resolverArgs = argv.slice(0, separator);
  if (resolverArgs.length !== 2 || resolverArgs[0] !== "--workspace") {
    throw resolverError(
      "AUTO_RESEARCH_RUNTIME_ARGUMENT_INVALID",
      "The locked CLI resolver accepts only one explicit --workspace argument before `--`.",
      "Use: research_cli.mjs --workspace /absolute/path -- research <command>.",
    );
  }
  return {
    workspace: resolverArgs[1],
    command: argv.slice(separator + 1),
  };
}

function writeStructuredError(error) {
  const normalized =
    error instanceof ResolverError
      ? error
      : resolverError(
          "AUTO_RESEARCH_RUNTIME_EXEC_FAILED",
          "The locked Auto Research CLI could not be started.",
          "Verify Node.js 24, npx availability, and registry access, then retry the same locked command.",
        );
  process.stderr.write(
    `${JSON.stringify({
      error: {
        code: normalized.code,
        message: normalized.message,
        details: {
          executionMode: "workspace-locked",
          credentialScope: "broker",
          networkAttempted: false,
          minimumAction: normalized.minimumAction,
        },
      },
    })}\n`,
  );
}

async function run() {
  requireNode24();
  const parsed = parseArguments(process.argv.slice(2));
  const runtime = await resolveWorkspaceRuntime(parsed.workspace);
  const executable = await resolveNpxExecutable();
  const runtimeBin = dirname(process.execPath);
  const inheritedPath = process.env.PATH ?? "";
  const args = [
    "--yes",
    "--package",
    runtime.packageSpecifier,
    "--",
    "tiangong-ai",
    ...parsed.command,
  ];

  const exitCode = await new Promise((resolveExit, rejectExit) => {
    const child = spawn(executable, args, {
      env: {
        ...process.env,
        PATH: inheritedPath.length > 0 ? `${runtimeBin}${delimiter}${inheritedPath}` : runtimeBin,
        DO_NOT_TRACK: "1",
        npm_config_audit: "false",
        npm_config_fund: "false",
        npm_config_prefer_offline: "true",
        npm_config_update_notifier: "false",
        NPM_CONFIG_AUDIT: "false",
        NPM_CONFIG_FUND: "false",
        NPM_CONFIG_PREFER_OFFLINE: "true",
        NPM_CONFIG_UPDATE_NOTIFIER: "false",
      },
      shell: false,
      stdio: "inherit",
    });
    child.once("error", rejectExit);
    child.once("exit", (code, signal) => resolveExit(code ?? (signal ? 1 : 0)));
  });
  process.exitCode = exitCode;
}

const isEntrypoint =
  process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url;
if (isEntrypoint) {
  try {
    await run();
  } catch (error) {
    writeStructuredError(error);
    process.exitCode = 2;
  }
}
