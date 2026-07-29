import assert from "node:assert/strict";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { spawn } from "node:child_process";
import { test } from "node:test";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

async function runCommand(args: readonly string[]): Promise<CommandResult> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
      env: {
        ...process.env,
        HOME: "/nonexistent-omqueue-help-home",
        XDG_CONFIG_HOME: "/nonexistent-omqueue-help-config",
        XDG_STATE_HOME: "/nonexistent-omqueue-help-state",
        XDG_RUNTIME_DIR: "/nonexistent-omqueue-help-runtime",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => (stdout += chunk));
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolve({ code, stdout, stderr }));
  });
}

const contextualHelp: Record<string, string> = {
  status: "omqueue status [--json]",
  check: "omqueue check [--limit <count>] [--cursor <cursor>] [--json]",
  watch: "omqueue watch [--cursor <cursor>] [--json]",
  event: "omqueue event <command> [options]",
  "event catch-up":
    "omqueue event catch-up [--limit <count>] [--cursor <cursor>] [--json]",
  definition: "omqueue definition <command> [options]",
  schedule: "omqueue schedule <command> [options]",
  trigger:
    "omqueue trigger <definition-id> <input.json> --idempotency-key <key>",
  job: "omqueue job <command> [options]",
  "job list": "omqueue job list [--state <state[,state...]>] [--limit <count>]",
  "job inspect": "omqueue job inspect <job-id> [--json]",
  "job cancel": "omqueue job cancel <job-id> [--json]",
  "job retry": "omqueue job retry <job-id> --recovery-key <key>",
  "job execution-hold": "omqueue job execution-hold <command> [options]",
  "job execution-hold release": "omqueue job execution-hold release <job-id>",
  output: "omqueue output <command> [options]",
  "output read": "omqueue output read <artifact-id>",
  daemon: "omqueue daemon <command> [options]",
  "daemon run": "omqueue daemon run [--json]",
  startup: "omqueue startup <command> [options]",
  "startup start": "omqueue startup start [--json]",
  "startup restart": "omqueue startup restart [--json]",
  "startup remove": "omqueue startup remove",
  config: "omqueue config <command> [options]",
  "config validate": "omqueue config validate <document.json> [--json]",
  "config apply": "omqueue config apply <document.json> [--json]",
};

for (const operation of [
  "apply",
  "enable",
  "disable",
  "archive",
  "restore",
  "inspect",
  "list",
  "revisions",
  "readiness",
  "export",
]) {
  contextualHelp[`definition ${operation}`] = `omqueue definition ${operation}`;
}
for (const operation of [
  "apply",
  "enable",
  "disable",
  "archive",
  "restore",
  "inspect",
  "list",
  "revisions",
  "export",
]) {
  contextualHelp[`schedule ${operation}`] = `omqueue schedule ${operation}`;
}

test("top-level help presents the command groups without requiring a Queue installation", async () => {
  for (const args of [[], ["--help"]]) {
    const result = await runCommand(args);

    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stderr, "");
    assert.match(
      result.stdout,
      /^OMQueue — durable local Job queue and Scheduler\n/u,
    );
    assert.match(result.stdout, /Usage:\n  omqueue <command> \[options\]/u);
    assert.match(result.stdout, /Observe:\n  status/u);
    assert.match(result.stdout, /Manage work:\n  definition/u);
    assert.match(
      result.stdout,
      /Run 'omqueue <command> --help' for contextual help\./u,
    );
    assert.equal(
      result.stdout.split("\n").every((line) => line.length <= 88),
      true,
    );
  }
});

test("contextual help describes every command without contacting the Queue daemon", async () => {
  for (const [command, expectedUsage] of Object.entries(contextualHelp)) {
    const result = await runCommand([...command.split(" "), "--help"]);

    assert.equal(result.code, 0, `${command}: ${result.stderr}`);
    assert.equal(result.stderr, "", command);
    assert.equal(
      result.stdout.includes(`Usage:\n  ${expectedUsage}`),
      true,
      command,
    );
    assert.equal(
      result.stdout.split("\n").every((line) => line.length <= 88),
      true,
      command,
    );
  }
});

test("stdout failures other than EPIPE remain visible", async () => {
  const result = await new Promise<CommandResult>((resolve, reject) => {
    const script = `
      await import(${JSON.stringify(pathToFileURL(cliPath).href)});
      process.stdout.emit(
        "error",
        Object.assign(new Error("controlled stdout failure"), { code: "EIO" }),
      );
    `;
    const child = spawn(
      process.execPath,
      ["--input-type=module", "--eval", script],
      {
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => (stdout += chunk));
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolve({ code, stdout, stderr }));
  });

  assert.equal(result.code, 1);
  assert.match(result.stderr, /controlled stdout failure/u);
  assert.match(result.stderr, /code: 'EIO'/u);
});

test("invalid commands direct humans to short contextual help", async () => {
  const human = await runCommand(["job", "unsupported"]);

  assert.equal(human.code, 2);
  assert.equal(human.stdout, "");
  assert.equal(
    human.stderr,
    "CLI_USAGE_INVALID: Invalid OMQueue command.\n" +
      "Next action: Run 'omqueue job --help' and retry with a supported command.\n",
  );
  assert.equal(human.stderr.includes('"usage"'), false);

  const json = await runCommand(["job", "unsupported", "--json"]);
  assert.equal(json.code, 2);
  const body = JSON.parse(json.stderr) as {
    readonly error: {
      readonly code: string;
      readonly evidence: Readonly<Record<string, unknown>>;
      readonly nextAction: string;
    };
  };
  assert.equal(body.error.code, "CLI_USAGE_INVALID");
  assert.deepEqual(body.error.evidence, {});
  assert.equal(body.error.nextAction.includes("omqueue job --help"), true);
});
