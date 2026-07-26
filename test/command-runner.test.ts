import assert from "node:assert/strict";
import {
  execFileSync,
  spawn,
  type ChildProcessWithoutNullStreams,
} from "node:child_process";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  realpath,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { commandEnvironment } from "../src/attempt-protocol.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobInspect,
  requestQueueTrigger,
} from "../src/protocol.js";
import type { JobInspection } from "../src/trigger.js";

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

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly databasePath: string;
  readonly socketPath: string;
}

interface RunningDaemon {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
}

interface FixtureRecord {
  readonly arguments: readonly string[];
  readonly stdin: string;
  readonly environment: Readonly<Record<string, string>>;
  readonly workingDirectory: string;
  readonly processGroupId: number;
}

function cloneConfiguration() {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as typeof DEFAULT_HOST_CONFIGURATION;
}

async function runCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
      env,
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

async function createInstallation(): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omq-cr-"));
  const home = join(root, "home");
  const configHome = join(root, "config");
  const stateHome = join(root, "state");
  const runtimeHome = join(root, "runtime");
  await Promise.all([
    mkdir(home, { mode: 0o700 }),
    mkdir(configHome, { mode: 0o755 }),
    mkdir(stateHome, { mode: 0o755 }),
    mkdir(runtimeHome, { mode: 0o700 }),
  ]);
  await chmod(runtimeHome, 0o700);
  const env = {
    ...process.env,
    HOME: home,
    USER: "omqueue-fixture-user",
    LOGNAME: "omqueue-fixture-login",
    LEAKED_SUBMITTER_ENV: "must-not-reach-command",
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  const hostDocument = join(root, "host.json");
  const configuration = cloneConfiguration();
  (configuration.pathRoots as Record<string, string>).workspace = root;
  await writeFile(hostDocument, JSON.stringify(configuration), "utf8");
  const applied = await runCommand(["config", "apply", hostDocument], env);
  assert.equal(applied.code, 0, applied.stderr);
  return {
    root,
    env,
    databasePath: join(stateHome, "omqueue", "queue.sqlite3"),
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
  };
}

function startDaemon(installation: Installation): RunningDaemon {
  const child = spawn(process.execPath, [cliPath, "daemon", "run"], {
    env: installation.env,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const output = { stdout: "", stderr: "" };
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => (output.stdout += chunk));
  child.stderr.on("data", (chunk: string) => (output.stderr += chunk));
  return { child, output };
}

async function waitForSocket(
  installation: Installation,
  daemon: RunningDaemon,
): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    try {
      if (
        (await lstat(installation.socketPath)).isSocket() &&
        daemon.output.stdout.includes("Queue daemon ready:")
      ) {
        return;
      }
    } catch {
      // The foreground daemon has not finished opening its private socket.
    }
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(`daemon exited during startup: ${daemon.output.stderr}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`daemon did not open ${installation.socketPath}`);
}

async function stopDaemon(daemon: RunningDaemon): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGTERM");
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      daemon.child.kill("SIGKILL");
      reject(new Error("daemon did not stop after SIGTERM"));
    }, 5_000);
    daemon.child.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function waitForTerminal(
  env: NodeJS.ProcessEnv,
  jobId: string,
): Promise<JobInspection> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    const inspection = await requestQueueJobInspect(env, jobId);
    if (
      inspection.job.state === "succeeded" ||
      inspection.job.state === "failed"
    ) {
      return inspection;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`Job ${jobId} did not reach a terminal state`);
}

function processGroupId(pid: number): number {
  return Number(
    execFileSync("/bin/ps", ["-o", "pgid=", "-p", String(pid)], {
      encoding: "utf8",
    }).trim(),
  );
}

async function writeFixture(path: string): Promise<void> {
  await writeFile(
    path,
    `
      import { execFileSync } from "node:child_process";
      import { writeFile } from "node:fs/promises";

      const [first, second, recordPath, exitCode] = process.argv.slice(2);
      process.stdin.setEncoding("utf8");
      let stdin = "";
      for await (const chunk of process.stdin) stdin += chunk;
      const environment = Object.fromEntries(
        Object.entries(process.env).sort(([left], [right]) =>
          left < right ? -1 : left > right ? 1 : 0,
        ),
      );
      const processGroupId = Number(
        execFileSync("/bin/ps", ["-o", "pgid=", "-p", String(process.pid)], {
          encoding: "utf8",
        }).trim(),
      );
      await writeFile(
        recordPath,
        JSON.stringify({
          arguments: [first, second, recordPath, exitCode],
          stdin,
          environment,
          workingDirectory: process.cwd(),
          processGroupId,
        }),
        "utf8",
      );
      process.exit(Number(exitCode));
    `,
    { mode: 0o755 },
  );
  await chmod(path, 0o755);
}

test("the Command Runner supervises no-output success and ordinary failure through protocol and CLI", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  const workingDirectory = join(installation.root, "work");
  const fixturePath = join(installation.root, "fixture.mjs");
  const executablePath = join(installation.root, "bin", "node");
  const successRecordPath = join(installation.root, "success-record.json");
  const failureRecordPath = join(installation.root, "failure-record.json");
  await mkdir(workingDirectory, { mode: 0o700 });
  await mkdir(dirname(executablePath), { mode: 0o700 });
  await symlink(process.execPath, executablePath);
  await writeFixture(fixturePath);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: "@workspace/bin/node",
        arguments: [
          fixturePath,
          "literal argument",
          "two words",
          successRecordPath,
          "0",
        ],
        workingDirectory: "@workspace/work",
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const input = { z: [3, 2, 1], a: { second: true, first: "value" } };
  const submitted = await requestQueueTrigger(
    { ...installation.env, SUBMITTER_ONLY: "must-not-reach-command" },
    definition.definitionId,
    "successful-command",
    input,
  );
  const succeeded = await waitForTerminal(installation.env, submitted.jobId);
  assert.equal(succeeded.job.state, "succeeded");
  assert.equal(succeeded.attempts.length, 1);
  const successAttempt = succeeded.attempts[0];
  assert.ok(successAttempt !== undefined);
  assert.equal(successAttempt.state, "succeeded");
  assert.deepEqual(successAttempt.outcome, {
    code: "COMMAND_SUCCEEDED",
    diagnostic: "Command exited successfully.",
    exitCode: 0,
    exitSignal: null,
  });

  const successCli = await runCommand(
    ["job", "inspect", submitted.jobId, "--json"],
    installation.env,
  );
  assert.equal(successCli.code, 0, successCli.stderr);
  const successCliBody = JSON.parse(successCli.stdout) as {
    readonly ok: boolean;
    readonly operation: string;
    readonly job: JobInspection;
  };
  assert.equal(successCliBody.ok, true);
  assert.equal(successCliBody.operation, "job inspect");
  assert.deepEqual(successCliBody.job, succeeded);

  const successRecord = JSON.parse(
    await readFile(successRecordPath, "utf8"),
  ) as FixtureRecord;
  assert.deepEqual(successRecord.arguments, [
    "literal argument",
    "two words",
    successRecordPath,
    "0",
  ]);
  assert.equal(
    successRecord.stdin,
    '{"a":{"first":"value","second":true},"z":[3,2,1]}',
  );
  assert.equal(
    successRecord.workingDirectory,
    await realpath(workingDirectory),
  );
  const temporaryDirectory = successRecord.environment.OMQUEUE_TEMP_DIR;
  assert.ok(temporaryDirectory !== undefined);
  const expectedEnvironment = {
    HOME: installation.env.HOME ?? "",
    USER: installation.env.USER ?? "",
    LOGNAME: installation.env.LOGNAME ?? "",
    PATH: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    OMQUEUE_JOB_ID: submitted.jobId,
    OMQUEUE_ATTEMPT_ID: successAttempt.attemptId,
    OMQUEUE_DEFINITION_ID: definition.definitionId,
    OMQUEUE_DEFINITION_REVISION: "1",
    OMQUEUE_TEMP_DIR: temporaryDirectory,
    TMPDIR: temporaryDirectory,
    TMP: temporaryDirectory,
    TEMP: temporaryDirectory,
  };
  assert.deepEqual(
    commandEnvironment(
      {
        home: installation.env.HOME ?? "",
        user: installation.env.USER ?? "",
        logname: installation.env.LOGNAME ?? "",
      },
      {
        jobId: submitted.jobId,
        attemptId: successAttempt.attemptId,
        definitionId: definition.definitionId,
        definitionRevision: 1,
      },
      temporaryDirectory,
    ),
    expectedEnvironment,
  );
  for (const [name, value] of Object.entries(expectedEnvironment)) {
    assert.equal(successRecord.environment[name], value);
  }
  assert.equal(successRecord.environment.LEAKED_SUBMITTER_ENV, undefined);
  assert.equal(successRecord.environment.SUBMITTER_ONLY, undefined);
  assert.equal((await lstat(temporaryDirectory)).isDirectory(), true);
  assert.equal((await lstat(temporaryDirectory)).mode & 0o7777, 0o700);

  const failureDefinition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [
          fixturePath,
          "failure argument",
          "second failure argument",
          failureRecordPath,
          "17",
        ],
        workingDirectory,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    failureDefinition.definitionId,
  );
  const failureInputPath = join(installation.root, "failure-input.json");
  await writeFile(failureInputPath, '{"failure":true}', "utf8");
  const submittedFailure = await runCommand(
    [
      "trigger",
      failureDefinition.definitionId,
      failureInputPath,
      "--idempotency-key",
      "failed-command",
      "--json",
    ],
    installation.env,
  );
  assert.equal(submittedFailure.code, 0, submittedFailure.stderr);
  const submittedFailureBody = JSON.parse(submittedFailure.stdout) as {
    readonly job: { readonly jobId: string };
  };
  const failed = await waitForTerminal(
    installation.env,
    submittedFailureBody.job.jobId,
  );
  assert.equal(failed.job.state, "failed");
  assert.equal(failed.attempts.length, 1);
  const failureAttempt = failed.attempts[0];
  assert.ok(failureAttempt !== undefined);
  assert.deepEqual(failureAttempt.outcome, {
    code: "COMMAND_EXITED_NONZERO",
    diagnostic: "Command exited with status 17.",
    exitCode: 17,
    exitSignal: null,
  });

  const failureRecord = JSON.parse(
    await readFile(failureRecordPath, "utf8"),
  ) as FixtureRecord;
  const daemonGroupId = processGroupId(daemon.child.pid ?? 0);
  assert.notEqual(successRecord.processGroupId, daemonGroupId);
  assert.notEqual(failureRecord.processGroupId, daemonGroupId);
  assert.notEqual(successRecord.processGroupId, failureRecord.processGroupId);

  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  for (const jobId of [submitted.jobId, failed.job.jobId]) {
    const terminalEvents = events.filter(
      (event) =>
        event.jobId === jobId &&
        (event.eventCode === "JOB_SUCCEEDED" ||
          event.eventCode === "JOB_FAILED"),
    );
    assert.equal(terminalEvents.length, 1);
  }

  await stopDaemon(daemon);
  const database = new DatabaseSync(installation.databasePath);
  try {
    assert.throws(
      () =>
        database
          .prepare(
            "UPDATE attempts SET diagnostic = 'rewritten' WHERE attempt_id = ?",
          )
          .run(successAttempt.attemptId),
      /Attempt outcome is immutable/u,
    );
  } finally {
    database.close();
  }
});
