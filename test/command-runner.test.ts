import assert from "node:assert/strict";
import { createHash } from "node:crypto";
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
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import {
  attemptTemporaryDirectory,
  commandEnvironment,
  removeAttemptTemporaryDirectory,
} from "../src/attempt-protocol.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobInspect,
  requestQueueTrigger,
} from "../src/protocol.js";
import { resultArtifactPath } from "../src/result.js";
import type { JobInspection } from "../src/trigger.js";
import { REMOVE_TREE } from "./remove-tree.js";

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
  readonly temporaryDirectoryMode: number;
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
      import { chmod, lstat, rename, symlink, unlink, writeFile } from "node:fs/promises";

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
      const temporaryDirectoryMode =
        (await lstat(process.env.TMPDIR)).mode & 0o7777;
      await writeFile(process.env.TMPDIR + "/scratch", "left behind", "utf8");
      await writeFile(
        recordPath,
        JSON.stringify({
          arguments: [first, second, recordPath, exitCode],
          stdin,
          environment,
          workingDirectory: process.cwd(),
          processGroupId,
          temporaryDirectoryMode,
        }),
        "utf8",
      );
      const resultPath = process.env.OMQUEUE_RESULT_PATH;
      if (first === "literal argument") {
        const temporaryPath = resultPath + ".atomic";
        await writeFile(temporaryPath, Buffer.from([0, 255, 82, 101, 115, 117, 108, 116]), { mode: 0o600 });
        await rename(temporaryPath, resultPath);
      } else if (first === "invalid direct result") {
        await writeFile(resultPath, "not atomic", "utf8");
      } else if (first === "unlinked direct result") {
        await unlink(resultPath);
        await writeFile(resultPath, "new inode but not staged", { mode: 0o600 });
      } else if (first === "invalid private result") {
        const temporaryPath = resultPath + ".atomic";
        await writeFile(temporaryPath, "public mode");
        await chmod(temporaryPath, 0o644);
        await rename(temporaryPath, resultPath);
      } else if (first === "misplaced result") {
        await writeFile(resultPath + ".partial", "misplaced", { mode: 0o600 });
      } else if (first === "symlink result") {
        const temporaryPath = resultPath + ".atomic";
        await unlink(temporaryPath);
        await symlink("unapproved-target", temporaryPath);
        await rename(temporaryPath, resultPath);
      }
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
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, REMOVE_TREE);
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
  const expectedResult = Buffer.from([0, 255, 82, 101, 115, 117, 108, 116]);
  assert.deepEqual(successAttempt.result, {
    artifactId: successAttempt.result?.artifactId,
    totalBytes: expectedResult.length,
    sha256: createHash("sha256").update(expectedResult).digest("hex"),
    availability: "available",
    expiresAt: successAttempt.result?.expiresAt,
    expiredAt: null,
  });
  assert.ok(successAttempt.result !== null);
  const durableResultPath = resultArtifactPath(
    dirname(installation.databasePath),
    successAttempt.result.artifactId,
  );
  assert.deepEqual(await readFile(durableResultPath), expectedResult);
  assert.equal((await lstat(durableResultPath)).mode & 0o7777, 0o600);
  assert.equal((await lstat(dirname(durableResultPath))).mode & 0o7777, 0o700);
  assert.equal(JSON.stringify(succeeded).includes(durableResultPath), false);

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
  const resultPath = successRecord.environment.OMQUEUE_RESULT_PATH;
  assert.ok(temporaryDirectory !== undefined);
  assert.ok(resultPath !== undefined);
  // Short enough for a Unix socket (104-byte limit on macOS), private, and
  // not inside the deep Queue state root.
  assert.equal(
    temporaryDirectory,
    attemptTemporaryDirectory(successAttempt.attemptId),
  );
  assert.ok(
    Buffer.byteLength(join(temporaryDirectory, "agent.sock")) <= 104,
    temporaryDirectory,
  );
  // Private while the Command runs, removed with its contents once the
  // Attempt is terminal (#209).
  assert.equal(successRecord.temporaryDirectoryMode, 0o700);
  await assert.rejects(lstat(temporaryDirectory), { code: "ENOENT" });
  t.after(async () => {
    await removeAttemptTemporaryDirectory(
      dirname(installation.databasePath),
      successAttempt.attemptId,
    );
  });
  const expectedEnvironment = {
    HOME: installation.env.HOME ?? "",
    USER: installation.env.USER ?? "",
    LOGNAME: installation.env.LOGNAME ?? "",
    PATH: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    OMQUEUE_JOB_ID: submitted.jobId,
    OMQUEUE_ATTEMPT_ID: successAttempt.attemptId,
    OMQUEUE_DEFINITION_ID: definition.definitionId,
    OMQUEUE_DEFINITION_REVISION: "1",
    OMQUEUE_RESULT_PATH: resultPath,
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
      resultPath,
    ),
    expectedEnvironment,
  );
  for (const [name, value] of Object.entries(expectedEnvironment)) {
    assert.equal(successRecord.environment[name], value);
  }
  assert.equal(successRecord.environment.LEAKED_SUBMITTER_ENV, undefined);
  assert.equal(successRecord.environment.SUBMITTER_ONLY, undefined);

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
  assert.equal(failureAttempt.result, null);

  const failureRecord = JSON.parse(
    await readFile(failureRecordPath, "utf8"),
  ) as FixtureRecord;
  const daemonGroupId = processGroupId(daemon.child.pid ?? 0);
  assert.notEqual(successRecord.processGroupId, daemonGroupId);
  assert.notEqual(failureRecord.processGroupId, daemonGroupId);
  assert.notEqual(successRecord.processGroupId, failureRecord.processGroupId);
  assert.equal(failureRecord.temporaryDirectoryMode, 0o700);
  await assert.rejects(
    lstat(attemptTemporaryDirectory(failureAttempt.attemptId)),
    { code: "ENOENT" },
  );

  const invalidPublications = [
    {
      mode: "invalid direct result",
      diagnostic:
        "Result publication left a partial or non-atomic artifact entry.",
    },
    {
      mode: "unlinked direct result",
      diagnostic:
        "Result publication left a partial or non-atomic artifact entry.",
    },
    {
      mode: "invalid private result",
      diagnostic: "Result artifact is not a stable owner-private regular file.",
    },
    {
      mode: "misplaced result",
      diagnostic:
        "Result publication left a partial or misplaced artifact entry.",
    },
    {
      mode: "symlink result",
      diagnostic:
        "Result artifact did not atomically replace the publication path from its supervisor-owned staging file.",
    },
  ] as const;
  const invalidJobIds: string[] = [];
  for (const invalid of invalidPublications) {
    const recordPath = join(
      installation.root,
      `${invalid.mode.replaceAll(" ", "-")}.json`,
    );
    const invalidDefinition = await requestQueueDefinitionApply(
      installation.env,
      parseDefinitionApplyPayload({
        command: {
          executable: process.execPath,
          arguments: [fixturePath, invalid.mode, "fixture", recordPath, "0"],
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
      invalidDefinition.definitionId,
    );
    const invalidJob = await requestQueueTrigger(
      installation.env,
      invalidDefinition.definitionId,
      `result-${invalid.mode}`,
      null,
    );
    invalidJobIds.push(invalidJob.jobId);
    const inspection = await waitForTerminal(
      installation.env,
      invalidJob.jobId,
    );
    assert.equal(inspection.job.state, "failed");
    assert.deepEqual(inspection.attempts[0]?.outcome, {
      code: "RESULT_PUBLICATION_INVALID",
      diagnostic: invalid.diagnostic,
      exitCode: 0,
      exitSignal: null,
    });
    assert.equal(inspection.attempts[0]?.result, null);
    assert.equal(
      JSON.stringify(inspection).includes(installation.databasePath),
      false,
    );
  }

  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  for (const jobId of [submitted.jobId, failed.job.jobId, ...invalidJobIds]) {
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
    assert.throws(
      () =>
        database
          .prepare(
            "UPDATE attempts SET result_sha256 = lower(hex(randomblob(32))) WHERE attempt_id = ?",
          )
          .run(successAttempt.attemptId),
      /Attempt outcome is immutable/u,
    );
    assert.throws(
      () =>
        database
          .prepare(
            "UPDATE attempts SET result_artifact_id = 'rewritten' WHERE attempt_id = ?",
          )
          .run(successAttempt.attemptId),
      /Attempt identity is immutable/u,
    );
  } finally {
    database.close();
  }
});
