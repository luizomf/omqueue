import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import { openQueueState } from "../src/definition-store.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  captureProcessIdentity,
  inspectProcessIdentity,
  type ProcessIdentity,
} from "../src/process-identity.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueJobInspect,
  requestQueueOutputRead,
  requestQueueTrigger,
} from "../src/protocol.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";
import type { LosslessOutputPayload } from "../src/output.js";
import type { JobInspection } from "../src/trigger.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);
const WAIT_TIMEOUT_MS = 15_000;

interface Installation {
  readonly root: string;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly socketPath: string;
  readonly configFile: string;
  readonly env: NodeJS.ProcessEnv;
}

interface RunningDaemon {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
}

function cloneConfiguration(): HostConfiguration {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as HostConfiguration;
}

function configureResources(
  configuration: HostConfiguration,
  resources: HostConfiguration["resources"],
  cancellationGraceMs = 100,
): void {
  Object.assign(
    configuration as { resources: HostConfiguration["resources"] },
    {
      resources,
    },
  );
  Object.assign(configuration.supervision as { cancellationGraceMs: number }, {
    cancellationGraceMs,
  });
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function waitUntil(
  description: string,
  condition: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await delay(20);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function collectProcess(child: ChildProcessWithoutNullStreams): Promise<{
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}> {
  return await new Promise((resolve, reject) => {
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

async function runCli(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<{
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}> {
  return collectProcess(
    spawn(process.execPath, [cliPath, ...arguments_], {
      env,
      stdio: ["pipe", "pipe", "pipe"],
    }),
  );
}

async function applyConfiguration(
  installation: Pick<Installation, "root" | "env">,
  configuration: HostConfiguration,
): Promise<void> {
  const document = join(installation.root, `host-${Date.now()}.json`);
  await writeFile(document, JSON.stringify(configuration), "utf8");
  const applied = await runCli(["config", "apply", document], installation.env);
  assert.equal(applied.code, 0, applied.stderr);
}

async function createInstallation(
  configuration = cloneConfiguration(),
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omq-resource-limits-"));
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
    USER: "resource-fixture-user",
    LOGNAME: "resource-fixture-login",
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  const installation = {
    root,
    stateRoot: join(stateHome, "omqueue"),
    databasePath: join(stateHome, "omqueue", "queue.sqlite3"),
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
    configFile: join(configHome, "omqueue", "config.json"),
    env,
  };
  await applyConfiguration(installation, configuration);
  return installation;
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
  await waitUntil("Queue daemon socket", async () => {
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(`Daemon exited during startup: ${daemon.output.stderr}`);
    }
    try {
      return (
        (await lstat(installation.socketPath)).isSocket() &&
        daemon.output.stdout.includes("Queue daemon ready:")
      );
    } catch {
      return false;
    }
  });
}

async function stopDaemon(daemon: RunningDaemon): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGTERM");
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      daemon.child.kill("SIGKILL");
      reject(new Error("Daemon did not stop after SIGTERM"));
    }, 5_000);
    daemon.child.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function writeResourceFixture(path: string): Promise<void> {
  await writeFile(
    path,
    `
      import { spawn } from "node:child_process";
      import { once } from "node:events";
      import { open, rename, writeFile } from "node:fs/promises";

      const [mode, recordPath, stdoutBase64, stderrBase64, resultBase64] = process.argv.slice(2);
      const stdout = Buffer.from(stdoutBase64, "base64");
      const stderr = Buffer.from(stderrBase64, "base64");
      const result = Buffer.from(resultBase64, "base64");
      const write = async (stream, bytes) => {
        if (bytes.length === 0) return;
        if (!stream.write(bytes)) await once(stream, "drain");
      };
      const publishResult = async () => {
        if (result.length === 0) return;
        const path = process.env.OMQUEUE_RESULT_PATH;
        if (mode === "sparse-result") {
          const handle = await open(path + ".atomic", "r+");
          try {
            await handle.truncate(Number(result.toString("utf8")));
          } finally {
            await handle.close();
          }
        } else {
          await writeFile(path + ".atomic", result, { mode: 0o600 });
        }
        await rename(path + ".atomic", path);
      };

      if (mode === "generated") {
        const generatedStdout = Buffer.alloc(Number(stdout.toString("utf8")), 0x41);
        const generatedStderr = Buffer.alloc(Number(stderr.toString("utf8")), 0x62);
        await Promise.all([
          write(process.stdout, generatedStdout),
          write(process.stderr, generatedStderr),
        ]);
        process.exit(0);
      }

      if (mode === "exit-zero-after-limit") {
        const keepAlive = setInterval(() => undefined, 1000);
        const signalled = new Promise((resolve) =>
          process.once("SIGTERM", () => {
            clearInterval(keepAlive);
            resolve();
          }),
        );
        await write(process.stdout, stdout);
        await signalled;
        process.exit(0);
      }

      if (mode === "infinite-member") {
        process.on("SIGTERM", () => undefined);
        setInterval(() => undefined, 1000);
      }

      if (mode === "infinite") {
        const member = spawn(
          process.execPath,
          [process.argv[1], "infinite-member", "", "", "", ""],
          { env: process.env, stdio: ["ignore", "inherit", "inherit"] },
        );
        member.unref();
        await writeFile(
          recordPath,
          JSON.stringify({ pid: process.pid, memberPid: member.pid }),
          "utf8",
        );
        let publishing = false;
        process.on("SIGTERM", () => {
          if (publishing) return;
          publishing = true;
          void publishResult().then(() =>
            writeFile(
              recordPath,
              JSON.stringify({
                pid: process.pid,
                memberPid: member.pid,
                gracefulSignal: true,
              }),
              "utf8",
            ),
          );
        });
        const stdoutChunk = stdout.length === 0 ? Buffer.alloc(128, 0x6f) : stdout;
        const stderrChunk = stderr.length === 0 ? Buffer.alloc(128, 0x65) : stderr;
        for (;;) {
          await Promise.all([
            write(process.stdout, stdoutChunk),
            write(process.stderr, stderrChunk),
          ]);
          await new Promise((resolve) => setImmediate(resolve));
        }
      }

      await Promise.all([write(process.stdout, stdout), write(process.stderr, stderr)]);
      await publishResult();
    `,
    { mode: 0o755 },
  );
  await chmod(path, 0o755);
}

async function createEnabledDefinition(
  installation: Installation,
  fixturePath: string,
  mode: string,
  recordPath: string,
  stdout: Buffer,
  stderr: Buffer,
  result: Buffer,
  limits: { readonly output: number; readonly result: number },
): Promise<string> {
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [
          fixturePath,
          mode,
          recordPath,
          stdout.toString("base64"),
          stderr.toString("base64"),
          result.toString("base64"),
        ],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: limits.output,
        resultArtifactBytes: limits.result,
      },
      retryPolicy: { maxAttempts: 3 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  return definition.definitionId;
}

async function submitFixture(
  installation: Installation,
  definitionId: string,
  idempotencyKey: string,
): Promise<JobInspection> {
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    idempotencyKey,
    null,
  );
  let terminal: JobInspection | undefined;
  await waitUntil(`Job ${submitted.jobId} terminal outcome`, async () => {
    const inspection = await requestQueueJobInspect(
      installation.env,
      submitted.jobId,
    );
    if (
      inspection.job.state === "succeeded" ||
      inspection.job.state === "failed"
    ) {
      terminal = inspection;
      return true;
    }
    return false;
  });
  assert.ok(terminal !== undefined);
  return terminal;
}

function payloadBytes(payload: LosslessOutputPayload): Buffer {
  return payload.encoding === "utf8"
    ? Buffer.from(payload.text, "utf8")
    : Buffer.from(payload.base64, "base64");
}

async function readAllOutput(
  env: NodeJS.ProcessEnv,
  artifactId: string,
): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let cursor = 0;
  for (;;) {
    const chunk = await requestQueueOutputRead(env, artifactId, cursor);
    chunks.push(payloadBytes(chunk.payload));
    cursor = chunk.nextCursor;
    if (cursor === chunk.totalBytes) return Buffer.concat(chunks);
  }
}

async function waitForDead(identity: ProcessIdentity): Promise<void> {
  await waitUntil(
    `process ${identity.pid} to terminate`,
    async () => (await inspectProcessIdentity(identity)).state === "dead",
  );
}

function expectedResult(
  bytes: Buffer,
  result:
    | {
        readonly artifactId: string;
        readonly expiresAt: string;
      }
    | null
    | undefined,
) {
  return {
    artifactId: result?.artifactId,
    totalBytes: bytes.length,
    sha256: createHash("sha256").update(bytes).digest("hex"),
    availability: "available",
    expiresAt: result?.expiresAt,
    expiredAt: null,
  };
}

test("combined Output succeeds at the exact boundary and the first byte beyond fixes an immutable failure", async (t) => {
  const configuration = cloneConfiguration();
  configureResources(configuration, {
    triggerInputBytes: 1024,
    attemptOutputBytes: 64,
    resultArtifactBytes: 32,
  });
  const installation = await createInstallation(configuration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  await writeResourceFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  const exactStdout = Buffer.from("1234567");
  const exactStderr = Buffer.from("abcde");
  const exactDefinition = await createEnabledDefinition(
    installation,
    fixturePath,
    "finite",
    join(installation.root, "exact.json"),
    exactStdout,
    exactStderr,
    Buffer.alloc(0),
    { output: 12, result: 16 },
  );
  const exact = await submitFixture(
    installation,
    exactDefinition,
    "output-exact",
  );
  assert.equal(exact.job.state, "succeeded");
  assert.equal(exact.attempts[0]?.outcome?.code, "COMMAND_SUCCEEDED");
  assert.equal(exact.attempts[0]?.output.stdout.totalBytes, exactStdout.length);
  assert.equal(exact.attempts[0]?.output.stderr.totalBytes, exactStderr.length);

  const overflowBytes = Buffer.from("123456789012X");
  const overflowDefinition = await createEnabledDefinition(
    installation,
    fixturePath,
    "exit-zero-after-limit",
    join(installation.root, "overflow.json"),
    overflowBytes,
    Buffer.alloc(0),
    Buffer.alloc(0),
    { output: 12, result: 16 },
  );
  const overflow = await submitFixture(
    installation,
    overflowDefinition,
    "output-first-beyond",
  );
  const attempt = overflow.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(overflow.job.state, "failed");
  assert.deepEqual(attempt.outcome, {
    code: "OUTPUT_LIMIT_EXCEEDED",
    diagnostic: "Combined stdout and stderr exceeded the 12-byte Output limit.",
    exitCode: 0,
    exitSignal: null,
  });
  assert.equal(attempt.output.stdout.totalBytes, 12);
  assert.equal(attempt.output.stderr.totalBytes, 0);
  assert.deepEqual(
    await readAllOutput(installation.env, attempt.output.stdout.artifactId),
    overflowBytes.subarray(0, 12),
  );
  await delay(200);
  const immutable = await requestQueueJobInspect(
    installation.env,
    overflow.job.jobId,
  );
  assert.deepEqual(immutable, overflow);
  assert.equal(immutable.attempts.length, 1);

  const cli = await runCli(
    ["job", "inspect", overflow.job.jobId, "--json"],
    installation.env,
  );
  assert.equal(cli.code, 0, cli.stderr);
  assert.equal(
    (JSON.parse(cli.stdout) as { job: JobInspection }).job.attempts[0]?.outcome
      ?.code,
    "OUTPUT_LIMIT_EXCEEDED",
  );
});

test("concurrent stdout and stderr crossing retains exactly the combined limit without silent success", async (t) => {
  const configuration = cloneConfiguration();
  configureResources(configuration, {
    triggerInputBytes: 1024,
    attemptOutputBytes: 32,
    resultArtifactBytes: 16,
  });
  const installation = await createInstallation(configuration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  await writeResourceFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  const stdout = Buffer.alloc(8, 0x41);
  const stderr = Buffer.alloc(8, 0x62);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    "finite",
    join(installation.root, "concurrent.json"),
    stdout,
    stderr,
    Buffer.alloc(0),
    { output: 10, result: 8 },
  );
  const terminal = await submitFixture(
    installation,
    definitionId,
    "concurrent-output-crossing",
  );
  const attempt = terminal.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(attempt.outcome?.code, "OUTPUT_LIMIT_EXCEEDED");
  assert.equal(
    attempt.output.stdout.totalBytes + attempt.output.stderr.totalBytes,
    10,
  );
  const retainedStdout = await readAllOutput(
    installation.env,
    attempt.output.stdout.artifactId,
  );
  const retainedStderr = await readAllOutput(
    installation.env,
    attempt.output.stderr.artifactId,
  );
  assert.deepEqual(retainedStdout, stdout.subarray(0, retainedStdout.length));
  assert.deepEqual(retainedStderr, stderr.subarray(0, retainedStderr.length));
  assert.equal(retainedStdout.length + retainedStderr.length, 10);
  assert.equal(terminal.attempts.length, 1);
});

test("backpressured finite streams flush every retained byte before terminal limit evidence", async (t) => {
  const configuration = cloneConfiguration();
  configureResources(configuration, {
    triggerInputBytes: 1024,
    attemptOutputBytes: 512 * 1024,
    resultArtifactBytes: 16,
  });
  const installation = await createInstallation(configuration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  await writeResourceFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  const stdout = Buffer.alloc(384 * 1024, 0x41);
  const stderr = Buffer.alloc(384 * 1024, 0x62);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    "generated",
    join(installation.root, "backpressure.json"),
    Buffer.from(String(stdout.length)),
    Buffer.from(String(stderr.length)),
    Buffer.alloc(0),
    { output: 512 * 1024, result: 8 },
  );
  const terminal = await submitFixture(
    installation,
    definitionId,
    "backpressured-output-crossing",
  );
  const attempt = terminal.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(attempt.outcome?.code, "OUTPUT_LIMIT_EXCEEDED");
  assert.equal(
    attempt.output.stdout.totalBytes + attempt.output.stderr.totalBytes,
    512 * 1024,
  );
  const [retainedStdout, retainedStderr] = await Promise.all([
    readAllOutput(installation.env, attempt.output.stdout.artifactId),
    readAllOutput(installation.env, attempt.output.stderr.artifactId),
  ]);
  assert.deepEqual(retainedStdout, stdout.subarray(0, retainedStdout.length));
  assert.deepEqual(retainedStderr, stderr.subarray(0, retainedStderr.length));
  assert.equal(retainedStdout.length + retainedStderr.length, 512 * 1024);
});

test("an infinite writer is drained while graceful publication is preserved before forced group termination", async (t) => {
  const configuration = cloneConfiguration();
  configureResources(
    configuration,
    {
      triggerInputBytes: 1024,
      attemptOutputBytes: 128,
      resultArtifactBytes: 16,
    },
    200,
  );
  const installation = await createInstallation(configuration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  const recordPath = join(installation.root, "infinite.json");
  const resultBytes = Buffer.from("valid");
  await writeResourceFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    "infinite",
    recordPath,
    Buffer.alloc(128, 0x6f),
    Buffer.alloc(128, 0x65),
    resultBytes,
    { output: 64, result: 8 },
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "infinite-output",
    null,
  );
  let identity: ProcessIdentity | undefined;
  let memberIdentity: ProcessIdentity | undefined;
  await waitUntil("infinite fixture identities", async () => {
    try {
      const record = JSON.parse(await readFile(recordPath, "utf8")) as {
        readonly pid?: number;
        readonly memberPid?: number;
      };
      if (
        !Number.isSafeInteger(record.pid) ||
        (record.pid ?? 0) <= 0 ||
        !Number.isSafeInteger(record.memberPid) ||
        (record.memberPid ?? 0) <= 0
      ) {
        return false;
      }
      [identity, memberIdentity] = await Promise.all([
        captureProcessIdentity(record.pid as number),
        captureProcessIdentity(record.memberPid as number),
      ]);
      return true;
    } catch {
      return false;
    }
  });
  assert.ok(identity !== undefined);
  assert.ok(memberIdentity !== undefined);

  let terminal: JobInspection | undefined;
  await waitUntil("infinite Output Job terminal packet", async () => {
    const inspection = await requestQueueJobInspect(
      installation.env,
      submitted.jobId,
    );
    if (inspection.job.state === "failed") {
      terminal = inspection;
      return true;
    }
    return false;
  });
  assert.ok(terminal !== undefined);
  const attempt = terminal.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(attempt.outcome?.code, "OUTPUT_LIMIT_EXCEEDED");
  assert.equal(attempt.outcome?.exitSignal, "SIGKILL");
  assert.equal(
    attempt.output.stdout.totalBytes + attempt.output.stderr.totalBytes,
    64,
  );
  assert.deepEqual(attempt.result, expectedResult(resultBytes, attempt.result));
  const record = JSON.parse(await readFile(recordPath, "utf8")) as {
    readonly gracefulSignal?: boolean;
  };
  assert.equal(record.gracefulSignal, true);
  await Promise.all([waitForDead(identity), waitForDead(memberIdentity)]);
});

test("Result exact-boundary publication succeeds while overflow fails mechanically and preserves Output", async (t) => {
  const configuration = cloneConfiguration();
  configureResources(configuration, {
    triggerInputBytes: 1024,
    attemptOutputBytes: 64,
    resultArtifactBytes: 16,
  });
  const installation = await createInstallation(configuration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  await writeResourceFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);
  const output = Buffer.from("kept-output");
  const exactResult = Buffer.from("123456");
  const exactDefinition = await createEnabledDefinition(
    installation,
    fixturePath,
    "finite",
    join(installation.root, "result-exact.json"),
    output,
    Buffer.alloc(0),
    exactResult,
    { output: 32, result: 6 },
  );
  const exact = await submitFixture(
    installation,
    exactDefinition,
    "result-exact",
  );
  assert.equal(exact.job.state, "succeeded");
  assert.deepEqual(
    exact.attempts[0]?.result,
    expectedResult(exactResult, exact.attempts[0]?.result),
  );

  const overflowResult = Buffer.from("123456X");
  const overflowDefinition = await createEnabledDefinition(
    installation,
    fixturePath,
    "finite",
    join(installation.root, "result-overflow.json"),
    output,
    Buffer.alloc(0),
    overflowResult,
    { output: 32, result: 6 },
  );
  const overflow = await submitFixture(
    installation,
    overflowDefinition,
    "result-overflow",
  );
  const attempt = overflow.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(overflow.job.state, "failed");
  assert.deepEqual(attempt.outcome, {
    code: "RESULT_LIMIT_EXCEEDED",
    diagnostic: "Result artifact exceeds the 6-byte Result limit.",
    exitCode: 0,
    exitSignal: null,
  });
  assert.equal(attempt.result, null);
  assert.deepEqual(
    await readAllOutput(installation.env, attempt.output.stdout.artifactId),
    output,
  );
  await delay(200);
  assert.equal(
    (await requestQueueJobInspect(installation.env, overflow.job.jobId))
      .attempts.length,
    1,
  );
});

test("large sparse Result under a small effective limit fails without body-sized validation work", async (t) => {
  const configuration = cloneConfiguration();
  configureResources(configuration, {
    triggerInputBytes: 1024,
    attemptOutputBytes: 64,
    resultArtifactBytes: 16,
  });
  const installation = await createInstallation(configuration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  await writeResourceFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);
  const output = Buffer.from("sparse-output");
  const sparseBytes = 8 * 1024 * 1024 * 1024;
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    "sparse-result",
    join(installation.root, "sparse-result.json"),
    output,
    Buffer.alloc(0),
    Buffer.from(String(sparseBytes)),
    { output: 32, result: 8 },
  );

  const startedAt = Date.now();
  const inspection = await submitFixture(
    installation,
    definitionId,
    "sparse-result",
  );
  const elapsedMilliseconds = Date.now() - startedAt;
  const attempt = inspection.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(inspection.job.state, "failed");
  assert.deepEqual(attempt.outcome, {
    code: "RESULT_LIMIT_EXCEEDED",
    diagnostic: "Result artifact exceeds the 8-byte Result limit.",
    exitCode: 0,
    exitSignal: null,
  });
  assert.equal(attempt.result, null);
  assert.deepEqual(
    await readAllOutput(installation.env, attempt.output.stdout.artifactId),
    output,
  );
  assert.ok(
    elapsedMilliseconds < 3_000,
    `sparse Result validation took ${elapsedMilliseconds}ms`,
  );
  await delay(200);
  assert.equal(
    (await requestQueueJobInspect(installation.env, inspection.job.jobId))
      .attempts.length,
    1,
  );
});

test("Output breach remains authoritative when a graceful Result publication also exceeds its limit", async (t) => {
  const configuration = cloneConfiguration();
  configureResources(
    configuration,
    {
      triggerInputBytes: 1024,
      attemptOutputBytes: 32,
      resultArtifactBytes: 16,
    },
    200,
  );
  const installation = await createInstallation(configuration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  const recordPath = join(installation.root, "combined-overflow.json");
  await writeResourceFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    "infinite",
    recordPath,
    Buffer.alloc(32, 0x61),
    Buffer.alloc(32, 0x62),
    Buffer.from("12345"),
    { output: 8, result: 4 },
  );
  const terminal = await submitFixture(
    installation,
    definitionId,
    "combined-output-result-overflow",
  );
  const attempt = terminal.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(attempt.outcome?.code, "OUTPUT_LIMIT_EXCEEDED");
  assert.equal(attempt.result, null);
  assert.equal(
    attempt.output.stdout.totalBytes + attempt.output.stderr.totalBytes,
    8,
  );
  assert.equal(terminal.attempts.length, 1);
});

test("execution uses the lower loaded-Host and immutable Job-snapshot limits after Host drift", async (t) => {
  const initialConfiguration = cloneConfiguration();
  configureResources(initialConfiguration, {
    triggerInputBytes: 1024,
    attemptOutputBytes: 32,
    resultArtifactBytes: 32,
  });
  const installation = await createInstallation(initialConfiguration);
  const fixturePath = join(installation.root, "resource-fixture.mjs");
  await writeResourceFixture(fixturePath);
  const migration = await runQueueMigrationGate(installation.stateRoot);
  const state = openQueueState(migration.databasePath, {
    hostConfiguration: initialConfiguration,
    hostConfigurationFile: installation.configFile,
  });
  let snapshotLimitedJobId = "";
  let hostLimitedJobId = "";
  try {
    const snapshotDefinition = state.applyDefinition(
      parseDefinitionApplyPayload({
        command: {
          executable: process.execPath,
          arguments: [
            fixturePath,
            "exit-zero-after-limit",
            join(installation.root, "snapshot-limit.json"),
            Buffer.from("1234567890X").toString("base64"),
            "",
            "",
          ],
          workingDirectory: installation.root,
        },
        triggerInputSchema: true,
        resourceLimits: {
          triggerInputBytes: 1024,
          attemptOutputBytes: 10,
          resultArtifactBytes: 20,
        },
        retryPolicy: { maxAttempts: 1 },
      }),
    );
    state.enableDefinition(snapshotDefinition.definitionId);
    const snapshotAdmission = state.triggerJob(
      snapshotDefinition.definitionId,
      "snapshot-limit-job",
      null,
    );
    assert.equal(snapshotAdmission.kind, "accepted");
    assert.ok(snapshotAdmission.kind === "accepted");
    snapshotLimitedJobId = snapshotAdmission.job.jobId;

    const hostDefinition = state.applyDefinition(
      parseDefinitionApplyPayload({
        command: {
          executable: process.execPath,
          arguments: [
            fixturePath,
            "finite",
            join(installation.root, "host-limit.json"),
            "",
            "",
            Buffer.from("1234567890X").toString("base64"),
          ],
          workingDirectory: installation.root,
        },
        triggerInputSchema: true,
        resourceLimits: {
          triggerInputBytes: 1024,
          attemptOutputBytes: 20,
          resultArtifactBytes: 20,
        },
        retryPolicy: { maxAttempts: 1 },
      }),
    );
    state.enableDefinition(hostDefinition.definitionId);
    const hostAdmission = state.triggerJob(
      hostDefinition.definitionId,
      "host-limit-job",
      null,
    );
    assert.equal(hostAdmission.kind, "accepted");
    assert.ok(hostAdmission.kind === "accepted");
    hostLimitedJobId = hostAdmission.job.jobId;
  } finally {
    state.close();
  }

  const driftedConfiguration = cloneConfiguration();
  configureResources(driftedConfiguration, {
    triggerInputBytes: 1024,
    attemptOutputBytes: 20,
    resultArtifactBytes: 10,
  });
  await applyConfiguration(installation, driftedConfiguration);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  let snapshotLimited: JobInspection | undefined;
  let hostLimited: JobInspection | undefined;
  await waitUntil("Host-drift Jobs to finish", async () => {
    snapshotLimited = await requestQueueJobInspect(
      installation.env,
      snapshotLimitedJobId,
    );
    hostLimited = await requestQueueJobInspect(
      installation.env,
      hostLimitedJobId,
    );
    return (
      snapshotLimited.job.state === "failed" &&
      hostLimited.job.state === "failed"
    );
  });
  assert.equal(
    snapshotLimited?.attempts[0]?.outcome?.code,
    "OUTPUT_LIMIT_EXCEEDED",
  );
  assert.equal(snapshotLimited?.attempts[0]?.output.stdout.totalBytes, 10);
  assert.equal(
    hostLimited?.attempts[0]?.outcome?.code,
    "RESULT_LIMIT_EXCEEDED",
  );
  assert.equal(hostLimited?.attempts[0]?.result, null);
});
