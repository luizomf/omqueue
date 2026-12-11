import assert from "node:assert/strict";
import {
  execFileSync,
  spawn,
  type ChildProcess,
  type ChildProcessWithoutNullStreams,
} from "node:child_process";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import {
  attemptRuntimeDirectory,
  attemptSupervisorPath,
  readAttemptSupervisorRecord,
  readTerminalAttemptPacket,
  writeAttemptLaunch,
} from "../src/attempt-protocol.js";
import { recoverAttemptSupervisors } from "../src/attempt-runner.js";
import { openQueueState } from "../src/definition-store.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
import {
  outputArtifactDirectory,
  type LosslessOutputPayload,
} from "../src/output.js";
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
import type { JobInspection } from "../src/trigger.js";

const compiledSourceDirectory = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
);
const cliPath = join(compiledSourceDirectory, "bin.js");
const supervisorPath = join(compiledSourceDirectory, "attempt-supervisor.js");
const WAIT_TIMEOUT_MS = 20_000;

interface Installation {
  readonly root: string;
  readonly stateRoot: string;
  readonly socketPath: string;
  readonly env: NodeJS.ProcessEnv;
}

interface RunningDaemon {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
}

interface CommandResult {
  readonly code: number | null;
  readonly stdout: Buffer;
  readonly stderr: Buffer;
}

function cloneConfiguration() {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as typeof DEFAULT_HOST_CONFIGURATION;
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
    await delay(10);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function collectProcess(
  child: ChildProcessWithoutNullStreams,
): Promise<CommandResult> {
  return await new Promise((resolve, reject) => {
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    child.stdout.on("data", (chunk: Buffer) => stdout.push(chunk));
    child.stderr.on("data", (chunk: Buffer) => stderr.push(chunk));
    child.once("error", reject);
    child.once("close", (code) =>
      resolve({
        code,
        stdout: Buffer.concat(stdout),
        stderr: Buffer.concat(stderr),
      }),
    );
  });
}

async function runCli(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return collectProcess(
    spawn(process.execPath, [cliPath, ...arguments_], {
      env,
      stdio: ["pipe", "pipe", "pipe"],
    }),
  );
}

async function createInstallation(): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omq-output-"));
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
    USER: "output-fixture-user",
    LOGNAME: "output-fixture-login",
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  const hostDocument = join(root, "host.json");
  const configuration = cloneConfiguration();
  (configuration.pathRoots as Record<string, string>).workspace = root;
  await writeFile(hostDocument, JSON.stringify(configuration), "utf8");
  const applied = await runCli(["config", "apply", hostDocument], env);
  assert.equal(applied.code, 0, applied.stderr.toString("utf8"));
  const stateRoot = join(stateHome, "omqueue");
  return {
    root,
    stateRoot,
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
    env,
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

async function createEnabledDefinition(
  installation: Installation,
  fixturePath: string,
  arguments_: readonly string[],
  attemptOutputBytes = 1024,
): Promise<string> {
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [fixturePath, ...arguments_],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  return definition.definitionId;
}

async function waitForTerminal(
  env: NodeJS.ProcessEnv,
  jobId: string,
): Promise<JobInspection> {
  let terminal: JobInspection | undefined;
  await waitUntil(`Job ${jobId} to become terminal`, async () => {
    const inspection = await requestQueueJobInspect(env, jobId);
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

async function writeExactOutputFixture(path: string): Promise<void> {
  await writeFile(
    path,
    `
      const prefix = Buffer.from("visible\\n\\u001b[31mescaped-control\\u001b[0m\\n\\u009b31mc1-control\\n", "utf8");
      const beforeSplit = Buffer.concat([
        prefix,
        Buffer.alloc(65535 - prefix.length, 0x61),
      ]);
      const stdout = Buffer.concat([
        beforeSplit,
        Buffer.from([0xe2, 0x82, 0xac]),
        Buffer.alloc(70000, 0x62),
      ]);
      const stderr = Buffer.concat([
        Buffer.from([0x73, 0x74, 0x64, 0xff, 0x00, 0xfe]),
        Buffer.alloc(10000, 0x63),
      ]);
      await new Promise((resolve, reject) =>
        process.stdout.write(stdout, (error) => error ? reject(error) : resolve()),
      );
      await new Promise((resolve, reject) =>
        process.stderr.write(stderr, (error) => error ? reject(error) : resolve()),
      );
    `,
    { mode: 0o755 },
  );
  await chmod(path, 0o755);
}

async function readAllProtocolBytes(
  env: NodeJS.ProcessEnv,
  artifactId: string,
): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let cursor = 0;
  let total: number | undefined;
  do {
    const response = await requestQueueOutputRead(env, artifactId, cursor);
    total ??= response.totalBytes;
    chunks.push(payloadBytes(response.payload));
    assert.equal(response.startByte, cursor);
    assert.equal(response.nextCursor, response.endByte);
    assert.ok(response.endByte - response.startByte <= 65_536);
    cursor = response.nextCursor;
  } while (cursor < (total ?? 0));
  return Buffer.concat(chunks);
}

test("Output preserves separate arbitrary bytes through summaries, protocol cursors, and explicit raw CLI reads", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  const fixturePath = join(installation.root, "exact-output.mjs");
  await writeExactOutputFixture(fixturePath);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    [],
    256 * 1024,
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "exact-output",
    null,
  );
  const terminal = await waitForTerminal(installation.env, submitted.jobId);
  const attempt = terminal.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(attempt.state, "succeeded");
  assert.equal(attempt.result, null);

  const prefix = Buffer.from(
    "visible\n\u001b[31mescaped-control\u001b[0m\n\u009b31mc1-control\n",
    "utf8",
  );
  const expectedStdout = Buffer.concat([
    prefix,
    Buffer.alloc(65535 - prefix.length, 0x61),
    Buffer.from([0xe2, 0x82, 0xac]),
    Buffer.alloc(70000, 0x62),
  ]);
  const expectedStderr = Buffer.concat([
    Buffer.from([0x73, 0x74, 0x64, 0xff, 0x00, 0xfe]),
    Buffer.alloc(10000, 0x63),
  ]);
  assert.notEqual(
    attempt.output.stdout.artifactId,
    attempt.output.stderr.artifactId,
  );
  assert.equal(attempt.output.stdout.totalBytes, expectedStdout.length);
  assert.equal(
    attempt.output.stdout.omittedBytes,
    expectedStdout.length - 8192,
  );
  assert.deepEqual(
    payloadBytes(attempt.output.stdout.first),
    expectedStdout.subarray(0, 2048),
  );
  assert.deepEqual(
    payloadBytes(attempt.output.stdout.tail),
    expectedStdout.subarray(-6144),
  );
  assert.equal(attempt.output.stderr.totalBytes, expectedStderr.length);
  assert.equal(
    attempt.output.stderr.omittedBytes,
    expectedStderr.length - 8192,
  );
  assert.deepEqual(
    payloadBytes(attempt.output.stderr.first),
    expectedStderr.subarray(0, 2048),
  );
  assert.deepEqual(
    payloadBytes(attempt.output.stderr.tail),
    expectedStderr.subarray(-6144),
  );
  assert.equal(attempt.output.stderr.first.encoding, "base64");

  const first = await requestQueueOutputRead(
    installation.env,
    attempt.output.stdout.artifactId,
  );
  assert.deepEqual(
    {
      startByte: first.startByte,
      endByte: first.endByte,
      totalBytes: first.totalBytes,
    },
    { startByte: 0, endByte: 65_536, totalBytes: expectedStdout.length },
  );
  assert.equal(first.payload.encoding, "base64");
  const second = await requestQueueOutputRead(
    installation.env,
    attempt.output.stdout.artifactId,
    first.nextCursor,
  );
  assert.equal(second.payload.encoding, "base64");
  const third = await requestQueueOutputRead(
    installation.env,
    attempt.output.stdout.artifactId,
    second.nextCursor,
  );
  assert.equal(third.payload.encoding, "utf8");
  assert.deepEqual(
    await readAllProtocolBytes(
      installation.env,
      attempt.output.stdout.artifactId,
    ),
    expectedStdout,
  );
  assert.deepEqual(
    await readAllProtocolBytes(
      installation.env,
      attempt.output.stderr.artifactId,
    ),
    expectedStderr,
  );

  const endpoint = await requestQueueOutputRead(
    installation.env,
    attempt.output.stdout.artifactId,
    expectedStdout.length,
  );
  assert.equal(endpoint.startByte, expectedStdout.length);
  assert.equal(endpoint.endByte, expectedStdout.length);
  assert.equal(endpoint.nextCursor, expectedStdout.length);
  assert.deepEqual(payloadBytes(endpoint.payload), Buffer.alloc(0));

  await assert.rejects(
    requestQueueOutputRead(
      installation.env,
      attempt.output.stdout.artifactId,
      -1,
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_REQUEST_INVALID",
  );
  await assert.rejects(
    requestQueueOutputRead(
      installation.env,
      attempt.output.stdout.artifactId,
      expectedStdout.length + 1,
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "OUTPUT_CURSOR_OUT_OF_RANGE" &&
      !JSON.stringify(error.diagnostic).includes(installation.root),
  );
  await assert.rejects(
    requestQueueOutputRead(
      installation.env,
      "00000000-0000-4000-8000-000000000000",
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "OUTPUT_ARTIFACT_NOT_FOUND" &&
      !JSON.stringify(error.diagnostic).includes(installation.root),
  );

  const raw = await runCli(
    ["output", "read", attempt.output.stdout.artifactId, "--raw"],
    installation.env,
  );
  assert.equal(raw.code, 0, raw.stderr.toString("utf8"));
  assert.deepEqual(raw.stdout, expectedStdout);
  const rawTail = await runCli(
    [
      "output",
      "read",
      attempt.output.stderr.artifactId,
      "--cursor",
      "3",
      "--raw",
    ],
    installation.env,
  );
  assert.equal(rawTail.code, 0, rawTail.stderr.toString("utf8"));
  assert.deepEqual(rawTail.stdout, expectedStderr.subarray(3));
  const rawEndpoint = await runCli(
    [
      "output",
      "read",
      attempt.output.stdout.artifactId,
      "--cursor",
      String(expectedStdout.length),
      "--raw",
    ],
    installation.env,
  );
  assert.equal(rawEndpoint.code, 0, rawEndpoint.stderr.toString("utf8"));
  assert.equal(rawEndpoint.stdout.length, 0);

  const humanRead = await runCli(
    ["output", "read", attempt.output.stdout.artifactId],
    installation.env,
  );
  assert.equal(humanRead.code, 0, humanRead.stderr.toString("utf8"));
  assert.equal(humanRead.stdout.includes(0x1b), false);
  assert.match(humanRead.stdout.toString("utf8"), /encoding.*base64/u);
  const jsonRead = await runCli(
    ["output", "read", attempt.output.stdout.artifactId, "--json"],
    installation.env,
  );
  assert.equal(jsonRead.code, 0, jsonRead.stderr.toString("utf8"));
  assert.equal(jsonRead.stdout.includes(0x1b), false);
  const jsonBody = JSON.parse(jsonRead.stdout.toString("utf8")) as {
    readonly output: { readonly payload: LosslessOutputPayload };
  };
  assert.equal(jsonBody.output.payload.encoding, "base64");
  const jsonInspect = await runCli(
    ["job", "inspect", submitted.jobId, "--json"],
    installation.env,
  );
  assert.equal(jsonInspect.code, 0, jsonInspect.stderr.toString("utf8"));
  assert.equal(jsonInspect.stdout.includes(0x1b), false);
  assert.equal(jsonInspect.stdout.includes(Buffer.from([0xc2, 0x9b])), false);
  assert.equal(
    (
      JSON.parse(jsonInspect.stdout.toString("utf8")) as {
        readonly job: JobInspection;
      }
    ).job.attempts[0]?.output.stderr.first.encoding,
    "base64",
  );
  const humanInspect = await runCli(
    ["job", "inspect", submitted.jobId],
    installation.env,
  );
  assert.equal(humanInspect.code, 0, humanInspect.stderr.toString("utf8"));
  assert.equal(humanInspect.stdout.includes(0x1b), false);
  assert.equal(humanInspect.stdout.includes(Buffer.from([0xc2, 0x9b])), false);
  assert.match(humanInspect.stdout.toString("utf8"), /\\u001b\[31m/u);
  assert.match(humanInspect.stdout.toString("utf8"), /\\u009b31m/u);
  assert.match(
    humanInspect.stdout.toString("utf8"),
    new RegExp(
      `stdout:\\n      Artifact: ${attempt.output.stdout.artifactId}\\n` +
        `      Read full: omqueue output read ${attempt.output.stdout.artifactId} --raw`,
      "u",
    ),
  );
  assert.match(
    humanInspect.stdout.toString("utf8"),
    new RegExp(
      `stderr:\\n      Artifact: ${attempt.output.stderr.artifactId}\\n` +
        `      Read full: omqueue output read ${attempt.output.stderr.artifactId} --raw`,
      "u",
    ),
  );
  assert.match(humanInspect.stdout.toString("utf8"), /Attempt 1\n  ID:/u);
  assert.equal(
    humanInspect.stdout.includes(Buffer.from([0xff, 0x00, 0xfe])),
    false,
  );

  const incompatible = await runCli(
    ["output", "read", attempt.output.stdout.artifactId, "--raw", "--json"],
    installation.env,
  );
  assert.equal(incompatible.code, 2);
  assert.equal(incompatible.stdout.length, 0);
  assert.equal(
    (
      JSON.parse(incompatible.stderr.toString("utf8")) as {
        readonly error: { readonly code: string };
      }
    ).error.code,
    "CLI_USAGE_INVALID",
  );
  const rawUnknown = await runCli(
    ["output", "read", "00000000-0000-4000-8000-000000000000", "--raw"],
    installation.env,
  );
  assert.equal(rawUnknown.code, 2);
  assert.equal(rawUnknown.stdout.length, 0);
  assert.match(
    rawUnknown.stderr.toString("utf8"),
    /OUTPUT_ARTIFACT_NOT_FOUND/u,
  );
  assert.equal(
    rawUnknown.stderr.toString("utf8").includes(installation.root),
    false,
  );

  assert.equal(
    JSON.stringify(terminal).includes(installation.stateRoot),
    false,
  );
  const artifactDirectory = outputArtifactDirectory(installation.stateRoot);
  assert.equal((await lstat(artifactDirectory)).mode & 0o7777, 0o700);
  const artifactNames = await readdir(artifactDirectory);
  assert.equal(artifactNames.length, 2);
  for (const name of artifactNames) {
    const metadata = await lstat(join(artifactDirectory, name));
    assert.equal(metadata.isFile(), true);
    assert.equal(metadata.mode & 0o7777, 0o600);
  }
});

async function writeDescendantFixture(path: string): Promise<void> {
  await writeFile(
    path,
    `
      import { access, writeFile } from "node:fs/promises";
      import { spawn } from "node:child_process";
      const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
      const [mode, recordPath, releasePath] = process.argv.slice(2);
      if (mode === "descendant") {
        for (;;) {
          try { await access(releasePath); break; } catch { await delay(10); }
        }
        process.stdout.write(Buffer.from("descendant-out", "utf8"));
        process.stderr.write(Buffer.from([0x64, 0x65, 0x73, 0x63, 0xff]));
      } else {
        process.stdout.write(Buffer.from("initial-out", "utf8"));
        process.stderr.write(Buffer.from("initial-err", "utf8"));
        const descendant = spawn(
          process.execPath,
          [process.argv[1], "descendant", recordPath, releasePath],
          { env: process.env, stdio: ["ignore", "inherit", "inherit"] },
        );
        descendant.unref();
        await writeFile(recordPath, JSON.stringify({ descendantPid: descendant.pid }), "utf8");
      }
    `,
    { mode: 0o755 },
  );
  await chmod(path, 0o755);
}

test("running Output views grow and keep capturing inherited descendant streams until the Attempt process group ends", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  const fixturePath = join(installation.root, "descendant-output.mjs");
  const recordPath = join(installation.root, "descendant.json");
  const releasePath = join(installation.root, "descendant-release");
  t.after(async () => {
    await writeFile(releasePath, "release", "utf8").catch(() => undefined);
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);
  await writeDescendantFixture(fixturePath);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    ["parent", recordPath, releasePath],
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "descendant-output",
    null,
  );
  await waitUntil("descendant fixture record", async () => {
    try {
      await readFile(recordPath);
      return true;
    } catch {
      return false;
    }
  });

  let running: JobInspection | undefined;
  await waitUntil("running Output bytes", async () => {
    const inspection = await requestQueueJobInspect(
      installation.env,
      submitted.jobId,
    );
    if (
      inspection.job.state === "running" &&
      inspection.attempts[0]?.output.stdout.totalBytes ===
        Buffer.byteLength("initial-out") &&
      inspection.attempts[0]?.output.stderr.totalBytes ===
        Buffer.byteLength("initial-err")
    ) {
      running = inspection;
      return true;
    }
    return false;
  });
  assert.ok(running !== undefined);
  assert.equal(running.attempts[0]?.state, "running");
  assert.deepEqual(
    payloadBytes(
      running.attempts[0]?.output.stdout.first as LosslessOutputPayload,
    ),
    Buffer.from("initial-out"),
  );
  const runningArtifactId = running.attempts[0]?.output.stdout.artifactId;
  assert.ok(runningArtifactId !== undefined);
  const runningRead = await requestQueueOutputRead(
    installation.env,
    runningArtifactId,
  );
  assert.equal(runningRead.totalBytes, Buffer.byteLength("initial-out"));
  assert.equal(Object.hasOwn(runningRead, "terminal"), false);
  const runningRaw = await runCli(
    ["output", "read", runningArtifactId, "--raw"],
    installation.env,
  );
  assert.equal(runningRaw.code, 0, runningRaw.stderr.toString("utf8"));
  assert.deepEqual(runningRaw.stdout, Buffer.from("initial-out"));

  await writeFile(releasePath, "release", "utf8");
  const terminal = await waitForTerminal(installation.env, submitted.jobId);
  const output = terminal.attempts[0]?.output;
  assert.ok(output !== undefined);
  assert.deepEqual(
    await readAllProtocolBytes(installation.env, output.stdout.artifactId),
    Buffer.from("initial-outdescendant-out"),
  );
  assert.deepEqual(
    await readAllProtocolBytes(installation.env, output.stderr.artifactId),
    Buffer.concat([
      Buffer.from("initial-err"),
      Buffer.from([0x64, 0x65, 0x73, 0x63, 0xff]),
    ]),
  );
});

function residentKilobytes(pid: number): number {
  return Number(
    execFileSync("/bin/ps", ["-o", "rss=", "-p", String(pid)], {
      encoding: "utf8",
    }).trim(),
  );
}

async function writeBoundedMemoryFixture(path: string): Promise<void> {
  await writeFile(
    path,
    `
      import { access, writeFile } from "node:fs/promises";
      import { once } from "node:events";
      const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
      const [recordPath, releasePath, totalText] = process.argv.slice(2);
      await writeFile(recordPath, JSON.stringify({ supervisorPid: process.ppid }), "utf8");
      for (;;) {
        try { await access(releasePath); break; } catch { await delay(10); }
      }
      const chunk = Buffer.alloc(65536, 0x78);
      const chunks = Number(totalText) / chunk.length;
      for (let index = 0; index < chunks; index += 1) {
        if (!process.stdout.write(chunk)) await once(process.stdout, "drain");
        await delay(2);
      }
    `,
    { mode: 0o755 },
  );
  await chmod(path, 0o755);
}

test("production supervisor streams a large fixture with bounded resident-memory growth", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  const fixturePath = join(installation.root, "bounded-memory.mjs");
  const recordPath = join(installation.root, "bounded-memory.json");
  const releasePath = join(installation.root, "bounded-memory-release");
  const totalBytes = 64 * 1024 * 1024;
  t.after(async () => {
    await writeFile(releasePath, "release", "utf8").catch(() => undefined);
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);
  await writeBoundedMemoryFixture(fixturePath);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    [recordPath, releasePath, String(totalBytes)],
    totalBytes,
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "bounded-memory-output",
    null,
  );

  let supervisorPid = 0;
  await waitUntil("bounded-memory supervisor identity", async () => {
    try {
      const record = JSON.parse(await readFile(recordPath, "utf8")) as {
        readonly supervisorPid?: number;
      };
      supervisorPid = record.supervisorPid ?? 0;
      return supervisorPid > 0;
    } catch {
      return false;
    }
  });
  const baselineKilobytes = residentKilobytes(supervisorPid);
  let maximumKilobytes = baselineKilobytes;
  await writeFile(releasePath, "release", "utf8");

  let terminal: JobInspection | undefined;
  await waitUntil("bounded-memory Job completion", async () => {
    try {
      maximumKilobytes = Math.max(
        maximumKilobytes,
        residentKilobytes(supervisorPid),
      );
    } catch {
      // The independent supervisor may exit between samples after publishing its packet.
    }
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
  assert.equal(terminal.job.state, "succeeded");
  assert.equal(terminal.attempts[0]?.output.stdout.totalBytes, totalBytes);
  assert.equal(terminal.attempts[0]?.output.stderr.totalBytes, 0);
  assert.ok(
    maximumKilobytes - baselineKilobytes < 32 * 1024,
    `supervisor RSS grew by ${maximumKilobytes - baselineKilobytes} KiB while streaming ${totalBytes} bytes`,
  );
});

async function writeOutputFailureFixture(path: string): Promise<void> {
  await writeFile(
    path,
    `
      import { spawn } from "node:child_process";
      import { access, writeFile } from "node:fs/promises";
      const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
      const [mode, recordPath, releasePath] = process.argv.slice(2);
      process.on("SIGTERM", () => undefined);
      process.stdout.on("error", () => undefined);
      process.stderr.on("error", () => undefined);
      if (mode === "member") {
        setInterval(() => undefined, 1000);
      } else {
        const member = spawn(
          process.execPath,
          [process.argv[1], "member", recordPath, releasePath],
          { env: process.env, stdio: ["ignore", "inherit", "inherit"] },
        );
        member.unref();
        await writeFile(
          recordPath,
          JSON.stringify({ runnerPid: process.pid, memberPid: member.pid }),
          "utf8",
        );
        for (;;) {
          try { await access(releasePath); break; } catch { await delay(10); }
        }
        process.stdout.write(Buffer.alloc(64 * 1024, 0x78));
        setInterval(() => undefined, 1000);
      }
    `,
    { mode: 0o755 },
  );
  await chmod(path, 0o755);
}

async function waitForDeadWithin(
  identities: readonly ProcessIdentity[],
  timeoutMs: number,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const states = await Promise.all(
      identities.map(
        async (identity) => (await inspectProcessIdentity(identity)).state,
      ),
    );
    if (states.every((state) => state === "dead")) return;
    if (Date.now() >= deadline) {
      throw new Error(
        `Timed out waiting for processes ${identities.map(({ pid }) => pid).join(", ")} to terminate; states: ${states.join(", ")}`,
      );
    }
    await delay(20);
  }
}

function killProcessGroup(processGroupId: number | undefined): void {
  if (processGroupId === undefined) return;
  try {
    process.kill(-processGroupId, "SIGKILL");
  } catch {
    // The fixture group may already be gone.
  }
}

function killProcess(child: ChildProcess | undefined): void {
  if (
    child === undefined ||
    child.exitCode !== null ||
    child.signalCode !== null
  )
    return;
  try {
    child.kill("SIGKILL");
  } catch {
    // The production supervisor may already be gone.
  }
}

test("production supervisor terminates its Runner group after a post-spawn Output write failure", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-output-failure-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const hostConfiguration = cloneConfiguration();
  Object.assign(
    hostConfiguration.supervision as {
      cancellationGraceMs: number;
      leaseHeartbeatMs: number;
      leaseStaleAfterMs: number;
      reconciliationWindowMs: number;
    },
    {
      cancellationGraceMs: 100,
      leaseHeartbeatMs: 50,
      leaseStaleAfterMs: 100,
      reconciliationWindowMs: 100,
    },
  );
  const migration = await runQueueMigrationGate(stateRoot);
  const state = openQueueState(migration.databasePath, {
    hostConfiguration,
    hostConfigurationFile: join(root, "host.json"),
  });
  let supervisor: ChildProcess | undefined;
  let runnerProcessGroupId: number | undefined;
  t.after(async () => {
    killProcessGroup(runnerProcessGroupId);
    killProcess(supervisor);
    state.close();
    await settleAttemptTemporaryDirectories(root);
    await rm(root, { recursive: true, force: true });
  });

  const fixturePath = join(root, "output-failure-fixture.mjs");
  const recordPath = join(root, "output-failure-processes.json");
  const releasePath = join(root, "release-output");
  await writeOutputFailureFixture(fixturePath);
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [fixturePath, "runner", recordPath, releasePath],
        workingDirectory: root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 128 * 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  state.enableDefinition(definition.definitionId);
  const admission = state.triggerJob(
    definition.definitionId,
    "post-spawn-output-write-failure",
    null,
  );
  assert.equal(admission.kind, "accepted");
  assert.ok(admission.kind === "accepted");
  const claimed = state.claimNextQueuedJob();
  assert.ok(claimed !== undefined);
  const { launchPath, terminalPath } = await writeAttemptLaunch(
    stateRoot,
    { ...claimed, startFailureDiagnostic: null },
    { home: root, user: "output-failure-user", logname: "output-failure" },
  );
  const launcherPath = join(root, "limit-output-file-size.sh");
  await writeFile(
    launcherPath,
    `#!/bin/sh\ntrap '' XFSZ\nulimit -f 2\nexec "$@"\n`,
    { mode: 0o700 },
  );
  await chmod(launcherPath, 0o700);
  supervisor = spawn(
    "/bin/sh",
    [launcherPath, process.execPath, supervisorPath, launchPath],
    { detached: true, stdio: "ignore" },
  );

  let runnerPid = 0;
  let memberPid = 0;
  await waitUntil("Output-failure fixture identities", async () => {
    try {
      const record = JSON.parse(await readFile(recordPath, "utf8")) as {
        readonly runnerPid?: number;
        readonly memberPid?: number;
      };
      runnerPid = record.runnerPid ?? 0;
      memberPid = record.memberPid ?? 0;
      return runnerPid > 0 && memberPid > 0;
    } catch {
      return false;
    }
  });
  const runnerIdentity = await captureProcessIdentity(runnerPid);
  const memberIdentity = await captureProcessIdentity(memberPid);
  const runnerInspection = await inspectProcessIdentity(runnerIdentity);
  assert.equal(runnerInspection.state, "alive");
  assert.ok(runnerInspection.state === "alive");
  runnerProcessGroupId = runnerInspection.snapshot.processGroupId;

  const runtimeDirectory = attemptRuntimeDirectory(stateRoot);
  let supervisorIdentity: ProcessIdentity | undefined;
  await waitUntil("Output-failure supervisor identity", async () => {
    const record = await readAttemptSupervisorRecord(
      attemptSupervisorPath(runtimeDirectory, claimed.attemptId),
    );
    if (record === undefined) return false;
    supervisorIdentity = {
      pid: record.supervisorPid,
      startEvidence: record.supervisorStartEvidence,
    };
    return true;
  });
  assert.ok(supervisorIdentity !== undefined);

  const failureStartedAt = Date.now();
  await writeFile(releasePath, "release", "utf8");
  const terminationBoundMs = claimed.cancellationGraceMs + 2_000;
  await waitForDeadWithin(
    [supervisorIdentity, runnerIdentity, memberIdentity],
    terminationBoundMs,
  );
  assert.ok(Date.now() - failureStartedAt >= claimed.cancellationGraceMs - 25);
  await waitUntil(
    "Output-failure supervisor exit status",
    () => supervisor?.exitCode !== null && supervisor?.exitCode !== undefined,
  );
  assert.ok(supervisor !== undefined);
  assert.equal(supervisor.exitCode, 70);
  assert.equal(await readTerminalAttemptPacket(terminalPath), undefined);

  let monotonicNow = 0;
  await recoverAttemptSupervisors(
    state,
    stateRoot,
    hostConfiguration.supervision,
    {
      monotonicNow: () => monotonicNow,
      wait: async (milliseconds) => {
        monotonicNow += milliseconds;
      },
    },
  );
  const unknown = state.inspectJob(claimed.jobId);
  assert.equal(unknown.job.state, "unknown");
  assert.equal(unknown.attempts[0]?.state, "unknown");
  assert.equal(unknown.attempts[0]?.outcome?.code, "EXECUTION_OUTCOME_UNKNOWN");
  assert.equal(unknown.executionHold?.status, "active");
});
