import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { EventEmitter, once } from "node:events";
import {
  chmod,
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
import { runCli, type CliContext } from "../src/cli.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { followJobOutput } from "../src/output-follow.js";
import type { ClaimedAttempt } from "../src/definition-store.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  parseHostConfiguration,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  ensureOutputArtifactDirectory,
  outputArtifactPath,
  type LosslessOutputPayload,
} from "../src/output.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueJobCancel,
  requestQueueJobInspect,
  requestQueueJobRetry,
  requestQueueStatus,
  requestQueueTrigger,
  requestStartupRemovalCancel,
  requestStartupRemovalPreflight,
} from "../src/protocol.js";
import type {
  DurableAttempt,
  DurableJob,
  JobInspection,
} from "../src/trigger.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);
const WAIT_MS = 20_000;
const SIGNAL_READY_MESSAGE = "output-follow-signal-handler-ready";
const signalReadyImport = `data:text/javascript,${encodeURIComponent(`
const originalOnce = process.once;
process.once = function (event, listener) {
  const result = originalOnce.call(this, event, listener);
  if (event === "SIGTERM") process.send?.(${JSON.stringify(SIGNAL_READY_MESSAGE)});
  return result;
};
`)}`;

interface Installation {
  readonly root: string;
  readonly stateRoot: string;
  readonly env: NodeJS.ProcessEnv;
  readonly fixturePath: string;
  readonly fixtureRoot: string;
}

interface CommandResult {
  readonly code: number | null;
  readonly stdout: Buffer;
  readonly stderr: Buffer;
}

interface RunningDaemon {
  stop(): Promise<void>;
}

class ControlledClock {
  #utc = Date.now();
  #monotonic = 0;

  now(): Date {
    return new Date(this.#utc);
  }

  monotonicNow(): number {
    return this.#monotonic;
  }

  advance(milliseconds: number): void {
    this.#utc += milliseconds;
    this.#monotonic += milliseconds;
  }
}

function configuration(
  mutate?: (configuration: HostConfiguration) => void,
): HostConfiguration {
  const value = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (value.resources as { attemptOutputBytes: number }).attemptOutputBytes =
    2 * 1024 * 1024;
  mutate?.(value);
  return value;
}

async function createInstallation(
  mutate?: (configuration: HostConfiguration) => void,
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-output-follow-"));
  const home = join(root, "home");
  const configHome = join(root, "config");
  const stateHome = join(root, "state");
  const runtimeHome = join(root, "runtime");
  const fixtureRoot = join(root, "fixture");
  await Promise.all([
    mkdir(home, { mode: 0o700 }),
    mkdir(configHome, { mode: 0o755 }),
    mkdir(stateHome, { mode: 0o755 }),
    mkdir(runtimeHome, { mode: 0o700 }),
    mkdir(join(fixtureRoot, "started"), { recursive: true, mode: 0o700 }),
    mkdir(join(fixtureRoot, "release"), { recursive: true, mode: 0o700 }),
    mkdir(join(fixtureRoot, "counts"), { recursive: true, mode: 0o700 }),
  ]);
  await chmod(runtimeHome, 0o700);
  const env = {
    ...process.env,
    HOME: home,
    USER: "output-follow-user",
    LOGNAME: "output-follow-user",
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  await applyHostConfiguration(JSON.stringify(configuration(mutate)), env);
  const fixturePath = join(root, "output-follow-fixture.mjs");
  await writeFile(
    fixturePath,
    `import { access, readFile, writeFile } from "node:fs/promises";
import { once } from "node:events";
import { join } from "node:path";
const [root, mode] = process.argv.slice(2);
const jobId = process.env.OMQUEUE_JOB_ID;
const countPath = join(root, "counts", jobId);
let attempt = 0;
try { attempt = Number(await readFile(countPath, "utf8")); } catch {}
attempt += 1;
await writeFile(countPath, String(attempt), { mode: 0o600 });
await writeFile(join(root, "started", jobId), String(attempt), { mode: 0o600 });
if (mode === "hold") process.on("SIGTERM", () => undefined);
if (mode === "hold" || mode === "wait-fail-once") {
  for (;;) {
    try { await access(join(root, "release", jobId)); break; }
    catch { await new Promise((resolve) => setTimeout(resolve, 10)); }
  }
}
const stdout = Buffer.concat([
  Buffer.from([0x6f, 0x75, 0x74, 0x2d, 0x30 + attempt, 0x3a, 0xff, 0x00]),
  Buffer.alloc(70000 + attempt, 0x40 + attempt),
]);
const stderr = Buffer.concat([
  Buffer.from([0x65, 0x72, 0x72, 0x2d, 0x30 + attempt, 0x3a, 0xfe, 0x00]),
  Buffer.alloc(68000 + attempt, 0x50 + attempt),
]);
if (mode !== "hold") {
  if (!process.stdout.write(stdout)) await once(process.stdout, "drain");
  if (!process.stderr.write(stderr)) await once(process.stderr, "drain");
}
if (mode === "always-fail" || (mode === "fail-once" && attempt === 1) || (mode === "wait-fail-once" && attempt === 1)) {
  process.exit(17);
}
`,
    { mode: 0o700 },
  );
  await chmod(fixturePath, 0o700);
  return {
    root,
    stateRoot: join(stateHome, "omqueue"),
    env,
    fixturePath,
    fixtureRoot,
  };
}

async function startDaemon(
  installation: Installation,
  options: {
    readonly clock?: ControlledClock;
    readonly afterClaim?: (attempt: ClaimedAttempt) => Promise<void>;
  } = {},
): Promise<RunningDaemon> {
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const stopped = runForegroundDaemon({
    env: installation.env,
    ...(options.clock === undefined ? {} : { clock: options.clock }),
    ...(options.afterClaim === undefined
      ? {}
      : { attemptRunnerOptions: { afterClaim: options.afterClaim } }),
    stopSignal: controller.signal,
    onReady: () => ready(),
  });
  await Promise.race([
    readyPromise,
    stopped.then(() => {
      throw new Error("Queue daemon stopped before becoming ready");
    }),
  ]);
  return {
    async stop() {
      controller.abort();
      await stopped;
    },
  };
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function waitUntil(
  description: string,
  condition: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + WAIT_MS;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await delay(10);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function waitForState(
  installation: Installation,
  jobId: string,
  state: DurableJob["state"],
  attemptCount?: number,
): Promise<JobInspection> {
  let inspection: JobInspection | undefined;
  await waitUntil(`Job ${jobId} to become ${state}`, async () => {
    inspection = await requestQueueJobInspect(installation.env, jobId);
    return (
      inspection.job.state === state &&
      (attemptCount === undefined ||
        inspection.attempts.length === attemptCount)
    );
  });
  assert.ok(inspection !== undefined);
  return inspection;
}

async function createDefinition(
  installation: Installation,
  mode: "hold" | "fail-once" | "wait-fail-once" | "always-fail",
  maxAttempts: number,
): Promise<string> {
  const applied = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [installation.fixturePath, installation.fixtureRoot, mode],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 512 * 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, applied.definitionId);
  return applied.definitionId;
}

function startCli(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): ChildProcessWithoutNullStreams {
  return spawn(process.execPath, [cliPath, ...arguments_], {
    env,
    stdio: ["pipe", "pipe", "pipe"],
  });
}

function startSignalReadyCli(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): ChildProcessWithoutNullStreams {
  return spawn(
    process.execPath,
    ["--import", signalReadyImport, cliPath, ...arguments_],
    {
      env,
      stdio: ["pipe", "pipe", "pipe", "ipc"],
    },
  ) as ChildProcessWithoutNullStreams;
}

async function waitForSignalHandler(
  child: ChildProcessWithoutNullStreams,
): Promise<void> {
  const [message] = await once(child, "message", {
    signal: AbortSignal.timeout(WAIT_MS),
  });
  assert.equal(message, SIGNAL_READY_MESSAGE);
}

async function collectCli(
  child: ChildProcessWithoutNullStreams,
): Promise<CommandResult> {
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  child.stdout.on("data", (chunk: Buffer) => stdout.push(chunk));
  child.stderr.on("data", (chunk: Buffer) => stderr.push(chunk));
  return await new Promise((resolve, reject) => {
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

async function runCommand(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return collectCli(startCli(arguments_, env));
}

function expectedOutput(attempt: number, stream: "stdout" | "stderr"): Buffer {
  return stream === "stdout"
    ? Buffer.concat([
        Buffer.from([0x6f, 0x75, 0x74, 0x2d, 0x30 + attempt, 0x3a, 0xff, 0x00]),
        Buffer.alloc(70000 + attempt, 0x40 + attempt),
      ])
    : Buffer.concat([
        Buffer.from([0x65, 0x72, 0x72, 0x2d, 0x30 + attempt, 0x3a, 0xfe, 0x00]),
        Buffer.alloc(68000 + attempt, 0x50 + attempt),
      ]);
}

function payloadBytes(payload: LosslessOutputPayload): Buffer {
  return payload.encoding === "utf8"
    ? Buffer.from(payload.text, "utf8")
    : Buffer.from(payload.base64, "base64");
}

async function releaseJob(
  installation: Installation,
  jobId: string,
): Promise<void> {
  await writeFile(join(installation.fixtureRoot, "release", jobId), "release");
}

class ControlledWritable extends EventEmitter {
  readonly chunks: Buffer[] = [];
  #backpressured = true;

  write(chunk: string | Uint8Array): boolean {
    this.chunks.push(
      typeof chunk === "string" ? Buffer.from(chunk) : Buffer.from(chunk),
    );
    this.emit("write");
    return !this.#backpressured;
  }

  async waitForWrites(count: number): Promise<void> {
    await waitUntil(
      `${count} controlled writes`,
      () => this.chunks.length >= count,
    );
  }

  release(): void {
    if (!this.#backpressured) return;
    this.#backpressured = false;
    this.emit("drain");
  }
}

function cliContext(
  installation: Installation,
  stdout: ControlledWritable,
  stderr: ControlledWritable,
): CliContext {
  return {
    env: installation.env,
    io: { stdout, stderr },
    readDocument: readFile,
    validate: parseHostConfiguration,
    apply: applyHostConfiguration,
  };
}

test("embedded Output observations avoid process-global signal listeners", async (t) => {
  const installation = await createInstallation((value) => {
    (value.dispatcher as { capacity: number }).capacity = 1;
  });
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const blockerDefinition = await createDefinition(installation, "hold", 1);
  const blocker = await requestQueueTrigger(
    installation.env,
    blockerDefinition,
    "embedded-follow-blocker",
    null,
  );
  await waitForState(installation, blocker.jobId, "running", 1);
  const target = await requestQueueTrigger(
    installation.env,
    blockerDefinition,
    "embedded-follow-target",
    null,
  );
  const before = {
    sigint: process.listenerCount("SIGINT"),
    sigterm: process.listenerCount("SIGTERM"),
  };
  const sinks = Array.from({ length: 12 }, () => new ControlledWritable());
  const observations = sinks.map((sink) =>
    followJobOutput(
      installation.env,
      { stdout: sink, stderr: new ControlledWritable() },
      target.jobId,
      "json",
      { observeProcessSignals: false },
    ),
  );
  await delay(75);
  assert.equal(process.listenerCount("SIGINT"), before.sigint);
  assert.equal(process.listenerCount("SIGTERM"), before.sigterm);
  sinks.forEach((sink) => sink.emit("close"));
  assert.deepEqual(await Promise.all(observations), Array(12).fill(undefined));
  await releaseJob(installation, target.jobId);
  await releaseJob(installation, blocker.jobId);
  await waitForState(installation, blocker.jobId, "succeeded", 1);
  await waitForState(installation, target.jobId, "succeeded", 1);
});

test("output follow waits before claim and drains arbitrary binary automatic-Retry Output exactly", async (t) => {
  const installation = await createInstallation((value) => {
    (value.dispatcher as { capacity: number }).capacity = 1;
  });
  const clock = new ControlledClock();
  const daemon = await startDaemon(installation, { clock });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const blockerDefinition = await createDefinition(installation, "hold", 1);
  const blocker = await requestQueueTrigger(
    installation.env,
    blockerDefinition,
    "follow-preclaim-blocker",
    null,
  );
  await waitForState(installation, blocker.jobId, "running", 1);

  const targetDefinition = await createDefinition(installation, "fail-once", 2);
  const target = await requestQueueTrigger(
    installation.env,
    targetDefinition,
    "follow-preclaim-target",
    null,
  );
  assert.equal(
    (await requestQueueJobInspect(installation.env, target.jobId)).job.state,
    "queued",
  );
  const follow = startCli(
    ["output", "follow", target.jobId, "--raw"],
    installation.env,
  );
  const followed = collectCli(follow);
  await delay(100);
  assert.equal(follow.exitCode, null, "follow exited while its Job was queued");

  await releaseJob(installation, blocker.jobId);
  await waitForState(installation, target.jobId, "retry_wait", 1);
  clock.advance(5_000);
  await waitForState(installation, target.jobId, "succeeded", 2);

  const result = await followed;
  assert.equal(result.code, 0, result.stderr.toString("utf8"));
  assert.deepEqual(
    result.stdout,
    Buffer.concat([expectedOutput(1, "stdout"), expectedOutput(2, "stdout")]),
  );
  assert.deepEqual(
    result.stderr,
    Buffer.concat([expectedOutput(1, "stderr"), expectedOutput(2, "stderr")]),
  );
  assert.ok(result.stdout.length > 65_536);
  assert.ok(result.stderr.length > 65_536);
});

test("terminal JSON follow skips older Attempts and freezes before a later Manual Retry", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const daemon = await startDaemon(installation, { clock });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await createDefinition(installation, "always-fail", 2);
  const job = await requestQueueTrigger(
    installation.env,
    definitionId,
    "follow-terminal-selection",
    null,
  );
  await waitForState(installation, job.jobId, "retry_wait", 1);
  clock.advance(5_000);
  await waitForState(installation, job.jobId, "failed", 2);

  const follow = startCli(
    ["output", "follow", job.jobId, "--json"],
    installation.env,
  );
  let followStderr = Buffer.alloc(0);
  follow.stderr.on("data", (chunk: Buffer) => {
    followStderr = Buffer.concat([followStderr, chunk]);
  });
  await waitUntil(
    "backpressured terminal follow frame",
    () => follow.stdout.readableLength > 0,
  );
  await requestQueueJobRetry(
    installation.env,
    job.jobId,
    "follow-retry-after-terminal-observation",
  );

  const result = await collectCli(follow);
  const stderr = Buffer.concat([followStderr, result.stderr]);
  assert.equal(result.code, 0, stderr.toString("utf8"));
  assert.equal(stderr.length, 0);
  const frames = result.stdout
    .toString("utf8")
    .trimEnd()
    .split("\n")
    .map(
      (line) =>
        JSON.parse(line) as {
          readonly ok: boolean;
          readonly operation: string;
          readonly output: {
            readonly jobId: string;
            readonly attemptId: string;
            readonly attemptNumber: number;
            readonly artifactId: string;
            readonly stream: "stdout" | "stderr";
            readonly startByte: number;
            readonly endByte: number;
            readonly endpoint: number;
            readonly payload: LosslessOutputPayload;
          };
        },
    );
  assert.ok(frames.length >= 4);
  assert.ok(frames.every((frame) => frame.ok));
  assert.ok(frames.every((frame) => frame.operation === "output follow"));
  assert.ok(frames.every((frame) => frame.output.jobId === job.jobId));
  assert.deepEqual(
    [...new Set(frames.map((frame) => frame.output.attemptNumber))],
    [2],
  );
  for (const frame of frames) {
    assert.ok(frame.output.attemptId.length > 0);
    assert.ok(frame.output.artifactId.length > 0);
    assert.equal(
      payloadBytes(frame.output.payload).length,
      frame.output.endByte - frame.output.startByte,
    );
    assert.ok(frame.output.endByte - frame.output.startByte <= 65_536);
    assert.ok(frame.output.endpoint >= frame.output.endByte);
  }
  for (const stream of ["stdout", "stderr"] as const) {
    assert.deepEqual(
      Buffer.concat(
        frames
          .filter((frame) => frame.output.stream === stream)
          .map((frame) => payloadBytes(frame.output.payload)),
      ),
      expectedOutput(2, stream),
    );
  }

  await waitForState(installation, job.jobId, "failed", 3);
  const newInvocation = await runCommand(
    ["output", "follow", job.jobId],
    installation.env,
  );
  assert.equal(newInvocation.code, 0, newInvocation.stderr.toString("utf8"));
  const human = newInvocation.stdout.toString("utf8");
  assert.match(human, new RegExp(`Output follow: job=${job.jobId}`, "u"));
  assert.match(human, /attempt=3 attemptId=[^ ]+ artifact=[^ ]+/u);
  assert.match(human, /stream=stdout bytes=0\.\.[0-9]+ endpoint=[0-9]+/u);
  assert.doesNotMatch(human, /attempt=1 |attempt=2 /u);
  assert.match(human, /payload=\{"encoding":"base64","base64":"/u);
  assert.equal(newInvocation.stdout.includes(0xff), false);

  const incompatible = await runCommand(
    ["output", "follow", job.jobId, "--raw", "--json"],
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
});

test("raw follow honors both sink backpressure before observing a Manual Retry", async (t) => {
  const installation = await createInstallation();
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await createDefinition(
    installation,
    "wait-fail-once",
    1,
  );
  const job = await requestQueueTrigger(
    installation.env,
    definitionId,
    "follow-manual-before-terminal",
    null,
  );
  await waitForState(installation, job.jobId, "running", 1);

  const stdout = new ControlledWritable();
  const stderr = new ControlledWritable();
  const completion = runCli(
    ["output", "follow", job.jobId, "--raw"],
    cliContext(installation, stdout, stderr),
  );
  await releaseJob(installation, job.jobId);

  await stdout.waitForWrites(1);
  await waitForState(installation, job.jobId, "failed", 1);
  await delay(75);
  assert.equal(stdout.chunks.length, 1);
  assert.equal(stderr.chunks.length, 0);

  stdout.release();
  await stderr.waitForWrites(1);
  await requestQueueJobRetry(
    installation.env,
    job.jobId,
    "follow-retry-before-terminal-observation",
  );
  await delay(75);
  assert.equal(stderr.chunks.length, 1);
  stderr.release();

  assert.equal(await completion, 0);
  assert.deepEqual(
    Buffer.concat(stdout.chunks),
    Buffer.concat([expectedOutput(1, "stdout"), expectedOutput(2, "stdout")]),
  );
  assert.deepEqual(
    Buffer.concat(stderr.chunks),
    Buffer.concat([expectedOutput(1, "stderr"), expectedOutput(2, "stderr")]),
  );
  assert.ok(stdout.chunks.every((chunk) => chunk.length <= 65_536));
  assert.ok(stderr.chunks.every((chunk) => chunk.length <= 65_536));
  assert.equal(
    (await requestQueueJobInspect(installation.env, job.jobId)).job.state,
    "succeeded",
  );
});

test("follow handles Cancellation, signals, disconnected sinks, and daemon loss cleanly", async (t) => {
  const installation = await createInstallation((value) => {
    (value.supervision as { cancellationGraceMs: number }).cancellationGraceMs =
      100;
  });
  const daemon = await startDaemon(installation);
  let daemonRunning = true;
  t.after(async () => {
    if (daemonRunning) await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const status = await requestQueueStatus(installation.env);
  const paused = await requestStartupRemovalPreflight(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
  );
  assert.equal(paused.admissionPaused, true);
  const definitionId = await createDefinition(installation, "hold", 1);

  const cancelledJob = await requestQueueTrigger(
    installation.env,
    definitionId,
    "follow-no-attempt-cancel",
    null,
  );
  const cancelledFollow = startCli(
    ["output", "follow", cancelledJob.jobId, "--raw"],
    installation.env,
  );
  const cancelledResult = collectCli(cancelledFollow);
  await delay(75);
  await requestQueueJobCancel(installation.env, cancelledJob.jobId);
  const cancelled = await cancelledResult;
  assert.equal(cancelled.code, 0, cancelled.stderr.toString("utf8"));
  assert.equal(cancelled.stdout.length, 0);
  assert.equal(cancelled.stderr.length, 0);
  assert.equal(
    (await requestQueueJobInspect(installation.env, cancelledJob.jobId))
      .attempts.length,
    0,
  );

  const signalledJob = await requestQueueTrigger(
    installation.env,
    definitionId,
    "follow-signal",
    null,
  );
  const signalledFollow = startSignalReadyCli(
    ["output", "follow", signalledJob.jobId, "--raw"],
    installation.env,
  );
  const signalledResult = collectCli(signalledFollow);
  await waitForSignalHandler(signalledFollow);
  signalledFollow.kill("SIGTERM");
  const signalled = await signalledResult;
  assert.equal(signalled.code, 0, signalled.stderr.toString("utf8"));
  assert.equal(signalled.stdout.length, 0);
  assert.equal(signalled.stderr.length, 0);
  await requestQueueJobCancel(installation.env, signalledJob.jobId);
  await waitForState(installation, signalledJob.jobId, "cancelled", 0);

  await requestStartupRemovalCancel(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
  );

  const activeCancellationJob = await requestQueueTrigger(
    installation.env,
    definitionId,
    "follow-active-cancel-requested",
    null,
  );
  await waitForState(installation, activeCancellationJob.jobId, "running", 1);
  const activeCancellationFollow = startCli(
    ["output", "follow", activeCancellationJob.jobId, "--raw"],
    installation.env,
  );
  const activeCancellationResult = collectCli(activeCancellationFollow);
  const cancellation = await requestQueueJobCancel(
    installation.env,
    activeCancellationJob.jobId,
  );
  assert.equal(cancellation.job.state, "cancel_requested");
  await waitForState(installation, activeCancellationJob.jobId, "cancelled", 1);
  const activeCancelled = await activeCancellationResult;
  assert.equal(
    activeCancelled.code,
    0,
    activeCancelled.stderr.toString("utf8"),
  );
  assert.equal(activeCancelled.stdout.length, 0);
  assert.equal(activeCancelled.stderr.length, 0);

  const disconnectedDefinition = await createDefinition(
    installation,
    "always-fail",
    1,
  );
  const disconnectedJob = await requestQueueTrigger(
    installation.env,
    disconnectedDefinition,
    "follow-disconnected-sink",
    null,
  );
  await waitForState(installation, disconnectedJob.jobId, "failed", 1);
  const disconnectedFollow = startCli(
    ["output", "follow", disconnectedJob.jobId, "--json"],
    installation.env,
  );
  let disconnectedStderr = Buffer.alloc(0);
  disconnectedFollow.stderr.on("data", (chunk: Buffer) => {
    disconnectedStderr = Buffer.concat([disconnectedStderr, chunk]);
  });
  disconnectedFollow.stdout.destroy();
  const disconnectedCode = await new Promise<number | null>(
    (resolve, reject) => {
      disconnectedFollow.once("error", reject);
      disconnectedFollow.once("close", resolve);
    },
  );
  assert.equal(disconnectedCode, 0, disconnectedStderr.toString("utf8"));
  assert.equal(disconnectedStderr.length, 0);

  const rawStderrDisconnect = startCli(
    ["output", "follow", disconnectedJob.jobId, "--raw"],
    installation.env,
  );
  rawStderrDisconnect.stdout.resume();
  rawStderrDisconnect.stderr.destroy();
  const rawStderrDisconnectCode = await new Promise<number | null>(
    (resolve, reject) => {
      rawStderrDisconnect.once("error", reject);
      rawStderrDisconnect.once("close", resolve);
    },
  );
  assert.equal(rawStderrDisconnectCode, 0);

  const pausedForDaemonLoss = await requestStartupRemovalPreflight(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
  );
  assert.equal(pausedForDaemonLoss.admissionPaused, true);
  const daemonLossJob = await requestQueueTrigger(
    installation.env,
    definitionId,
    "follow-daemon-loss",
    null,
  );
  await waitForState(installation, daemonLossJob.jobId, "queued", 0);
  const daemonLossFollow = startCli(
    ["output", "follow", daemonLossJob.jobId, "--json"],
    installation.env,
  );
  const daemonLossResult = collectCli(daemonLossFollow);
  await delay(75);
  await daemon.stop();
  daemonRunning = false;
  const daemonLoss = await daemonLossResult;
  assert.equal(daemonLoss.code, 2);
  assert.match(daemonLoss.stderr.toString("utf8"), /QUEUE_DAEMON_UNAVAILABLE/u);
});

test("unknown follow drains current raw snapshots then reports stable incomplete evidence", async (t) => {
  const installation = await createInstallation((value) => {
    Object.assign(
      value.supervision as {
        leaseHeartbeatMs: number;
        leaseStaleAfterMs: number;
        reconciliationWindowMs: number;
      },
      {
        leaseHeartbeatMs: 20,
        leaseStaleAfterMs: 40,
        reconciliationWindowMs: 40,
      },
    );
  });
  const stdout = Buffer.from([0x75, 0x6e, 0x6b, 0xff, 0x00, 0x6f, 0x75, 0x74]);
  const stderr = Buffer.from([0x75, 0x6e, 0x6b, 0xfe, 0x00, 0x65, 0x72, 0x72]);
  const daemon = await startDaemon(installation, {
    afterClaim: async (attempt) => {
      await ensureOutputArtifactDirectory(installation.stateRoot);
      await Promise.all([
        writeFile(
          outputArtifactPath(
            installation.stateRoot,
            attempt.outputArtifacts.stdout,
          ),
          stdout,
          { mode: 0o600 },
        ),
        writeFile(
          outputArtifactPath(
            installation.stateRoot,
            attempt.outputArtifacts.stderr,
          ),
          stderr,
          { mode: 0o600 },
        ),
      ]);
      throw new Error("controlled claim crash before supervisor launch");
    },
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await createDefinition(installation, "hold", 1);
  const job = await requestQueueTrigger(
    installation.env,
    definitionId,
    "follow-unknown-incomplete",
    null,
  );
  const result = await runCommand(
    ["output", "follow", job.jobId, "--raw"],
    installation.env,
  );
  assert.equal(result.code, 2);
  assert.deepEqual(result.stdout, stdout);
  assert.deepEqual(result.stderr.subarray(0, stderr.length), stderr);
  const diagnostic = result.stderr.subarray(stderr.length).toString("utf8");
  assert.match(diagnostic, /^OUTPUT_FOLLOW_INCOMPLETE:/u);
  assert.match(diagnostic, new RegExp(`jobId.*${job.jobId}`, "u"));
  assert.match(diagnostic, /state.*unknown/u);
  assert.match(diagnostic, /stdoutBytes.*8/u);
  assert.match(diagnostic, /stderrBytes.*8/u);

  const unknown = await waitForState(installation, job.jobId, "unknown", 1);
  const attempt: DurableAttempt | undefined = unknown.attempts[0];
  assert.ok(attempt !== undefined);
  assert.equal(attempt.lateEvidence, undefined);
});
