import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import type {
  AttemptOutcomeCode,
  TerminalAttemptPacket,
} from "../src/attempt-protocol.js";
import { runForegroundDaemon } from "../src/daemon.js";
import {
  openQueueState,
  type ClaimedAttempt,
  type QueueClock,
  type QueueState,
} from "../src/definition-store.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  ensureOutputArtifactDirectory,
  outputArtifactPath,
} from "../src/output.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobInspect,
  requestQueueTrigger,
} from "../src/protocol.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";
import type { DurableJob, JobInspection } from "../src/trigger.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);
const WAIT_MS = 10_000;

class ControlledClock implements QueueClock {
  #utc: number;
  #monotonic = 0;

  constructor(instant = "2035-01-01T00:00:00.000Z") {
    this.#utc = Date.parse(instant);
  }

  now(): Date {
    return new Date(this.#utc);
  }

  monotonicNow(): number {
    return this.#monotonic;
  }

  advanceUtc(milliseconds: number): void {
    this.#utc += milliseconds;
  }

  advanceMonotonic(milliseconds: number): void {
    this.#monotonic += milliseconds;
  }

  advance(milliseconds: number): void {
    this.advanceUtc(milliseconds);
    this.advanceMonotonic(milliseconds);
  }
}

interface DomainFixture {
  readonly root: string;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly configuration: HostConfiguration;
  clock: ControlledClock;
  state: QueueState;
}

function configuration(capacity = 20): HostConfiguration {
  const value = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (value.dispatcher as { capacity: number }).capacity = capacity;
  return value;
}

async function createDomain(
  clock = new ControlledClock(),
  capacity = 20,
): Promise<DomainFixture> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-retry-domain-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const migration = await runQueueMigrationGate(stateRoot);
  const hostConfiguration = configuration(capacity);
  const state = openQueueState(
    migration.databasePath,
    {
      hostConfiguration,
      hostConfigurationFile: join(root, "host.json"),
    },
    { clock },
  );
  await ensureOutputArtifactDirectory(stateRoot);
  return {
    root,
    stateRoot,
    databasePath: migration.databasePath,
    configuration: hostConfiguration,
    clock,
    state,
  };
}

function applyDefinition(
  fixture: DomainFixture,
  maxAttempts: number,
  executionTimeoutMs?: number,
): string {
  const definition = fixture.state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: fixture.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 8,
        resultArtifactBytes: 8,
      },
      retryPolicy: { maxAttempts },
      ...(executionTimeoutMs === undefined ? {} : { executionTimeoutMs }),
    }),
  );
  fixture.state.enableDefinition(definition.definitionId);
  return definition.definitionId;
}

function submit(
  fixture: DomainFixture,
  definitionId: string,
  key: string = crypto.randomUUID(),
): DurableJob {
  const admitted = fixture.state.triggerJob(definitionId, key, null);
  assert.equal(admitted.kind, "accepted");
  assert.ok(admitted.kind === "accepted");
  return admitted.job;
}

interface FinalizeOptions {
  readonly outcomeCode?: AttemptOutcomeCode;
  readonly exitCode?: number | null;
  readonly exitSignal?: string | null;
  readonly stdoutBytes?: number;
  readonly cancellation?: TerminalAttemptPacket["cancellation"];
  readonly executionTimeout?: TerminalAttemptPacket["executionTimeout"];
}

async function finalize(
  fixture: DomainFixture,
  claimed: ClaimedAttempt,
  options: FinalizeOptions = {},
): Promise<TerminalAttemptPacket> {
  const outcomeCode = options.outcomeCode ?? "COMMAND_EXITED_NONZERO";
  const stdoutBytes = options.stdoutBytes ?? 0;
  await Promise.all([
    writeFile(
      outputArtifactPath(fixture.stateRoot, claimed.outputArtifacts.stdout),
      Buffer.alloc(stdoutBytes, 0x78),
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(fixture.stateRoot, claimed.outputArtifacts.stderr),
      Buffer.alloc(0),
      { mode: 0o600 },
    ),
  ]);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: fixture.clock.now().toISOString(),
    outcomeCode,
    exitCode:
      options.exitCode === undefined
        ? outcomeCode === "COMMAND_EXITED_NONZERO"
          ? 7
          : outcomeCode === "COMMAND_SUCCEEDED"
            ? 0
            : null
        : options.exitCode,
    exitSignal:
      options.exitSignal === undefined
        ? outcomeCode === "COMMAND_TERMINATED_BY_SIGNAL"
          ? "SIGTERM"
          : null
        : options.exitSignal,
    diagnostic: `Deterministic ${outcomeCode} fixture outcome.`,
    output: {
      stdout: {
        artifactId: claimed.outputArtifacts.stdout,
        totalBytes: stdoutBytes,
      },
      stderr: {
        artifactId: claimed.outputArtifacts.stderr,
        totalBytes: 0,
      },
    },
    result: null,
    ...(options.cancellation === undefined
      ? {}
      : { cancellation: options.cancellation }),
    ...(options.executionTimeout === undefined
      ? {}
      : { executionTimeout: options.executionTimeout }),
  };
  assert.equal(fixture.state.finalizeAttempt(packet), "finalized");
  assert.equal(fixture.state.finalizeAttempt(packet), "already-finalized");
  return packet;
}

async function waitUntil(
  description: string,
  condition: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + WAIT_MS;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

test("automatic Retry uses immutable Attempts and deterministic monotonic exponential backoff until Dead Letter", async (t) => {
  const fixture = await createDomain();
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });

  const defaultDefinition = applyDefinition(fixture, 1);
  const defaultJob = submit(fixture, defaultDefinition, "default-dead-letter");
  const defaultAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(defaultAttempt !== undefined);
  await finalize(fixture, defaultAttempt);
  const defaultInspection = fixture.state.inspectJob(defaultJob.jobId);
  assert.equal(defaultInspection.job.state, "failed");
  assert.equal(defaultInspection.deadLetter, true);
  assert.equal(defaultInspection.automaticRetries.length, 0);
  assert.equal(fixture.state.claimNextQueuedJob(), undefined);

  const retryDefinition = applyDefinition(fixture, 9);
  const retryJob = submit(fixture, retryDefinition, "exponential-retry");
  const expectedDelays = [
    5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
  ];

  for (let attemptNumber = 1; attemptNumber <= 9; attemptNumber += 1) {
    const claimed = fixture.state.claimNextQueuedJob();
    assert.ok(
      claimed !== undefined,
      `Attempt ${attemptNumber} was not eligible`,
    );
    await finalize(fixture, claimed);
    const inspection = fixture.state.inspectJob(retryJob.jobId);
    assert.equal(inspection.attempts.length, attemptNumber);
    assert.deepEqual(
      inspection.attempts.map((attempt) => attempt.attemptNumber),
      Array.from({ length: attemptNumber }, (_, index) => index + 1),
    );
    assert.ok(
      inspection.attempts.every(
        (attempt) => attempt.outcome?.code === "COMMAND_EXITED_NONZERO",
      ),
    );

    if (attemptNumber === 9) {
      assert.equal(inspection.job.state, "failed");
      assert.equal(inspection.deadLetter, true);
      assert.equal(inspection.automaticRetries.length, 8);
      break;
    }

    const retry = inspection.automaticRetries.at(-1);
    const expectedDelay = expectedDelays[attemptNumber - 1];
    assert.ok(retry !== undefined && expectedDelay !== undefined);
    assert.equal(inspection.job.state, "retry_wait");
    assert.equal(inspection.deadLetter, false);
    assert.equal(retry.failedAttemptNumber, attemptNumber);
    assert.equal(retry.nextAttemptNumber, attemptNumber + 1);
    assert.equal(retry.delayMs, expectedDelay);
    assert.equal(
      retry.eligibleAt,
      new Date(fixture.clock.now().getTime() + expectedDelay).toISOString(),
    );
    assert.equal(retry.claimedAt, null);
    assert.equal(fixture.state.claimNextQueuedJob(), undefined);

    if (attemptNumber === 1) {
      fixture.clock.advanceUtc(24 * 60 * 60 * 1_000);
      assert.equal(
        fixture.state.claimNextQueuedJob(),
        undefined,
        "live UTC movement must not expire monotonic Retry wait",
      );
    }
    fixture.clock.advanceMonotonic(expectedDelay);
  }

  const events = fixture.state
    .catchUpEvents(200)
    .events.filter((event) => event.jobId === retryJob.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_RETRY_SCHEDULED").length,
    8,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_FAILED").length,
    1,
  );
});

test("daemon restart reconstructs remaining Retry wait from UTC evidence and immediately admits elapsed waits", async (t) => {
  const clock = new ControlledClock("2035-02-01T00:00:00.000Z");
  const fixture = await createDomain(clock);
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });

  const definitionId = applyDefinition(fixture, 2);
  const remainingJob = submit(fixture, definitionId, "restart-remaining");
  const first = fixture.state.claimNextQueuedJob();
  assert.ok(first !== undefined);
  await finalize(fixture, first);
  fixture.clock.advance(2_000);
  fixture.state.close();

  const remainingClock = new ControlledClock(fixture.clock.now().toISOString());
  fixture.clock = remainingClock;
  fixture.state = openQueueState(
    fixture.databasePath,
    {
      hostConfiguration: fixture.configuration,
      hostConfigurationFile: join(fixture.root, "host.json"),
    },
    { clock: remainingClock },
  );
  remainingClock.advanceUtc(24 * 60 * 60 * 1_000);
  remainingClock.advanceMonotonic(2_999);
  assert.equal(fixture.state.claimNextQueuedJob(), undefined);
  remainingClock.advanceMonotonic(1);
  const remainingRetry = fixture.state.claimNextQueuedJob();
  assert.ok(remainingRetry !== undefined);
  await finalize(fixture, remainingRetry, { outcomeCode: "COMMAND_SUCCEEDED" });
  assert.equal(
    fixture.state.inspectJob(remainingJob.jobId).job.state,
    "succeeded",
  );

  const elapsedDefinition = applyDefinition(fixture, 2);
  const elapsedJob = submit(fixture, elapsedDefinition, "restart-elapsed");
  const elapsedFirst = fixture.state.claimNextQueuedJob();
  assert.ok(elapsedFirst !== undefined);
  await finalize(fixture, elapsedFirst);
  fixture.state.close();

  const elapsedClock = new ControlledClock(fixture.clock.now().toISOString());
  elapsedClock.advanceUtc(5_001);
  fixture.clock = elapsedClock;
  fixture.state = openQueueState(
    fixture.databasePath,
    {
      hostConfiguration: fixture.configuration,
      hostConfigurationFile: join(fixture.root, "host.json"),
    },
    { clock: elapsedClock },
  );
  const elapsedRetry = fixture.state.claimNextQueuedJob();
  assert.ok(elapsedRetry !== undefined);
  assert.equal(elapsedRetry.jobId, elapsedJob.jobId);
  await finalize(fixture, elapsedRetry, { outcomeCode: "COMMAND_SUCCEEDED" });
  assert.equal(
    fixture.state.inspectJob(elapsedJob.jobId).job.state,
    "succeeded",
  );
});

test("automatic Retry classification includes ordinary failures and confirmed timeout but excludes non-ordinary outcomes", async (t) => {
  const fixture = await createDomain();
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture, 3);

  for (const scenario of [
    { code: "COMMAND_START_FAILED" as const },
    { code: "OUTPUT_LIMIT_EXCEEDED" as const, stdoutBytes: 8 },
    { code: "RESULT_LIMIT_EXCEEDED" as const },
    { code: "RESULT_PUBLICATION_INVALID" as const },
  ]) {
    const job = submit(fixture, definitionId, `excluded-${scenario.code}`);
    const claimed = fixture.state.claimNextQueuedJob();
    assert.ok(claimed !== undefined);
    await finalize(fixture, claimed, {
      outcomeCode: scenario.code,
      ...(scenario.stdoutBytes === undefined
        ? {}
        : { stdoutBytes: scenario.stdoutBytes }),
      exitCode: null,
      exitSignal: null,
    });
    const inspection = fixture.state.inspectJob(job.jobId);
    assert.equal(inspection.job.state, "failed");
    assert.equal(inspection.deadLetter, true);
    assert.equal(inspection.automaticRetries.length, 0);
  }

  const cancelledJob = submit(fixture, definitionId, "excluded-cancellation");
  const cancelledAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(cancelledAttempt !== undefined);
  const cancellation = fixture.state.requestCancellation(cancelledJob.jobId);
  await finalize(fixture, cancelledAttempt, {
    outcomeCode: "COMMAND_TERMINATED_BY_SIGNAL",
    exitSignal: "SIGTERM",
    cancellation: {
      requestId: cancellation.cancellation.requestId,
      status: "cancelled",
      signalDeliveredAt: fixture.clock.now().toISOString(),
    },
  });
  const cancelled = fixture.state.inspectJob(cancelledJob.jobId);
  assert.equal(cancelled.job.state, "cancelled");
  assert.equal(cancelled.automaticRetries.length, 0);

  const unknownJob = submit(fixture, definitionId, "excluded-unknown");
  const unknownAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(unknownAttempt !== undefined);
  assert.equal(
    fixture.state.reconcileAttemptUnknown(
      unknownAttempt.attemptId,
      unknownAttempt.ownershipFence,
    ),
    true,
  );
  const unknown = fixture.state.inspectJob(unknownJob.jobId);
  assert.equal(unknown.job.state, "unknown");
  assert.equal(unknown.automaticRetries.length, 0);

  const ordinaryJob = submit(fixture, definitionId, "included-signal");
  const ordinaryAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(ordinaryAttempt !== undefined);
  await finalize(fixture, ordinaryAttempt, {
    outcomeCode: "COMMAND_TERMINATED_BY_SIGNAL",
    exitSignal: "SIGUSR1",
  });
  assert.equal(
    fixture.state.inspectJob(ordinaryJob.jobId).job.state,
    "retry_wait",
  );
  fixture.clock.advanceMonotonic(5_000);
  const ordinaryRetry = fixture.state.claimNextQueuedJob();
  assert.ok(ordinaryRetry !== undefined);
  assert.equal(ordinaryRetry.jobId, ordinaryJob.jobId);
  await finalize(fixture, ordinaryRetry, { outcomeCode: "COMMAND_SUCCEEDED" });

  const timeoutDefinition = applyDefinition(fixture, 2, 1_000);
  const timeoutJob = submit(fixture, timeoutDefinition, "included-timeout");
  const timeoutAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(timeoutAttempt !== undefined);
  assert.equal(
    fixture.state.requestExecutionTimeout(
      timeoutAttempt.attemptId,
      timeoutAttempt.ownershipFence,
    ),
    true,
  );
  const requested = fixture.state.inspectJob(timeoutJob.jobId).executionTimeout;
  assert.ok(requested !== null && requested.requestedAt !== null);
  await finalize(fixture, timeoutAttempt, {
    outcomeCode: "COMMAND_TERMINATED_BY_SIGNAL",
    exitSignal: "SIGTERM",
    executionTimeout: {
      requestId: requested.requestId,
      status: "timed_out",
      signalDeliveredAt: fixture.clock.now().toISOString(),
    },
  });
  const timedOut = fixture.state.inspectJob(timeoutJob.jobId);
  assert.equal(timedOut.job.state, "retry_wait");
  assert.equal(timedOut.attempts[0]?.state, "timed_out");
  assert.equal(timedOut.attempts[0]?.outcome?.code, "EXECUTION_TIMED_OUT");
  assert.equal(timedOut.executionTimeout?.automaticRetryEligible, true);
  assert.equal(timedOut.automaticRetries[0]?.delayMs, 5_000);

  fixture.clock.advanceUtc(-60_000);
  fixture.clock.advanceMonotonic(5_000);
  const timeoutRetry = fixture.state.claimNextQueuedJob();
  assert.ok(timeoutRetry !== undefined);
  assert.equal(timeoutRetry.jobId, timeoutJob.jobId);
  const retriedInspection = fixture.state.inspectJob(timeoutJob.jobId);
  assert.equal(
    retriedInspection.executionTimeout?.attemptId,
    timeoutRetry.attemptId,
  );
  assert.equal(retriedInspection.executionTimeout?.status, "pending");
  assert.equal(
    retriedInspection.executionTimeout?.startedAt,
    fixture.clock.now().toISOString(),
  );
  await finalize(fixture, timeoutRetry, { outcomeCode: "COMMAND_SUCCEEDED" });
  const succeededRetry = fixture.state.inspectJob(timeoutJob.jobId);
  assert.equal(succeededRetry.job.state, "succeeded");
  assert.equal(
    succeededRetry.executionTimeout?.attemptId,
    timeoutRetry.attemptId,
  );
  assert.equal(succeededRetry.executionTimeout?.status, "not_reached");
});

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly fixturePath: string;
}

async function createInstallation(): Promise<Installation> {
  // Keep the Unix-socket path below macOS's short sockaddr_un limit.
  const root = await mkdtemp("/tmp/omqueue-retry-");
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
    mkdir(fixtureRoot, { mode: 0o700 }),
  ]);
  await chmod(runtimeHome, 0o700);
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  await applyHostConfiguration(JSON.stringify(configuration(1)), env);
  const fixturePath = join(root, "retry-command.mjs");
  await writeFile(
    fixturePath,
    `import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
const [root, mode] = process.argv.slice(2);
const jobId = process.env.OMQUEUE_JOB_ID;
const path = join(root, jobId + ".count");
let count = 0;
try { count = Number(await readFile(path, "utf8")); } catch {}
count += 1;
await writeFile(path, String(count), "utf8");
if (mode === "always-fail" || count === 1) process.exit(17);
`,
    { mode: 0o600 },
  );
  return { root, env, fixturePath };
}

async function applyProtocolDefinition(
  installation: Installation,
  maxAttempts: number,
  mode: "fail-once" | "always-fail",
): Promise<string> {
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [
          installation.fixturePath,
          join(installation.root, "fixture"),
          mode,
        ],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  return definition.definitionId;
}

async function waitForJobState(
  installation: Installation,
  jobId: string,
  state: DurableJob["state"],
): Promise<JobInspection> {
  let inspection: JobInspection | undefined;
  await waitUntil(`Job ${jobId} ${state}`, async () => {
    inspection = await requestQueueJobInspect(installation.env, jobId);
    return inspection.job.state === state;
  });
  return inspection as JobInspection;
}

async function runCli(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<{
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}> {
  const child = spawn(process.execPath, [cliPath, ...arguments_], {
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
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

test("production Queue protocol and CLI expose Retry wait, immutable history, events, and Dead Letter", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date().toISOString());
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: () => ready(),
  });
  await Promise.race([
    readyPromise,
    daemon.then(() => {
      throw new Error("Queue daemon stopped before becoming ready");
    }),
  ]);
  t.after(async () => {
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const retryDefinition = await applyProtocolDefinition(
    installation,
    2,
    "fail-once",
  );
  const retryJob = await requestQueueTrigger(
    installation.env,
    retryDefinition,
    "protocol-retry",
    null,
  );
  const waiting = await waitForJobState(
    installation,
    retryJob.jobId,
    "retry_wait",
  );
  assert.equal(waiting.deadLetter, false);
  assert.equal(waiting.attempts.length, 1);
  assert.equal(waiting.automaticRetries[0]?.delayMs, 5_000);
  assert.equal(waiting.automaticRetries[0]?.claimedAt, null);

  clock.advanceUtc(24 * 60 * 60 * 1_000);
  await new Promise((resolve) => setTimeout(resolve, 200));
  assert.equal(
    (await requestQueueJobInspect(installation.env, retryJob.jobId)).job.state,
    "retry_wait",
  );
  clock.advanceMonotonic(5_000);
  const succeeded = await waitForJobState(
    installation,
    retryJob.jobId,
    "succeeded",
  );
  assert.deepEqual(
    succeeded.attempts.map((attempt) => [
      attempt.attemptNumber,
      attempt.outcome?.code,
    ]),
    [
      [1, "COMMAND_EXITED_NONZERO"],
      [2, "COMMAND_SUCCEEDED"],
    ],
  );
  assert.ok(succeeded.automaticRetries[0]?.claimedAt !== null);

  const retryCli = await runCli(
    ["job", "inspect", retryJob.jobId],
    installation.env,
  );
  assert.equal(retryCli.code, 0, retryCli.stderr);
  assert.match(retryCli.stdout, /Dead Letter: no/u);
  assert.match(retryCli.stdout, /Automatic Retry\n/u);
  assert.match(retryCli.stdout, /Delay: 5000 ms/u);

  const deadDefinition = await applyProtocolDefinition(
    installation,
    1,
    "always-fail",
  );
  const deadJob = await requestQueueTrigger(
    installation.env,
    deadDefinition,
    "protocol-dead-letter",
    null,
  );
  const dead = await waitForJobState(installation, deadJob.jobId, "failed");
  assert.equal(dead.deadLetter, true);
  assert.equal(dead.automaticRetries.length, 0);
  const deadCli = await runCli(
    ["job", "inspect", deadJob.jobId],
    installation.env,
  );
  assert.equal(deadCli.code, 0, deadCli.stderr);
  assert.match(deadCli.stdout, /Dead Letter: yes/u);

  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === retryJob.jobId &&
        event.eventCode === "JOB_RETRY_SCHEDULED",
    ).length,
    1,
  );
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === retryJob.jobId && event.eventCode === "JOB_FAILED",
    ).length,
    0,
  );
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === deadJob.jobId && event.eventCode === "JOB_FAILED",
    ).length,
    1,
  );
});
