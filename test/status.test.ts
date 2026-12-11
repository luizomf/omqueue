import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { lstatSync } from "node:fs";
import { createServer } from "node:net";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import type { TerminalAttemptPacket } from "../src/attempt-protocol.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { QueueDiagnosticError } from "../src/diagnostic.js";
import {
  openQueueState,
  type ClaimedAttempt,
  type QueueState,
} from "../src/definition-store.js";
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
  requestQueueJobInspect,
  requestQueueScheduleApply,
  requestQueueScheduleEnable,
  requestQueueScheduleInspect,
  requestQueueStatus,
  requestQueueTrigger,
  requestStartupRemovalCancel,
  requestStartupRemovalPreflight,
  requestStartupStopPreflight,
} from "../src/protocol.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly configuration: HostConfiguration;
}

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

class ControlledClock {
  private instant: Date;
  private monotonic = 0;

  constructor(instant: string) {
    this.instant = new Date(instant);
  }

  now(): Date {
    return new Date(this.instant);
  }

  monotonicNow(): number {
    return this.monotonic;
  }

  advance(milliseconds: number): void {
    this.instant = new Date(this.instant.getTime() + milliseconds);
    this.monotonic += milliseconds;
  }

  set(instant: string): void {
    this.instant = new Date(instant);
  }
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

async function runCommandWithClosedStdout(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<Pick<CommandResult, "code" | "stderr">> {
  return await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolve({ code, stderr }));
    child.stdout.destroy();
  });
}

async function createInstallation(
  mutate?: (configuration: HostConfiguration) => void,
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-status-"));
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
  const configuration = structuredClone(DEFAULT_HOST_CONFIGURATION);
  mutate?.(configuration);
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  await applyHostConfiguration(JSON.stringify(configuration), env);
  const stateRoot = join(stateHome, "omqueue");
  return {
    root,
    env,
    stateRoot,
    databasePath: join(stateRoot, "queue.sqlite3"),
    configuration,
  };
}

async function startDaemon(
  installation: Installation,
  options: Omit<
    Parameters<typeof runForegroundDaemon>[0],
    "env" | "stopSignal" | "onReady"
  > = {},
): Promise<{ readonly stop: () => Promise<void> }> {
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const stopped = runForegroundDaemon({
    ...options,
    env: installation.env,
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
    stop: async () => {
      controller.abort();
      await stopped;
    },
  };
}

async function waitForCondition(
  condition: () => boolean | Promise<boolean>,
  failureMessage: string,
): Promise<void> {
  const deadline = Date.now() + 3_000;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(failureMessage);
}

function definition(maxAttempts: number, root: string) {
  return parseDefinitionApplyPayload({
    command: {
      executable: process.execPath,
      arguments: ["-e", "process.exit(0)"],
      workingDirectory: root,
    },
    triggerInputSchema: true,
    resourceLimits: {
      triggerInputBytes: 1024,
      attemptOutputBytes: 1024,
      resultArtifactBytes: 1024,
    },
    retryPolicy: { maxAttempts },
  });
}

async function prepareClaimOutput(
  stateRoot: string,
  claim: ClaimedAttempt,
): Promise<void> {
  await ensureOutputArtifactDirectory(stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claim.outputArtifacts.stdout),
      Buffer.alloc(0),
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(stateRoot, claim.outputArtifacts.stderr),
      Buffer.alloc(0),
      { mode: 0o600 },
    ),
  ]);
}

async function finalize(
  stateRoot: string,
  state: ReturnType<typeof openQueueState>,
  claim: ClaimedAttempt,
  clock: ControlledClock,
  outcome: "success" | "failure",
): Promise<void> {
  await prepareClaimOutput(stateRoot, claim);
  clock.advance(1_000);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claim.attemptId,
    jobId: claim.jobId,
    ownershipFence: claim.ownershipFence,
    finishedAt: clock.now().toISOString(),
    outcomeCode:
      outcome === "success" ? "COMMAND_SUCCEEDED" : "COMMAND_EXITED_NONZERO",
    exitCode: outcome === "success" ? 0 : 7,
    exitSignal: null,
    diagnostic:
      outcome === "success"
        ? "Command exited successfully."
        : "Command exited with status 7.",
    output: {
      stdout: { artifactId: claim.outputArtifacts.stdout, totalBytes: 0 },
      stderr: { artifactId: claim.outputArtifacts.stderr, totalBytes: 0 },
    },
    result: null,
  };
  assert.equal(state.finalizeAttempt(packet), "finalized");
}

async function seedEveryJobState(
  installation: Installation,
  clock: ControlledClock,
): Promise<Readonly<Record<string, string>>> {
  const migration = await runQueueMigrationGate(installation.stateRoot);
  const state = openQueueState(
    migration.databasePath,
    {
      hostConfiguration: installation.configuration,
      hostConfigurationFile: join(
        installation.root,
        "config",
        "omqueue",
        "config.json",
      ),
    },
    { clock },
  );
  try {
    const ordinary = state.applyDefinition(definition(1, installation.root));
    state.enableDefinition(ordinary.definitionId);
    const retrying = state.applyDefinition(definition(2, installation.root));
    state.enableDefinition(retrying.definitionId);
    state.applyDefinition(
      parseDefinitionApplyPayload({
        ...definition(1, installation.root),
        command: {
          executable: "@missing/executable",
          arguments: [],
          workingDirectory: "@missing/work",
        },
      }),
    );

    const submit = (key: string, definitionId = ordinary.definitionId) => {
      const admitted = state.triggerJob(definitionId, key, null);
      assert.equal(admitted.kind, "accepted");
      assert.ok(admitted.kind === "accepted");
      return admitted.job;
    };
    const claim = (): ClaimedAttempt => {
      const claimed = state.claimNextQueuedJob();
      assert.ok(claimed !== undefined);
      return claimed;
    };

    const succeeded = submit("status-succeeded");
    await finalize(installation.stateRoot, state, claim(), clock, "success");
    const failed = submit("status-failed");
    await finalize(installation.stateRoot, state, claim(), clock, "failure");
    const retryWait = submit("status-retry-wait", retrying.definitionId);
    await finalize(installation.stateRoot, state, claim(), clock, "failure");
    const unknown = submit("status-unknown");
    const unknownClaim = claim();
    assert.equal(
      state.reconcileAttemptUnknown(
        unknownClaim.attemptId,
        unknownClaim.ownershipFence,
      ),
      true,
    );
    const cancelRequested = submit("status-cancel-requested");
    claim();
    assert.equal(
      state.requestCancellation(cancelRequested.jobId).changed,
      true,
    );
    const running = submit("status-running");
    claim();
    const cancelled = submit("status-cancelled");
    assert.equal(state.requestCancellation(cancelled.jobId).changed, true);
    const queued = submit("status-queued");

    return {
      queued: queued.jobId,
      running: running.jobId,
      retry_wait: retryWait.jobId,
      succeeded: succeeded.jobId,
      failed: failed.jobId,
      cancel_requested: cancelRequested.jobId,
      cancelled: cancelled.jobId,
      unknown: unknown.jobId,
    };
  } finally {
    state.close();
  }
}

test("startup removal blocker inspection returns every active Attempt and Job through the production Queue protocol", async (t) => {
  const installation = await createInstallation((configuration) => {
    (configuration.dispatcher as { capacity: number }).capacity = 3;
  });
  const clock = new ControlledClock("2026-08-01T00:00:00.000Z");
  const jobs = await seedEveryJobState(installation, clock);
  const daemon = await startDaemon(installation, {
    recoverAttempts: async () => undefined,
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const status = await requestQueueStatus(installation.env);
  const firstBlockers = await requestStartupRemovalPreflight(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
    1,
  );
  assert.equal(firstBlockers.activeAttemptCount, 2);
  assert.equal(firstBlockers.activeAttempts.length, 1);
  assert.equal(firstBlockers.hasMore, true);
  assert.ok(firstBlockers.nextCursor !== undefined);
  const secondBlockers = await requestStartupRemovalPreflight(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
    1,
    firstBlockers.nextCursor,
  );
  assert.equal(secondBlockers.activeAttemptCount, 2);
  assert.equal(secondBlockers.activeAttempts.length, 1);
  assert.equal(secondBlockers.hasMore, false);
  const running = await requestQueueJobInspect(
    installation.env,
    jobs.running as string,
  );
  const cancelRequested = await requestQueueJobInspect(
    installation.env,
    jobs.cancel_requested as string,
  );
  const stopBlockers = await requestStartupStopPreflight(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
    10,
  );
  assert.equal(stopBlockers.activeAttemptCount, 2);
  assert.equal(stopBlockers.executionHoldCount, 1);
  assert.equal(stopBlockers.blockerCount, 3);
  assert.deepEqual(stopBlockers.blockers?.map(({ kind }) => kind).sort(), [
    "active_attempt",
    "active_attempt",
    "execution_hold",
  ]);
  assert.equal(stopBlockers.admissionPaused, false);

  assert.deepEqual(
    [...firstBlockers.activeAttempts, ...secondBlockers.activeAttempts].sort(
      (left, right) => left.attemptId.localeCompare(right.attemptId),
    ),
    [
      {
        attemptId: cancelRequested.attempts[0]?.attemptId as string,
        jobId: jobs.cancel_requested,
      },
      {
        attemptId: running.attempts[0]?.attemptId as string,
        jobId: jobs.running,
      },
    ].sort((left, right) => left.attemptId.localeCompare(right.attemptId)),
  );
});

test("successful startup removal preflight pauses new Attempt admission before service stop", async (t) => {
  const installation = await createInstallation();
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const applied = await requestQueueDefinitionApply(
    installation.env,
    definition(1, installation.root),
  );
  await requestQueueDefinitionEnable(installation.env, applied.definitionId);

  const status = await requestQueueStatus(installation.env);
  assert.deepEqual(
    await requestStartupRemovalPreflight(
      installation.env,
      status.daemon.ownerId,
      status.daemon.pid,
    ),
    {
      activeAttemptCount: 0,
      limit: 50,
      activeAttempts: [],
      admissionPaused: true,
      hasMore: false,
    },
  );
  const job = await requestQueueTrigger(
    installation.env,
    applied.definitionId,
    "removal-preflight-admission-pause",
    null,
  );
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.equal(
    (await requestQueueJobInspect(installation.env, job.jobId)).job.state,
    "queued",
  );
  assert.deepEqual(
    await requestStartupRemovalCancel(
      installation.env,
      status.daemon.ownerId,
      status.daemon.pid,
    ),
    { admissionPaused: false },
  );
});

test("startup removal preparation binds daemon ownership and automatically resumes abandoned admission pauses", async (t) => {
  const installation = await createInstallation();
  const daemon = await startDaemon(installation, {
    startupRemovalPauseMs: 20,
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const applied = await requestQueueDefinitionApply(
    installation.env,
    definition(1, installation.root),
  );
  await requestQueueDefinitionEnable(installation.env, applied.definitionId);
  const status = await requestQueueStatus(installation.env);

  await assert.rejects(
    requestStartupRemovalPreflight(
      installation.env,
      "replaced-owner",
      status.daemon.pid,
    ),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_DAEMON_CHANGED");
      return true;
    },
  );
  const unaffected = await requestQueueTrigger(
    installation.env,
    applied.definitionId,
    "removal-owner-mismatch",
    null,
  );
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (
      (await requestQueueJobInspect(installation.env, unaffected.jobId)).job
        .state !== "queued"
    ) {
      break;
    }
    if (attempt === 99) throw new Error("owner mismatch paused admission");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }

  while (
    (await requestQueueJobInspect(installation.env, unaffected.jobId)).job
      .state === "running"
  ) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  await requestStartupRemovalPreflight(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
  );
  const resumed = await requestQueueTrigger(
    installation.env,
    applied.definitionId,
    "abandoned-removal-preparation",
    null,
  );
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.notEqual(
    (await requestQueueJobInspect(installation.env, resumed.jobId)).job.state,
    "queued",
  );
  for (let attempt = 0; attempt < 100; attempt += 1) {
    const state = (
      await requestQueueJobInspect(installation.env, resumed.jobId)
    ).job.state;
    if (state !== "queued" && state !== "running") break;
    if (attempt === 99) throw new Error("resumed Job did not become terminal");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
});

test("successful same-minute Scheduler heartbeats account once and stay healthy", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2032-01-01T00:00:00.000Z");
  let accountingCalls = 0;
  const daemon = await startDaemon(installation, {
    clock,
    schedulerTick: (state) => {
      accountingCalls += 1;
      state.accountDueSchedules();
    },
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  assert.equal(accountingCalls, 1);
  clock.advance(15_000);
  await waitForCondition(async () => {
    const status = await requestQueueStatus(installation.env);
    return status.scheduler.heartbeatAt === "2032-01-01T00:00:15.000Z";
  }, "same-minute Scheduler heartbeat did not refresh");

  const status = await requestQueueStatus(installation.env);
  assert.equal(accountingCalls, 1);
  assert.equal(status.scheduler.health, "healthy");
  assert.equal(status.scheduler.heartbeatAt, "2032-01-01T00:00:15.000Z");
  assert.equal(status.scheduler.intervalMs, 1_000);
  assert.equal(status.scheduler.diagnostic, null);
});

test("enabling a Schedule reopens accounting for the current minute once", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2032-01-01T00:00:30.000Z");
  let accountingCalls = 0;
  const daemon = await startDaemon(installation, {
    clock,
    schedulerTick: (state) => {
      accountingCalls += 1;
      state.accountDueSchedules();
    },
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  assert.equal(accountingCalls, 1);
  const appliedDefinition = await requestQueueDefinitionApply(
    installation.env,
    definition(1, installation.root),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    appliedDefinition.definitionId,
  );
  const appliedSchedule = await requestQueueScheduleApply(installation.env, {
    definitionId: appliedDefinition.definitionId,
    triggerInput: null,
    timeZone: "UTC",
    at: "2032-01-01T00:00:00.000Z",
    latePolicy: "skip",
  });
  await requestQueueScheduleEnable(
    installation.env,
    appliedSchedule.scheduleId,
  );

  await waitForCondition(async () => {
    const schedule = await requestQueueScheduleInspect(
      installation.env,
      appliedSchedule.scheduleId,
    );
    return schedule.status === "completed";
  }, "enabled Schedule was not accounted in its current minute");

  const completed = await requestQueueScheduleInspect(
    installation.env,
    appliedSchedule.scheduleId,
  );
  assert.equal(accountingCalls, 2);
  assert.equal(completed.completion?.occurrence.status, "fired");
  assert.equal(
    completed.completion?.occurrence.scheduledAt,
    "2032-01-01T00:00:00.000Z",
  );
  assert.equal(completed.completion?.occurrence.latenessMs, 0);

  clock.advance(1_000);
  await waitForCondition(async () => {
    const status = await requestQueueStatus(installation.env);
    return status.scheduler.heartbeatAt === "2032-01-01T00:00:31.000Z";
  }, "same-minute heartbeat did not resume after Schedule accounting");
  assert.equal(accountingCalls, 2);
});

test("Scheduler accounts every distinct UTC minute including rollback and revisit", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2032-01-01T12:00:30.000Z");
  let accountingCalls = 0;
  const daemon = await startDaemon(installation, {
    clock,
    schedulerTick: (state) => {
      accountingCalls += 1;
      state.accountDueSchedules();
    },
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  assert.equal(accountingCalls, 1);
  for (const [instant, expectedCalls] of [
    ["2032-01-01T12:01:00.000Z", 2],
    ["2032-01-01T11:59:00.000Z", 3],
    ["2032-01-01T12:01:30.000Z", 4],
  ] as const) {
    clock.set(instant);
    await waitForCondition(
      () => accountingCalls === expectedCalls,
      `Scheduler did not account distinct UTC minute ${instant}`,
    );
  }

  const status = await requestQueueStatus(installation.env);
  assert.equal(status.scheduler.health, "healthy");
  assert.equal(status.scheduler.heartbeatAt, "2032-01-01T12:01:30.000Z");
});

test("failed Scheduler accounting retries before suppressing the successful minute", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2032-01-01T00:00:00.000Z");
  let accountingAttempts = 0;
  const daemon = await startDaemon(installation, {
    clock,
    schedulerTick: (state) => {
      accountingAttempts += 1;
      if (accountingAttempts === 1) {
        throw new Error("controlled Scheduler accounting failure");
      }
      state.accountDueSchedules();
    },
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const failed = await requestQueueStatus(installation.env);
  assert.equal(accountingAttempts, 1);
  assert.equal(failed.scheduler.health, "degraded");
  assert.equal(
    failed.scheduler.diagnostic?.code,
    "SCHEDULER_HEARTBEAT_UNAVAILABLE",
  );

  clock.advance(1_000);
  await waitForCondition(
    () => accountingAttempts === 2,
    "failed Scheduler accounting was not retried",
  );
  clock.advance(1_000);
  await waitForCondition(async () => {
    const status = await requestQueueStatus(installation.env);
    return status.scheduler.heartbeatAt === "2032-01-01T00:00:02.000Z";
  }, "successful same-minute retry did not refresh its next heartbeat");

  const recovered = await requestQueueStatus(installation.env);
  assert.equal(accountingAttempts, 2);
  assert.equal(recovered.scheduler.health, "healthy");
  assert.equal(recovered.scheduler.diagnostic, null);
});

test("daemon restart accounts immediately without remembering the prior successful minute", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2032-01-01T00:00:30.000Z");
  let accountingCalls = 0;
  const options = {
    clock,
    schedulerTick: (state: QueueState) => {
      accountingCalls += 1;
      state.accountDueSchedules();
    },
  };
  let daemon: Awaited<ReturnType<typeof startDaemon>> | undefined;
  t.after(async () => {
    await daemon?.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  daemon = await startDaemon(installation, options);
  assert.equal(accountingCalls, 1);
  await daemon.stop();
  daemon = undefined;

  daemon = await startDaemon(installation, options);
  assert.equal(accountingCalls, 2);
  const status = await requestQueueStatus(installation.env);
  assert.equal(status.queue.state, "ready");
  assert.equal(status.scheduler.health, "healthy");
  assert.equal(status.scheduler.heartbeatAt, "2032-01-01T00:00:30.000Z");
});

test("complete fast status exposes healthy zero-valued dimensions through protocol and both CLI views without exhaustive probes", async (t) => {
  const installation = await createInstallation((configuration) => {
    (configuration.pathRoots as Record<string, string>).missing = join(
      tmpdir(),
      "omqueue-status-no-probe",
      "missing-path-root",
    );
  });
  let storageProbeCalls = 0;
  const daemon = await startDaemon(installation, {
    statusStorageProbe: (databasePath) => {
      storageProbeCalls += 1;
      return lstatSync(databasePath).size;
    },
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const before = await requestQueueStatus(installation.env);
  assert.equal(before.overall.health, "healthy");
  assert.equal(before.queue.state, "ready");
  assert.equal(before.recovery.phase, "complete");
  assert.equal(before.scheduler.health, "healthy");
  assert.ok(before.scheduler.heartbeatAt !== null);
  assert.equal(before.storage.health, "healthy");
  assert.ok((before.storage.databaseSizeBytes ?? 0) > 0);
  assert.deepEqual(before.queueDepth.byState, {
    queued: 0,
    running: 0,
    retry_wait: 0,
    succeeded: 0,
    failed: 0,
    cancel_requested: 0,
    cancelled: 0,
    unknown: 0,
  });
  assert.equal(before.deadLetters.count, 0);
  assert.deepEqual(
    {
      configured: before.capacity.configured,
      activeAttempts: before.capacity.activeAttempts,
      executionHolds: before.capacity.executionHolds,
      used: before.capacity.used,
      available: before.capacity.available,
    },
    {
      configured: 2,
      activeAttempts: 0,
      executionHolds: 0,
      used: 0,
      available: 2,
    },
  );

  const json = await runCommand(["status", "--json"], installation.env);
  assert.equal(json.code, 0, json.stderr);
  const jsonBody = JSON.parse(json.stdout) as {
    readonly status: typeof before;
  };
  assert.equal(jsonBody.status.overall.health, "healthy");
  assert.deepEqual(
    jsonBody.status.queueDepth.byState,
    before.queueDepth.byState,
  );

  const human = await runCommand(["status"], {
    ...installation.env,
    PAGER: "status-test-pager-must-not-run",
  });
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /Overall: healthy observedAt=/u);
  assert.match(human.stdout, /Scheduler: health=healthy heartbeatAt=/u);
  assert.match(
    human.stdout,
    /Queue depth: health=healthy queued=0 running=0 retry_wait=0 succeeded=0 failed=0 cancel_requested=0 cancelled=0 unknown=0/u,
  );
  assert.match(
    human.stdout,
    /Capacity: health=healthy configured=2 activeAttempts=0 executionHolds=0 used=0 available=2/u,
  );

  const after = await requestQueueStatus(installation.env);
  assert.deepEqual(after.queueDepth.byState, before.queueDepth.byState);
  assert.equal(after.durableRecords.counts?.jobs, 0);

  const probeCallsBeforeEffectfulRequest = storageProbeCalls;
  await requestQueueDefinitionApply(
    installation.env,
    definition(1, installation.root),
  );
  assert.equal(storageProbeCalls, probeCallsBeforeEffectfulRequest);
});

test("status exits quietly when its stdout consumer disconnects", async (t) => {
  const installation = await createInstallation();
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  for (const args of [["status"], ["status", "--json"]]) {
    const result = await runCommandWithClosedStdout(args, installation.env);
    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stderr, "");
  }
});

test("status reports every Job state, Dead Letters, active Attempts, and Execution holds without mutating Queue state", async (t) => {
  const installation = await createInstallation((configuration) => {
    (configuration.dispatcher as { capacity: number }).capacity = 3;
    (configuration.pathRoots as Record<string, string>).missing = join(
      tmpdir(),
      "omqueue-status-missing",
    );
  });
  const clock = new ControlledClock("2032-01-01T00:00:00.000Z");
  const jobIds = await seedEveryJobState(installation, clock);
  let releaseRecovery!: () => void;
  const recoveryBlocked = new Promise<void>((resolve) => {
    releaseRecovery = resolve;
  });
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const stopped = runForegroundDaemon({
    env: installation.env,
    clock,
    recoverAttempts: async () => recoveryBlocked,
    stopSignal: controller.signal,
    onReady: () => ready(),
  });
  t.after(async () => {
    releaseRecovery();
    controller.abort();
    await stopped.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  for (let attempt = 0; attempt < 200; attempt += 1) {
    try {
      const recovering = await requestQueueStatus(installation.env);
      assert.equal(recovering.overall.health, "recovering");
      assert.equal(recovering.recovery.phase, "reconciling_attempts");
      assert.equal(recovering.scheduler.health, "recovering");
      break;
    } catch {
      if (attempt === 199) throw new Error("recovering status unavailable");
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  }

  releaseRecovery();
  await readyPromise;
  const before = await requestQueueStatus(installation.env);
  assert.equal(before.overall.health, "degraded");
  assert.deepEqual(before.queueDepth.byState, {
    queued: 1,
    running: 1,
    retry_wait: 1,
    succeeded: 1,
    failed: 1,
    cancel_requested: 1,
    cancelled: 1,
    unknown: 1,
  });
  assert.equal(before.deadLetters.count, 1);
  assert.deepEqual(
    {
      configured: before.capacity.configured,
      activeAttempts: before.capacity.activeAttempts,
      executionHolds: before.capacity.executionHolds,
      used: before.capacity.used,
      available: before.capacity.available,
    },
    {
      configured: 3,
      activeAttempts: 2,
      executionHolds: 1,
      used: 3,
      available: 0,
    },
  );
  assert.equal(before.capacity.diagnostic?.code, "EXECUTION_HOLDS_UNRESOLVED");
  assert.ok(
    before.capacity.diagnostic?.references.some(
      (reference) =>
        reference.kind === "job" && reference.id === jobIds.unknown,
    ),
  );
  assert.equal(before.durableRecords.counts?.jobs, 8);
  assert.equal(before.durableRecords.counts?.attempts, 6);

  const human = await runCommand(["status"], installation.env);
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /Overall: degraded/u);
  assert.match(human.stdout, /EXECUTION_HOLDS_UNRESOLVED/u);
  assert.match(human.stdout, /Next=Inspect each referenced unknown Job/u);

  const after = await requestQueueStatus(installation.env);
  assert.deepEqual(after.queueDepth.byState, before.queueDepth.byState);
  assert.equal(after.deadLetters.count, before.deadLetters.count);
  assert.equal(after.capacity.used, before.capacity.used);
});

test("status client accepts additive fields from the same protocol major", async (t) => {
  const installation = await createInstallation();
  const daemon = await startDaemon(installation);
  const status = await requestQueueStatus(installation.env);
  await daemon.stop();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  assert.ok(status.durableRecords.counts !== null);
  const additiveStatus = {
    ...status,
    futureStatusField: "preserved-compatible-major",
    queue: {
      ...status.queue,
      futureQueueField: true,
    },
    durableRecords: {
      ...status.durableRecords,
      counts: {
        ...status.durableRecords.counts,
        futureCountMetadata: { source: "future" },
      },
    },
    queueDepth: {
      ...status.queueDepth,
      byState: {
        ...status.queueDepth.byState,
        futureDepthMetadata: "future",
      },
    },
  };
  const socketPath = join(
    installation.env.XDG_RUNTIME_DIR as string,
    "omqueue",
    "queue.sock",
  );
  const server = createServer((socket) => {
    socket.resume();
    socket.once("end", () => {
      socket.end(
        `${JSON.stringify({
          ok: true,
          protocolVersion: 1,
          result: additiveStatus,
        })}\n`,
      );
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, () => {
      server.off("error", reject);
      resolve();
    });
  });
  try {
    const received = await requestQueueStatus(installation.env);
    assert.equal(received.overall.health, status.overall.health);
    assert.deepEqual(received.queue, additiveStatus.queue);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test("status keeps drift and partial or degraded dimensions present with actionable evidence", async (t) => {
  await t.test("disk drift is degraded without live reload", async (t) => {
    const installation = await createInstallation();
    const daemon = await startDaemon(installation);
    t.after(async () => {
      await daemon.stop();
      await settleAttemptTemporaryDirectories(installation.root);
      await rm(installation.root, { recursive: true, force: true });
    });
    const changed = structuredClone(installation.configuration);
    (changed.dispatcher as { capacity: number }).capacity = 3;
    await applyHostConfiguration(JSON.stringify(changed), installation.env);

    const status = await requestQueueStatus(installation.env);
    assert.equal(status.overall.health, "degraded");
    assert.equal(status.hostConfiguration.disk.matchesLoaded, false);
    assert.equal(
      status.hostConfiguration.disk.diagnostic?.code,
      "HOST_CONFIGURATION_DRIFT",
    );
    assert.match(
      status.hostConfiguration.disk.diagnostic?.nextAction ?? "",
      /rerun 'omqueue daemon run'/u,
    );
    assert.equal(status.capacity.configured, 2);
  });

  await t.test(
    "installed-daemon drift directs an explicit startup restart",
    async (t) => {
      const installation = await createInstallation();
      const daemon = await startDaemon(installation, {
        startupAdapter: "systemd",
      });
      t.after(async () => {
        await daemon.stop();
        await settleAttemptTemporaryDirectories(installation.root);
        await rm(installation.root, { recursive: true, force: true });
      });
      const changed = structuredClone(installation.configuration);
      (changed.dispatcher as { capacity: number }).capacity = 3;
      await applyHostConfiguration(JSON.stringify(changed), installation.env);

      const status = await requestQueueStatus(installation.env);
      assert.equal(
        status.hostConfiguration.disk.diagnostic?.code,
        "HOST_CONFIGURATION_DRIFT",
      );
      assert.match(
        status.hostConfiguration.disk.diagnostic?.nextAction ?? "",
        /omqueue startup restart/u,
      );
      assert.doesNotMatch(
        status.hostConfiguration.disk.diagnostic?.nextAction ?? "",
        /daemon run/u,
      );
    },
  );

  await t.test("storage failure produces a partial status", async (t) => {
    const installation = await createInstallation();
    const daemon = await startDaemon(installation, {
      statusStorageProbe: () => {
        throw Object.assign(new Error("controlled storage status failure"), {
          code: "EIO",
        });
      },
    });
    t.after(async () => {
      await daemon.stop();
      await settleAttemptTemporaryDirectories(installation.root);
      await rm(installation.root, { recursive: true, force: true });
    });

    const status = await requestQueueStatus(installation.env);
    assert.equal(status.overall.health, "partial");
    assert.equal(status.storage.health, "unavailable");
    assert.equal(status.storage.databaseSizeBytes, null);
    assert.equal(
      status.storage.diagnostic?.code,
      "QUEUE_STORAGE_STATUS_UNAVAILABLE",
    );
    assert.equal(status.storage.diagnostic?.evidence.errorCode, "EIO");
    assert.equal(status.queueDepth.health, "healthy");
  });

  await t.test(
    "Scheduler failure produces a degraded heartbeat dimension",
    async (t) => {
      const installation = await createInstallation();
      const daemon = await startDaemon(installation, {
        schedulerTick: () => {
          throw new Error("controlled Scheduler tick failure");
        },
      });
      t.after(async () => {
        await daemon.stop();
        await settleAttemptTemporaryDirectories(installation.root);
        await rm(installation.root, { recursive: true, force: true });
      });

      const status = await requestQueueStatus(installation.env);
      assert.equal(status.overall.health, "degraded");
      assert.equal(status.scheduler.health, "degraded");
      assert.equal(status.scheduler.heartbeatAt, null);
      assert.equal(
        status.scheduler.diagnostic?.code,
        "SCHEDULER_HEARTBEAT_UNAVAILABLE",
      );
      assert.equal(
        status.scheduler.diagnostic?.evidence.failureCode,
        "OMQUEUE_INTERNAL_ERROR",
      );
    },
  );
});
