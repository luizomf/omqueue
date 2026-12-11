import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import type { TerminalAttemptPacket } from "../src/attempt-protocol.js";
import { runForegroundDaemon } from "../src/daemon.js";
import {
  openQueueState,
  type ClaimedAttempt,
  type QueueState,
} from "../src/definition-store.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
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
  requestQueueJobRetry,
  requestQueueScheduleApply,
  requestQueueScheduleEnable,
  requestQueueTrigger,
} from "../src/protocol.js";
import {
  CURRENT_QUEUE_SCHEMA_VERSION,
  runQueueMigrationGate,
} from "../src/sqlite-state.js";
import type { DurableJob, JobInspection } from "../src/trigger.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);
const WAIT_MS = 15_000;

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

function configuration(capacity = 20): HostConfiguration {
  const value = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (value.dispatcher as { capacity: number }).capacity = capacity;
  return value;
}

interface DomainFixture {
  readonly root: string;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly configuration: HostConfiguration;
  readonly clock: ControlledClock;
  readonly state: QueueState;
}

async function createDomain(capacity = 20): Promise<DomainFixture> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-manual-retry-domain-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const migration = await runQueueMigrationGate(stateRoot);
  const hostConfiguration = configuration(capacity);
  const clock = new ControlledClock();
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
  maxAttempts = 1,
  concurrencyKey?: string,
): string {
  const definition = fixture.state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(7)"],
        workingDirectory: fixture.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts },
      ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
    }),
  );
  fixture.state.enableDefinition(definition.definitionId);
  return definition.definitionId;
}

function submit(
  fixture: DomainFixture,
  definitionId: string,
  key: string,
  label?: string,
): DurableJob {
  const admission = fixture.state.triggerJob(definitionId, key, null, label);
  assert.equal(admission.kind, "accepted");
  assert.ok(admission.kind === "accepted");
  return admission.job;
}

async function finalizeFailure(
  fixture: DomainFixture,
  attempt: ClaimedAttempt,
): Promise<void> {
  await Promise.all([
    writeFile(
      outputArtifactPath(fixture.stateRoot, attempt.outputArtifacts.stdout),
      "",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(fixture.stateRoot, attempt.outputArtifacts.stderr),
      "",
      { mode: 0o600 },
    ),
  ]);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: attempt.attemptId,
    jobId: attempt.jobId,
    ownershipFence: attempt.ownershipFence,
    finishedAt: fixture.clock.now().toISOString(),
    outcomeCode: "COMMAND_EXITED_NONZERO",
    exitCode: 7,
    exitSignal: null,
    diagnostic: "Deterministic Manual Retry fixture failure.",
    output: {
      stdout: { artifactId: attempt.outputArtifacts.stdout, totalBytes: 0 },
      stderr: { artifactId: attempt.outputArtifacts.stderr, totalBytes: 0 },
    },
    result: null,
  };
  assert.equal(fixture.state.finalizeAttempt(packet), "finalized");
}

async function exhaustAutomaticBudget(
  fixture: DomainFixture,
  job: DurableJob,
  maxAttempts: number,
): Promise<JobInspection> {
  for (
    let attemptNumber = 1;
    attemptNumber <= maxAttempts;
    attemptNumber += 1
  ) {
    const attempt = fixture.state.claimNextQueuedJob();
    assert.ok(attempt !== undefined);
    assert.equal(attempt.jobId, job.jobId);
    await finalizeFailure(fixture, attempt);
    if (attemptNumber < maxAttempts)
      fixture.clock.advance(5_000 * 2 ** (attemptNumber - 1));
  }
  return fixture.state.inspectJob(job.jobId);
}

function assertCode(code: string): (error: unknown) => boolean {
  return (error: unknown): boolean =>
    isQueueDiagnosticError(error) && error.diagnostic.code === code;
}

test("Schedule-produced Job Label survives automatic Retry, Manual Retry, and later Definition revisions", async (t) => {
  const fixture = await createDomain();
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });

  const definitionId = applyDefinition(fixture, 2);
  const label = '  Scheduled "recovery" e\u0301  ';
  const scheduledAt = new Date(
    Math.floor(fixture.clock.now().getTime() / 60_000) * 60_000,
  ).toISOString();
  const schedule = fixture.state.applySchedule({
    label,
    definitionId,
    triggerInput: null,
    timeZone: "UTC",
    at: scheduledAt,
    latePolicy: "fire_once",
  });
  fixture.state.enableSchedule(schedule.scheduleId);
  const accounting = fixture.state.accountDueSchedules();
  assert.equal(accounting.length, 1);
  const job = accounting[0]?.job;
  assert.ok(job !== undefined);
  assert.equal(job.label, label);

  const exhausted = await exhaustAutomaticBudget(fixture, job, 2);
  assert.equal(exhausted.job.state, "failed");
  assert.equal(exhausted.job.label, label);
  assert.equal(exhausted.attempts.length, 2);

  fixture.state.applyDefinition(
    parseDefinitionApplyPayload({
      definitionId,
      baseRevision: 1,
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: fixture.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 2 },
    }),
  );

  const recovery = fixture.state.retryJob(
    job.jobId,
    "schedule-label-recovery",
    false,
  );
  assert.equal(recovery.job.state, "queued");
  assert.equal(recovery.job.label, label);
  const manualAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(manualAttempt !== undefined);
  assert.deepEqual(manualAttempt.command.arguments, ["-e", "process.exit(7)"]);
  assert.equal(manualAttempt.canonicalTriggerInput, "null");
  await finalizeFailure(fixture, manualAttempt);
  assert.equal(fixture.state.inspectJob(job.jobId).job.label, label);
  assert.ok(
    fixture.state
      .catchUpEvents(200)
      .events.filter((event) => event.jobId === job.jobId)
      .every((event) => !Object.hasOwn(event.details, "label")),
  );
});

test("Manual Retry preserves exhausted automatic history and grants one explicit Attempt per fresh Recovery key", async (t) => {
  const fixture = await createDomain();
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });

  const definitionId = applyDefinition(fixture, 2);
  const label = "Manual Retry source";
  const job = submit(fixture, definitionId, "manual-retry-source", label);
  const exhausted = await exhaustAutomaticBudget(fixture, job, 2);
  assert.equal(exhausted.job.state, "failed");
  assert.equal(exhausted.job.label, label);
  assert.equal(exhausted.deadLetter, true);
  const priorAttempts = structuredClone(exhausted.attempts);
  const priorAutomaticRetries = structuredClone(exhausted.automaticRetries);
  const originalSnapshotSha256 = exhausted.job.definitionSnapshotSha256;
  fixture.state.applyDefinition(
    parseDefinitionApplyPayload({
      definitionId,
      baseRevision: 1,
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: fixture.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 2 },
    }),
  );

  const accepted = fixture.state.retryJob(
    job.jobId,
    "manual-retry-source",
    false,
  );
  assert.equal(accepted.changed, true);
  assert.equal(accepted.job.state, "queued");
  assert.equal(accepted.job.label, label);
  assert.equal(accepted.manualRetry.attemptNumber, 3);
  assert.equal(accepted.manualRetry.claimedAt, null);
  const replay = fixture.state.retryJob(
    job.jobId,
    "manual-retry-source",
    false,
  );
  assert.equal(replay.changed, false);
  assert.deepEqual(replay.manualRetry, accepted.manualRetry);
  assert.equal(
    fixture.state
      .catchUpEvents(200)
      .events.filter(
        (event) =>
          event.jobId === job.jobId &&
          event.eventCode === "JOB_MANUAL_RETRY_QUEUED",
      ).length,
    1,
  );

  const manualAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(manualAttempt !== undefined);
  assert.equal(manualAttempt.attemptId, accepted.manualRetry.attemptId);
  assert.deepEqual(manualAttempt.command.arguments, ["-e", "process.exit(7)"]);
  assert.equal(
    fixture.state.inspectJob(job.jobId).job.definitionSnapshotSha256,
    originalSnapshotSha256,
  );
  await finalizeFailure(fixture, manualAttempt);
  const afterManualFailure = fixture.state.inspectJob(job.jobId);
  assert.equal(afterManualFailure.job.state, "failed");
  assert.deepEqual(afterManualFailure.attempts.slice(0, 2), priorAttempts);
  assert.deepEqual(afterManualFailure.automaticRetries, priorAutomaticRetries);
  assert.equal(afterManualFailure.attempts.length, 3);
  assert.equal(afterManualFailure.manualRetries.length, 1);
  assert.equal(fixture.state.claimNextQueuedJob(), undefined);

  const second = fixture.state.retryJob(job.jobId, "recovery-two", false);
  assert.equal(second.manualRetry.attemptNumber, 4);
  assert.notEqual(second.manualRetry.attemptId, accepted.manualRetry.attemptId);
  const secondAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(secondAttempt !== undefined);
  assert.equal(secondAttempt.attemptId, second.manualRetry.attemptId);
  await finalizeFailure(fixture, secondAttempt);
  const final = fixture.state.inspectJob(job.jobId);
  assert.equal(final.job.label, label);
  assert.equal(final.attempts.length, 4);
  assert.equal(final.manualRetries.length, 2);
  assert.deepEqual(final.attempts.slice(0, 2), priorAttempts);
});

test("Recovery keys conflict across Jobs, rejected requests do not consume keys, and nonterminal or completed Jobs are actionable", async (t) => {
  const fixture = await createDomain(1);
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture, 2);

  const queued = submit(fixture, definitionId, "queued-source");
  await assert.rejects(
    async () => fixture.state.retryJob(queued.jobId, "reusable-key", false),
    assertCode("MANUAL_RETRY_BLOCKED"),
  );
  const queuedAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(queuedAttempt !== undefined);
  await assert.rejects(
    async () => fixture.state.retryJob(queued.jobId, "running-key", false),
    assertCode("MANUAL_RETRY_BLOCKED"),
  );
  const cancellation = fixture.state.requestCancellation(queued.jobId);
  assert.equal(cancellation.job.state, "cancel_requested");
  await assert.rejects(
    async () =>
      fixture.state.retryJob(queued.jobId, "cancel-requested-key", false),
    assertCode("MANUAL_RETRY_BLOCKED"),
  );
  await finalizeFailure(fixture, queuedAttempt);
  const accepted = fixture.state.retryJob(queued.jobId, "reusable-key", false);
  assert.equal(
    accepted.changed,
    true,
    "the rejected key must remain unconsumed",
  );
  const manual = fixture.state.claimNextQueuedJob();
  assert.ok(manual !== undefined);
  await finalizeFailure(fixture, manual);

  const other = submit(fixture, definitionId, "other-source");
  const otherFirst = fixture.state.claimNextQueuedJob();
  assert.ok(otherFirst !== undefined);
  await finalizeFailure(fixture, otherFirst);
  await assert.rejects(
    async () => fixture.state.retryJob(other.jobId, "retry-wait-key", false),
    assertCode("MANUAL_RETRY_BLOCKED"),
  );
  fixture.clock.advance(5_000);
  const otherSecond = fixture.state.claimNextQueuedJob();
  assert.ok(otherSecond !== undefined);
  await finalizeFailure(fixture, otherSecond);
  await assert.rejects(
    async () => fixture.state.retryJob(other.jobId, "reusable-key", false),
    (error: unknown) => {
      assert.ok(isQueueDiagnosticError(error));
      assert.equal(error.diagnostic.code, "RECOVERY_IDEMPOTENCY_CONFLICT");
      assert.equal(error.diagnostic.evidence.originalJobId, queued.jobId);
      assert.equal(
        error.diagnostic.evidence.originalAttemptId,
        accepted.manualRetry.attemptId,
      );
      return true;
    },
  );

  const cancelled = submit(fixture, definitionId, "cancelled-source");
  fixture.state.requestCancellation(cancelled.jobId);
  await assert.rejects(
    async () =>
      fixture.state.retryJob(cancelled.jobId, "cancelled-recovery", false),
    assertCode("MANUAL_RETRY_NEW_TRIGGER_REQUIRED"),
  );

  const succeededDefinition = fixture.state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: fixture.root,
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
  fixture.state.enableDefinition(succeededDefinition.definitionId);
  const succeeded = submit(
    fixture,
    succeededDefinition.definitionId,
    "succeeded-source",
  );
  const succeededAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(succeededAttempt !== undefined);
  await Promise.all([
    writeFile(
      outputArtifactPath(
        fixture.stateRoot,
        succeededAttempt.outputArtifacts.stdout,
      ),
      "",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(
        fixture.stateRoot,
        succeededAttempt.outputArtifacts.stderr,
      ),
      "",
      { mode: 0o600 },
    ),
  ]);
  assert.equal(
    fixture.state.finalizeAttempt({
      formatVersion: 1,
      attemptId: succeededAttempt.attemptId,
      jobId: succeededAttempt.jobId,
      ownershipFence: succeededAttempt.ownershipFence,
      finishedAt: fixture.clock.now().toISOString(),
      outcomeCode: "COMMAND_SUCCEEDED",
      exitCode: 0,
      exitSignal: null,
      diagnostic: "Succeeded.",
      output: {
        stdout: {
          artifactId: succeededAttempt.outputArtifacts.stdout,
          totalBytes: 0,
        },
        stderr: {
          artifactId: succeededAttempt.outputArtifacts.stderr,
          totalBytes: 0,
        },
      },
      result: null,
    }),
    "finalized",
  );
  await assert.rejects(
    async () =>
      fixture.state.retryJob(succeeded.jobId, "succeeded-recovery", false),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "MANUAL_RETRY_NEW_TRIGGER_REQUIRED" &&
      /new Trigger/u.test(error.diagnostic.nextAction),
  );
});

test("Manual Retry remains under Dispatcher capacity and captured Concurrency-key admission", async (t) => {
  const fixture = await createDomain(2);
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const sharedDefinitionId = applyDefinition(fixture, 1, "shared-recovery");
  const recoverable = submit(fixture, sharedDefinitionId, "recoverable");
  const originalAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(originalAttempt !== undefined);
  await finalizeFailure(fixture, originalAttempt);

  const blocker = submit(fixture, sharedDefinitionId, "shared-blocker");
  const blockerAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(blockerAttempt !== undefined);
  assert.equal(blockerAttempt.jobId, blocker.jobId);
  const recovery = fixture.state.retryJob(
    recoverable.jobId,
    "dispatcher-controlled-recovery",
    false,
  );

  const unrelatedDefinitionId = applyDefinition(fixture);
  const unrelated = submit(fixture, unrelatedDefinitionId, "unrelated");
  const unrelatedAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(unrelatedAttempt !== undefined);
  assert.equal(unrelatedAttempt.jobId, unrelated.jobId);
  assert.equal(
    fixture.state.claimNextQueuedJob(),
    undefined,
    "capacity is full and the Manual Retry must not bypass admission",
  );
  await finalizeFailure(fixture, unrelatedAttempt);
  assert.equal(
    fixture.state.claimNextQueuedJob(),
    undefined,
    "the captured Concurrency key remains reserved by the active blocker",
  );

  await finalizeFailure(fixture, blockerAttempt);
  const recoveredAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(recoveredAttempt !== undefined);
  assert.equal(recoveredAttempt.attemptId, recovery.manualRetry.attemptId);
});

test("Manual Retry follows the latest prior-boot unknown instead of an older released hold", async (t) => {
  const fixture = await createDomain();
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture);
  const job = submit(fixture, definitionId, "prior-boot-after-retry");
  const firstAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(firstAttempt !== undefined);
  assert.equal(
    fixture.state.reconcileAttemptUnknown(
      firstAttempt.attemptId,
      firstAttempt.ownershipFence,
    ),
    true,
  );
  const firstRetry = fixture.state.retryJob(job.jobId, "first-recovery", true);
  assert.equal(firstRetry.job.state, "queued");
  const secondAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(secondAttempt !== undefined);
  assert.equal(
    fixture.state.reconcileAttemptUnknown(
      secondAttempt.attemptId,
      secondAttempt.ownershipFence,
      "host_reboot",
    ),
    true,
  );
  assert.equal(
    fixture.state.inspectJob(job.jobId).executionHold?.status,
    "released",
  );

  const secondRetry = fixture.state.retryJob(
    job.jobId,
    "second-recovery",
    true,
  );
  assert.equal(secondRetry.job.state, "queued");
  assert.equal(secondRetry.manualRetry.attemptNumber, 3);
  assert.equal(secondRetry.manualRetry.duplicateEffectsAcknowledged, true);
});

test("unknown recovery requires acknowledgement and atomically releases only an active hold", async (t) => {
  const fixture = await createDomain();
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture);

  const activeJob = submit(fixture, definitionId, "unknown-active");
  const activeAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(activeAttempt !== undefined);
  assert.equal(
    fixture.state.reconcileAttemptUnknown(
      activeAttempt.attemptId,
      activeAttempt.ownershipFence,
    ),
    true,
  );
  await assert.rejects(
    async () =>
      fixture.state.retryJob(activeJob.jobId, "unknown-recovery", false),
    assertCode("DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED"),
  );
  assert.equal(
    fixture.state.inspectJob(activeJob.jobId).executionHold?.status,
    "active",
  );
  const recovered = fixture.state.retryJob(
    activeJob.jobId,
    "unknown-recovery",
    true,
  );
  assert.equal(recovered.job.state, "queued");
  const activeInspection = fixture.state.inspectJob(activeJob.jobId);
  assert.equal(activeInspection.executionHold?.status, "released");
  assert.equal(
    activeInspection.executionHold?.releaseReason,
    "duplicate_effects_acknowledged",
  );
  assert.equal(activeInspection.attempts[0]?.state, "unknown");
  assert.equal(recovered.manualRetry.duplicateEffectsAcknowledged, true);
  let events = fixture.state
    .catchUpEvents(200)
    .events.filter((event) => event.jobId === activeJob.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "EXECUTION_HOLD_RELEASED")
      .length,
    1,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_MANUAL_RETRY_QUEUED")
      .length,
    1,
  );

  const recoveredAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(recoveredAttempt !== undefined);
  await finalizeFailure(fixture, recoveredAttempt);

  const releasedJob = submit(fixture, definitionId, "unknown-released");
  const releasedAttempt = fixture.state.claimNextQueuedJob();
  assert.ok(releasedAttempt !== undefined);
  assert.equal(
    fixture.state.reconcileAttemptUnknown(
      releasedAttempt.attemptId,
      releasedAttempt.ownershipFence,
    ),
    true,
  );
  fixture.state.releaseExecutionHold(releasedJob.jobId);
  const afterExplicitRelease = fixture.state.retryJob(
    releasedJob.jobId,
    "released-unknown-recovery",
    true,
  );
  assert.equal(afterExplicitRelease.changed, true);
  events = fixture.state
    .catchUpEvents(200)
    .events.filter((event) => event.jobId === releasedJob.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "EXECUTION_HOLD_RELEASED")
      .length,
    1,
  );
});

test("unknown recovery rolls back hold release, binding, state, and events when later mutation fails", async (t) => {
  const fixture = await createDomain();
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture);
  const job = submit(fixture, definitionId, "unknown-rollback");
  const attempt = fixture.state.claimNextQueuedJob();
  assert.ok(attempt !== undefined);
  assert.equal(
    fixture.state.reconcileAttemptUnknown(
      attempt.attemptId,
      attempt.ownershipFence,
    ),
    true,
  );

  const sabotage = new DatabaseSync(fixture.databasePath);
  try {
    sabotage.exec(`
      CREATE TRIGGER reject_manual_retry_for_atomicity_test
        BEFORE INSERT ON manual_retries
        WHEN NEW.recovery_key = 'rollback-recovery'
      BEGIN
        SELECT RAISE(ABORT, 'deterministic post-release failure');
      END;
    `);
  } finally {
    sabotage.close();
  }

  await assert.rejects(
    async () => fixture.state.retryJob(job.jobId, "rollback-recovery", true),
    assertCode("MANUAL_RETRY_REQUEST_FAILED"),
  );
  const inspection = fixture.state.inspectJob(job.jobId);
  assert.equal(inspection.job.state, "unknown");
  assert.equal(inspection.executionHold?.status, "active");
  assert.equal(inspection.manualRetries.length, 0);
  const events = fixture.state
    .catchUpEvents(200)
    .events.filter((event) => event.jobId === job.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "EXECUTION_HOLD_RELEASED")
      .length,
    0,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_MANUAL_RETRY_QUEUED")
      .length,
    0,
  );
});

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly fixturePath: string;
}

async function createInstallation(): Promise<Installation> {
  const root = await mkdtemp("/tmp/omqueue-manual-retry-");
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
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  await applyHostConfiguration(JSON.stringify(configuration(1)), env);
  const fixturePath = join(root, "always-fail.mjs");
  await writeFile(fixturePath, "process.exit(19);\n", { mode: 0o600 });
  return { root, env, fixturePath };
}

async function waitForState(
  installation: Installation,
  jobId: string,
  state: DurableJob["state"],
): Promise<JobInspection> {
  const deadline = Date.now() + WAIT_MS;
  while (Date.now() < deadline) {
    const inspection = await requestQueueJobInspect(installation.env, jobId);
    if (inspection.job.state === state) return inspection;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`Timed out waiting for Job ${jobId} to become ${state}`);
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

async function exchange(
  socketPath: string,
  request: Readonly<Record<string, unknown>>,
): Promise<Record<string, unknown>> {
  return await new Promise((resolve, reject) => {
    const socket = connect(socketPath);
    const chunks: Buffer[] = [];
    socket.once("connect", () => socket.end(`${JSON.stringify(request)}\n`));
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.once("error", reject);
    socket.once("close", () => {
      try {
        resolve(
          JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<
            string,
            unknown
          >,
        );
      } catch (error) {
        reject(error);
      }
    });
  });
}

test("production protocol and CLI make concurrent Manual Retry idempotent and restart-durable", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  let controller = new AbortController();
  let ready!: () => void;
  let readyPromise = new Promise<void>((resolve) => (ready = resolve));
  let daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: ready,
  });
  await readyPromise;
  t.after(async () => {
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [installation.fixturePath],
        workingDirectory: installation.root,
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
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "protocol-manual-source",
    null,
  );
  await waitForState(installation, job.jobId, "failed");

  const results = await Promise.all(
    Array.from({ length: 24 }, () =>
      requestQueueJobRetry(installation.env, job.jobId, "concurrent-recovery"),
    ),
  );
  assert.equal(results.filter((result) => result.changed).length, 1);
  assert.equal(
    new Set(results.map((result) => result.manualRetry.attemptId)).size,
    1,
  );
  const afterManual = await waitForState(installation, job.jobId, "failed");
  assert.equal(afterManual.attempts.length, 2);
  assert.equal(afterManual.automaticRetries.length, 0);
  assert.equal(afterManual.manualRetries.length, 1);
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === job.jobId &&
        event.eventCode === "JOB_MANUAL_RETRY_QUEUED",
    ).length,
    1,
  );

  controller.abort();
  await daemon;
  controller = new AbortController();
  readyPromise = new Promise<void>((resolve) => (ready = resolve));
  daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: ready,
  });
  await readyPromise;
  const replay = await requestQueueJobRetry(
    installation.env,
    job.jobId,
    "concurrent-recovery",
  );
  assert.equal(replay.changed, false);
  assert.equal(replay.manualRetry.attemptId, results[0]?.manualRetry.attemptId);

  const cli = await runCli(
    ["job", "retry", job.jobId, "--recovery-key", "cli-recovery", "--json"],
    installation.env,
  );
  assert.equal(cli.code, 0, cli.stderr);
  const cliBody = JSON.parse(cli.stdout) as {
    readonly operation: string;
    readonly result: {
      readonly manualRetry: {
        readonly attemptId: string;
        readonly attemptNumber: number;
      };
    };
  };
  assert.equal(cliBody.operation, "job retry");
  assert.equal(cliBody.result.manualRetry.attemptNumber, 3);
  const humanReplay = await runCli(
    ["job", "retry", job.jobId, "--recovery-key", "cli-recovery"],
    installation.env,
  );
  assert.equal(humanReplay.code, 0, humanReplay.stderr);
  assert.match(humanReplay.stdout, /Manual Retry: changed=false/u);
  assert.ok(
    humanReplay.stdout.includes(
      `attemptId=${cliBody.result.manualRetry.attemptId}`,
    ),
  );
  const final = await waitForState(installation, job.jobId, "failed");
  assert.equal(final.attempts.length, 3);
  assert.equal(final.automaticRetries.length, 0);
  assert.equal(final.manualRetries.length, 2);

  const roots = {
    socketPath: join(
      installation.env.XDG_RUNTIME_DIR as string,
      "omqueue",
      "queue.sock",
    ),
  };
  for (const testCase of [
    {
      request: {
        protocolVersion: 1,
        operation: "job retry",
        jobId: job.jobId,
        recoveryKey: "",
      },
      code: "RECOVERY_IDEMPOTENCY_KEY_INVALID",
    },
    {
      request: {
        protocolVersion: 1,
        operation: "job retry",
        jobId: job.jobId,
        recoveryKey: "another",
        acknowledgeDuplicateEffects: false,
      },
      code: "DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED",
    },
    {
      request: {
        protocolVersion: 1,
        operation: "job retry",
        jobId: job.jobId,
        recoveryKey: "another",
        extra: true,
      },
      code: "PROTOCOL_REQUEST_INVALID",
    },
  ]) {
    const response = await exchange(roots.socketPath, testCase.request);
    assert.equal(response.ok, false);
    assert.equal(
      (response.error as { readonly code: string }).code,
      testCase.code,
    );
  }
});

test("production protocol and CLI expose Schedule-origin recovery blockers without consuming rejected keys", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: ready,
  });
  await readyPromise;
  t.after(async () => {
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [installation.fixturePath],
        workingDirectory: installation.root,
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
  const schedule = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: null,
    timeZone: "UTC",
    cron: "* * * * *",
    latePolicy: "fire_once",
  });
  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);

  const firedJobs = async (): Promise<readonly string[]> =>
    (await requestQueueEventCatchUp(installation.env, 200)).events
      .filter(
        (event) =>
          event.scheduleId === schedule.scheduleId &&
          event.eventCode === "SCHEDULE_OCCURRENCE_FIRED" &&
          event.jobId !== undefined,
      )
      .map((event) => event.jobId as string);
  let jobs = await firedJobs();
  for (let attempt = 0; jobs.length < 1 && attempt < 100; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 20));
    jobs = await firedJobs();
  }
  const sourceJobId = jobs[0];
  assert.ok(sourceJobId !== undefined);
  await waitForState(installation, sourceJobId, "failed");

  const slowFixturePath = join(installation.root, "slow-fail.mjs");
  await writeFile(
    slowFixturePath,
    "setTimeout(() => process.exit(23), 4000);\n",
    { mode: 0o600 },
  );
  await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      definitionId: definition.definitionId,
      baseRevision: 1,
      command: {
        executable: process.execPath,
        arguments: [slowFixturePath],
        workingDirectory: installation.root,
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
  clock.advance(60_000);
  jobs = await firedJobs();
  for (let attempt = 0; jobs.length < 2 && attempt < 100; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 20));
    jobs = await firedJobs();
  }
  const blockingJobId = jobs[1];
  assert.ok(blockingJobId !== undefined);
  await waitForState(installation, blockingJobId, "running");

  await assert.rejects(
    requestQueueJobRetry(
      installation.env,
      sourceJobId,
      "protocol-schedule-blocked",
    ),
    (error: unknown) => {
      assert.ok(isQueueDiagnosticError(error));
      assert.equal(error.diagnostic.code, "MANUAL_RETRY_BLOCKED");
      assert.deepEqual(error.diagnostic.evidence, {
        jobId: sourceJobId,
        scheduleId: schedule.scheduleId,
        blockingJobId,
        blockingState: "running",
      });
      return true;
    },
  );
  const cli = await runCli(
    ["job", "retry", sourceJobId, "--recovery-key", "cli-schedule-blocked"],
    installation.env,
  );
  assert.equal(cli.code, 2);
  assert.match(cli.stderr, /MANUAL_RETRY_BLOCKED/u);
  assert.ok(cli.stderr.includes(schedule.scheduleId));
  assert.ok(cli.stderr.includes(blockingJobId));

  await waitForState(installation, blockingJobId, "failed");
  const accepted = await requestQueueJobRetry(
    installation.env,
    sourceJobId,
    "protocol-schedule-blocked",
  );
  assert.equal(accepted.changed, true);
  await waitForState(installation, sourceJobId, "failed");
});

test("schema 21 migration preserves populated current history and adds empty durable Recovery bindings", async (t) => {
  const fixture = await createDomain();
  const definitionId = applyDefinition(fixture);
  const job = submit(fixture, definitionId, "migration-populated-job");
  fixture.state.close();
  t.after(async () => rm(fixture.root, { recursive: true, force: true }));

  const database = new DatabaseSync(fixture.databasePath);
  database.exec(`
    ALTER TABLE attempt_unknown_outcomes DROP COLUMN termination_evidence;
    DELETE FROM omqueue_schema_migrations WHERE version = 27;
    DROP TRIGGER jobs_label_immutable;
    ALTER TABLE jobs DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 26;
    ALTER TABLE schedule_revisions DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 25;
    DELETE FROM omqueue_schema_migrations WHERE version = 24;
    DROP TRIGGER schedule_occurrences_coalescing_valid;
    ALTER TABLE schedules DROP COLUMN accounting_frontier_at;
    ALTER TABLE schedule_occurrences DROP COLUMN coalesced_by_fire_once;
    DELETE FROM omqueue_schema_migrations WHERE version = 23;
    DROP TRIGGER manual_retries_history_retained;
    DROP TRIGGER manual_retries_claim_immutable;
    DROP TRIGGER manual_retries_claim_valid;
    DROP TRIGGER manual_retries_binding_immutable;
    DROP INDEX manual_retries_by_job;
    DROP INDEX manual_retries_one_pending_per_job;
    DROP TABLE manual_retries;
    DELETE FROM omqueue_schema_migrations WHERE version = 22;
    PRAGMA user_version = 21;
  `);
  database.close();

  const migration = await runQueueMigrationGate(fixture.stateRoot);
  assert.equal(migration.migratedFrom, 21);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  const migrated = new DatabaseSync(fixture.databasePath, { readOnly: true });
  try {
    assert.equal(
      (
        migrated
          .prepare("SELECT count(*) AS count FROM jobs WHERE job_id = ?")
          .get(job.jobId) as { count: number }
      ).count,
      1,
    );
    assert.equal(
      (
        migrated
          .prepare("SELECT count(*) AS count FROM manual_retries")
          .get() as { count: number }
      ).count,
      0,
    );
    assert.equal(
      (
        migrated.prepare("PRAGMA integrity_check").get() as {
          integrity_check: string;
        }
      ).integrity_check,
      "ok",
    );
  } finally {
    migrated.close();
  }
});

test("failed schema 21 Manual Retry migration rolls back its complete binding schema", async (t) => {
  const fixture = await createDomain();
  fixture.state.close();
  t.after(async () => rm(fixture.root, { recursive: true, force: true }));
  const database = new DatabaseSync(fixture.databasePath);
  database.exec(`
    ALTER TABLE attempt_unknown_outcomes DROP COLUMN termination_evidence;
    DELETE FROM omqueue_schema_migrations WHERE version = 27;
    DROP TRIGGER jobs_label_immutable;
    ALTER TABLE jobs DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 26;
    ALTER TABLE schedule_revisions DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 25;
    DELETE FROM omqueue_schema_migrations WHERE version = 24;
    DROP TRIGGER schedule_occurrences_coalescing_valid;
    ALTER TABLE schedules DROP COLUMN accounting_frontier_at;
    ALTER TABLE schedule_occurrences DROP COLUMN coalesced_by_fire_once;
    DELETE FROM omqueue_schema_migrations WHERE version = 23;
    DROP TRIGGER manual_retries_history_retained;
    DROP TRIGGER manual_retries_claim_immutable;
    DROP TRIGGER manual_retries_claim_valid;
    DROP TRIGGER manual_retries_binding_immutable;
    DROP INDEX manual_retries_by_job;
    DROP INDEX manual_retries_one_pending_per_job;
    DROP TABLE manual_retries;
    DELETE FROM omqueue_schema_migrations WHERE version = 22;
    PRAGMA user_version = 21;
  `);
  database.close();

  await assert.rejects(
    runQueueMigrationGate(fixture.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 22) {
          throw new Error("deterministic Manual Retry migration failure");
        }
      },
    }),
    assertCode("QUEUE_DATABASE_MIGRATION_FAILED"),
  );
  const rolledBack = new DatabaseSync(fixture.databasePath, { readOnly: true });
  try {
    assert.equal(
      rolledBack
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'manual_retries'",
        )
        .get(),
      undefined,
    );
    assert.equal(
      (
        rolledBack.prepare("PRAGMA user_version").get() as {
          user_version: number;
        }
      ).user_version,
      21,
    );
  } finally {
    rolledBack.close();
  }
});
