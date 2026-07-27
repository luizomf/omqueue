import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { Worker } from "node:worker_threads";
import type { TerminalAttemptPacket } from "../src/attempt-protocol.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  openQueueState,
  type ClaimedAttempt,
  type QueueState,
  type ScheduleAccountingResult,
} from "../src/definition-store.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  ensureOutputArtifactDirectory,
  outputArtifactPath,
} from "../src/output.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";
import type { DurableJob } from "../src/trigger.js";

class ControlledClock {
  constructor(private instant: Date) {}

  now(): Date {
    return new Date(this.instant);
  }

  set(instant: string): void {
    this.instant = new Date(instant);
  }
}

interface DomainFixture {
  readonly root: string;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly hostConfigurationFile: string;
  readonly configuration: HostConfiguration;
  readonly clock: ControlledClock;
  readonly state: QueueState;
}

async function createDomain(instant: string): Promise<DomainFixture> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-schedule-overlap-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  await chmod(stateRoot, 0o700);
  const migration = await runQueueMigrationGate(stateRoot);
  const configuration = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (configuration.dispatcher as { capacity: number }).capacity = 20;
  const clock = new ControlledClock(new Date(instant));
  const hostConfigurationFile = join(root, "host.json");
  const state = openQueueState(
    migration.databasePath,
    { hostConfiguration: configuration, hostConfigurationFile },
    { clock },
  );
  await ensureOutputArtifactDirectory(stateRoot);
  return {
    root,
    stateRoot,
    databasePath: migration.databasePath,
    hostConfigurationFile,
    configuration,
    clock,
    state,
  };
}

function applyDefinition(fixture: DomainFixture, maxAttempts = 2): string {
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
    }),
  );
  fixture.state.enableDefinition(definition.definitionId);
  return definition.definitionId;
}

type FiredScheduleAccountingResult = ScheduleAccountingResult & {
  readonly job: DurableJob;
};

function createCurrentSchedule(
  fixture: DomainFixture,
  definitionId: string,
  count: number,
): FiredScheduleAccountingResult {
  const schedule = fixture.state.applySchedule({
    definitionId,
    triggerInput: { count },
    timeZone: "UTC",
    cron: "* * * * *",
    latePolicy: "fire_once",
  });
  fixture.state.enableSchedule(schedule.scheduleId);
  const decision = fixture.state
    .accountDueSchedules()
    .find(({ occurrence }) => occurrence.scheduleId === schedule.scheduleId);
  assert.ok(decision !== undefined);
  assert.equal(decision.occurrence.status, "fired");
  assert.ok(decision.job !== undefined);
  return { occurrence: decision.occurrence, job: decision.job };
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
    diagnostic: "Deterministic Schedule overlap fixture failure.",
    output: {
      stdout: { artifactId: attempt.outputArtifacts.stdout, totalBytes: 0 },
      stderr: { artifactId: attempt.outputArtifacts.stderr, totalBytes: 0 },
    },
    result: null,
  };
  assert.equal(fixture.state.finalizeAttempt(packet), "finalized");
}

function claimExpected(fixture: DomainFixture, jobId: string): ClaimedAttempt {
  const attempt = fixture.state.claimNextQueuedJob();
  assert.ok(attempt !== undefined);
  assert.equal(attempt.jobId, jobId);
  return attempt;
}

function jobCountForSchedule(databasePath: string, scheduleId: string): number {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    return (
      database
        .prepare("SELECT count(*) AS count FROM jobs WHERE schedule_id = ?")
        .get(scheduleId) as { readonly count: number }
    ).count;
  } finally {
    database.close();
  }
}

function reactivateHistoricalExecutionHold(
  databasePath: string,
  attemptId: string,
): void {
  const database = new DatabaseSync(databasePath);
  try {
    database.exec("DROP TRIGGER execution_holds_release_immutable");
    database
      .prepare(
        `UPDATE execution_holds
            SET released_at = NULL,
                release_reason = NULL,
                duplicate_effects_acknowledged = 0
          WHERE attempt_id = ?`,
      )
      .run(attemptId);
    database.exec(`
      CREATE TRIGGER execution_holds_release_immutable
        BEFORE UPDATE OF
          released_at, release_reason, duplicate_effects_acknowledged
        ON execution_holds
        WHEN OLD.released_at IS NOT NULL
        BEGIN
          SELECT RAISE(ABORT, 'Execution hold release is immutable');
        END;
    `);
  } finally {
    database.close();
  }
}

test("Schedule overlap atomically fences every blocking state while unrelated Schedules continue", async (t) => {
  const fixture = await createDomain("2026-08-01T12:00:30.000Z");
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture);

  const running = createCurrentSchedule(fixture, definitionId, 1);
  const runningAttempt = claimExpected(fixture, running.job.jobId);

  fixture.clock.set("2026-08-01T12:01:30.000Z");
  const retryWait = createCurrentSchedule(fixture, definitionId, 2);
  const retryAttempt = claimExpected(fixture, retryWait.job.jobId);
  await finalizeFailure(fixture, retryAttempt);
  assert.equal(
    fixture.state.inspectJob(retryWait.job.jobId).job.state,
    "retry_wait",
  );

  fixture.clock.set("2026-08-01T12:02:30.000Z");
  const cancelRequested = createCurrentSchedule(fixture, definitionId, 3);
  const cancellationAttempt = claimExpected(fixture, cancelRequested.job.jobId);
  fixture.state.requestCancellation(cancelRequested.job.jobId);
  assert.equal(
    fixture.state.inspectJob(cancelRequested.job.jobId).job.state,
    "cancel_requested",
  );

  fixture.clock.set("2026-08-01T12:03:30.000Z");
  const unknown = createCurrentSchedule(fixture, definitionId, 4);
  const unknownAttempt = claimExpected(fixture, unknown.job.jobId);
  assert.equal(
    fixture.state.reconcileAttemptUnknown(
      unknownAttempt.attemptId,
      unknownAttempt.ownershipFence,
    ),
    true,
  );
  assert.equal(
    fixture.state.inspectJob(unknown.job.jobId).executionHold?.status,
    "active",
  );

  fixture.clock.set("2026-08-01T12:04:30.000Z");
  const queued = createCurrentSchedule(fixture, definitionId, 5);

  fixture.clock.set("2026-08-01T12:05:30.000Z");
  const unrelatedSchedule = fixture.state.applySchedule({
    definitionId,
    triggerInput: { count: 6 },
    timeZone: "UTC",
    cron: "* * * * *",
  });
  fixture.state.enableSchedule(unrelatedSchedule.scheduleId);
  const decisions = fixture.state.accountDueSchedules();
  const bySchedule = new Map(
    decisions.map((decision) => [decision.occurrence.scheduleId, decision]),
  );
  const expected = new Map([
    [running.occurrence.scheduleId, [running.job.jobId, "running", null]],
    [
      retryWait.occurrence.scheduleId,
      [retryWait.job.jobId, "retry_wait", null],
    ],
    [
      cancelRequested.occurrence.scheduleId,
      [cancelRequested.job.jobId, "cancel_requested", null],
    ],
    [
      unknown.occurrence.scheduleId,
      [unknown.job.jobId, "unknown", unknownAttempt.attemptId],
    ],
    [queued.occurrence.scheduleId, [queued.job.jobId, "queued", null]],
  ] as const);

  for (const [scheduleId, [jobId, state, holdAttemptId]] of expected) {
    const decision = bySchedule.get(scheduleId);
    assert.ok(decision !== undefined);
    assert.equal(decision.occurrence.status, "overlap_skipped");
    assert.equal(decision.occurrence.jobId, null);
    assert.equal(decision.job, undefined);
    assert.equal(decision.occurrence.missReason, null);
    assert.deepEqual(decision.occurrence.overlapBlocker, {
      jobId,
      state,
      executionHold:
        holdAttemptId === null ? null : { attemptId: holdAttemptId },
    });
    assert.equal(jobCountForSchedule(fixture.databasePath, scheduleId), 1);
  }

  const unrelated = bySchedule.get(unrelatedSchedule.scheduleId);
  assert.equal(unrelated?.occurrence.status, "fired");
  assert.ok(unrelated?.job !== undefined);
  const overlapEvents = fixture.state
    .catchUpEvents(200)
    .events.filter(
      ({ eventCode }) => eventCode === "SCHEDULE_OCCURRENCE_OVERLAP_SKIPPED",
    );
  assert.ok(overlapEvents.length >= expected.size);
  const unknownEvent = overlapEvents.find(
    ({ scheduleId }) => scheduleId === unknown.occurrence.scheduleId,
  );
  assert.deepEqual(unknownEvent?.details.overlapBlocker, {
    jobId: unknown.job.jobId,
    state: "unknown",
    executionHold: { attemptId: unknownAttempt.attemptId },
  });

  fixture.state.releaseExecutionHold(unknown.job.jobId);
  fixture.clock.set("2026-08-01T12:06:30.000Z");
  const afterRelease = fixture.state
    .accountDueSchedules()
    .find(
      ({ occurrence }) =>
        occurrence.scheduleId === unknown.occurrence.scheduleId,
    );
  assert.equal(afterRelease?.occurrence.status, "fired");
  assert.ok(afterRelease?.job !== undefined);

  // These Attempts are durable test evidence only; no supervisor process exists.
  assert.equal(runningAttempt.jobId, running.job.jobId);
  assert.equal(cancellationAttempt.jobId, cancelRequested.job.jobId);
});

test("disabled and Late decisions keep precedence while overlap precedes firing validation", async (t) => {
  const fixture = await createDomain("2026-08-01T12:20:30.000Z");
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture, 1);
  const first = createCurrentSchedule(fixture, definitionId, 1);
  assert.equal(first.job.state, "queued");

  fixture.state.disableDefinition(definitionId);
  fixture.clock.set("2026-08-01T12:21:30.000Z");
  const disabled = fixture.state.accountDueSchedules()[0]?.occurrence;
  assert.equal(disabled?.status, "missed");
  assert.equal(disabled?.missReason, "definition_disabled");

  fixture.state.applyDefinition(
    parseDefinitionApplyPayload({
      definitionId,
      baseRevision: 1,
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(7)"],
        workingDirectory: fixture.root,
      },
      triggerInputSchema: false,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  fixture.state.enableDefinition(definitionId);
  fixture.clock.set("2026-08-01T12:22:30.000Z");
  const overlap = fixture.state.accountDueSchedules()[0]?.occurrence;
  assert.equal(overlap?.status, "overlap_skipped");
  assert.equal(overlap?.missReason, null);
  assert.equal(overlap?.overlapBlocker?.jobId, first.job.jobId);

  const lateDefinition = applyDefinition(fixture, 1);
  const lateSchedule = fixture.state.applySchedule({
    definitionId: lateDefinition,
    triggerInput: null,
    timeZone: "UTC",
    cron: "* * * * *",
    latePolicy: "skip",
  });
  fixture.state.enableSchedule(lateSchedule.scheduleId);
  const lateBlocker = fixture.state
    .accountDueSchedules()
    .find(
      ({ occurrence }) => occurrence.scheduleId === lateSchedule.scheduleId,
    );
  assert.equal(lateBlocker?.occurrence.status, "fired");
  const coalesced = createCurrentSchedule(fixture, lateDefinition, 2);
  fixture.clock.set("2026-08-01T12:25:30.000Z");
  const allLateDecisions = fixture.state.accountDueSchedules();
  const lateDecisions = allLateDecisions.filter(
    ({ occurrence }) => occurrence.scheduleId === lateSchedule.scheduleId,
  );
  assert.deepEqual(
    lateDecisions.map(({ occurrence }) => [
      occurrence.localMinute,
      occurrence.status,
      occurrence.missReason,
    ]),
    [
      ["2026-08-01T12:23", "missed", "late_policy_skip"],
      ["2026-08-01T12:24", "missed", "late_policy_skip"],
      ["2026-08-01T12:25", "overlap_skipped", null],
    ],
  );
  const coalescedDecisions = allLateDecisions.filter(
    ({ occurrence }) =>
      occurrence.scheduleId === coalesced.occurrence.scheduleId,
  );
  assert.deepEqual(
    coalescedDecisions.map(({ occurrence }) => [
      occurrence.localMinute,
      occurrence.status,
      occurrence.missReason,
    ]),
    [
      ["2026-08-01T12:23", "missed", "late_policy_coalesced"],
      ["2026-08-01T12:24", "missed", "late_policy_coalesced"],
      ["2026-08-01T12:25", "overlap_skipped", null],
    ],
  );
});

test("Schedule-origin Manual Retry excludes its own hold, rejects another blocker, and does not consume a rejected Recovery key", async (t) => {
  const ownHoldFixture = await createDomain("2026-08-01T13:00:30.000Z");
  t.after(async () => {
    ownHoldFixture.state.close();
    await rm(ownHoldFixture.root, { recursive: true, force: true });
  });
  const ownDefinition = applyDefinition(ownHoldFixture, 1);
  const unknown = createCurrentSchedule(ownHoldFixture, ownDefinition, 1);
  const unknownAttempt = claimExpected(ownHoldFixture, unknown.job.jobId);
  ownHoldFixture.state.reconcileAttemptUnknown(
    unknownAttempt.attemptId,
    unknownAttempt.ownershipFence,
  );
  const ownRecovery = ownHoldFixture.state.retryJob(
    unknown.job.jobId,
    "own-unknown-recovery",
    true,
  );
  assert.equal(ownRecovery.changed, true);
  assert.equal(ownRecovery.job.state, "queued");
  assert.equal(
    ownHoldFixture.state.inspectJob(unknown.job.jobId).executionHold?.status,
    "released",
  );
  ownHoldFixture.clock.set("2026-08-01T13:01:30.000Z");
  const ownFenceDecision = ownHoldFixture.state.accountDueSchedules()[0];
  assert.equal(ownFenceDecision?.occurrence.status, "overlap_skipped");
  assert.equal(
    ownFenceDecision?.occurrence.overlapBlocker?.jobId,
    unknown.job.jobId,
  );
  const recoveredAttempt = claimExpected(ownHoldFixture, ownRecovery.job.jobId);
  await finalizeFailure(ownHoldFixture, recoveredAttempt);
  ownHoldFixture.clock.set("2026-08-01T13:02:30.000Z");
  const laterBlocker = ownHoldFixture.state.accountDueSchedules()[0];
  assert.equal(laterBlocker?.occurrence.status, "fired");
  assert.ok(laterBlocker?.job !== undefined);
  const replay = ownHoldFixture.state.retryJob(
    unknown.job.jobId,
    "own-unknown-recovery",
    true,
  );
  assert.equal(replay.changed, false);
  assert.equal(replay.manualRetry.attemptId, ownRecovery.manualRetry.attemptId);

  const fixture = await createDomain("2026-08-01T14:00:30.000Z");
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture, 1);
  const schedule = createCurrentSchedule(fixture, definitionId, 2);
  const firstAttempt = claimExpected(fixture, schedule.job.jobId);
  await finalizeFailure(fixture, firstAttempt);
  assert.equal(
    fixture.state.inspectJob(schedule.job.jobId).job.state,
    "failed",
  );

  fixture.clock.set("2026-08-01T14:01:30.000Z");
  const second = fixture.state.accountDueSchedules()[0];
  assert.equal(second?.occurrence.status, "fired");
  assert.ok(second?.job !== undefined);
  const secondJob = second.job;

  let rejection: unknown;
  try {
    fixture.state.retryJob(schedule.job.jobId, "reusable-recovery", false);
    assert.fail("Schedule-origin recovery unexpectedly bypassed overlap");
  } catch (error) {
    rejection = error;
  }
  assert.ok(isQueueDiagnosticError(rejection));
  assert.equal(rejection.diagnostic.code, "MANUAL_RETRY_BLOCKED");
  assert.deepEqual(rejection.diagnostic.evidence, {
    jobId: schedule.job.jobId,
    scheduleId: schedule.occurrence.scheduleId,
    blockingJobId: secondJob.jobId,
    blockingState: "queued",
  });
  assert.match(rejection.diagnostic.nextAction, new RegExp(secondJob.jobId));
  assert.equal(
    fixture.state.inspectJob(schedule.job.jobId).manualRetries.length,
    0,
  );

  const blockingAttempt = claimExpected(fixture, secondJob.jobId);
  fixture.state.reconcileAttemptUnknown(
    blockingAttempt.attemptId,
    blockingAttempt.ownershipFence,
  );
  assert.throws(
    () =>
      fixture.state.retryJob(schedule.job.jobId, "reusable-recovery", false),
    (error: unknown) => {
      assert.ok(isQueueDiagnosticError(error));
      assert.equal(error.diagnostic.code, "MANUAL_RETRY_BLOCKED");
      assert.equal(error.diagnostic.evidence.blockingJobId, secondJob.jobId);
      assert.equal(error.diagnostic.evidence.blockingState, "unknown");
      assert.equal(
        error.diagnostic.evidence.blockingExecutionHoldAttemptId,
        blockingAttempt.attemptId,
      );
      return true;
    },
  );
  fixture.state.releaseExecutionHold(secondJob.jobId);
  const accepted = fixture.state.retryJob(
    schedule.job.jobId,
    "reusable-recovery",
    false,
  );
  assert.equal(accepted.changed, true);
  assert.equal(accepted.job.state, "queued");

  const historical = await createDomain("2026-08-01T14:10:30.000Z");
  t.after(async () => {
    historical.state.close();
    await rm(historical.root, { recursive: true, force: true });
  });
  const historicalDefinition = applyDefinition(historical, 1);
  const historicalTarget = createCurrentSchedule(
    historical,
    historicalDefinition,
    3,
  );
  const historicalAttempt = claimExpected(
    historical,
    historicalTarget.job.jobId,
  );
  historical.state.reconcileAttemptUnknown(
    historicalAttempt.attemptId,
    historicalAttempt.ownershipFence,
  );
  historical.state.releaseExecutionHold(historicalTarget.job.jobId);
  historical.clock.set("2026-08-01T14:11:30.000Z");
  const historicalBlocker = historical.state.accountDueSchedules()[0];
  assert.equal(historicalBlocker?.occurrence.status, "fired");
  assert.ok(historicalBlocker?.job !== undefined);
  const historicalBlockingJob = historicalBlocker.job;
  reactivateHistoricalExecutionHold(
    historical.databasePath,
    historicalAttempt.attemptId,
  );

  assert.throws(
    () =>
      historical.state.retryJob(
        historicalTarget.job.jobId,
        "historical-overlap-recovery",
        true,
      ),
    (error: unknown) => {
      assert.ok(isQueueDiagnosticError(error));
      assert.equal(error.diagnostic.code, "MANUAL_RETRY_BLOCKED");
      assert.equal(
        error.diagnostic.evidence.blockingJobId,
        historicalBlockingJob.jobId,
      );
      return true;
    },
  );
  assert.equal(
    historical.state.inspectJob(historicalTarget.job.jobId).executionHold
      ?.status,
    "active",
  );
  assert.equal(
    historical.state.inspectJob(historicalTarget.job.jobId).manualRetries
      .length,
    0,
  );
  historical.state.requestCancellation(historicalBlockingJob.jobId);
  const recoveredHistorical = historical.state.retryJob(
    historicalTarget.job.jobId,
    "historical-overlap-recovery",
    true,
  );
  assert.equal(recoveredHistorical.changed, true);
  assert.equal(
    historical.state.inspectJob(historicalTarget.job.jobId).executionHold
      ?.status,
    "released",
  );
});

interface ConcurrentScheduleOperation {
  readonly action: "account" | "retry" | "release";
  readonly jobId?: string;
  readonly recoveryKey?: string;
}

async function raceScheduleOperations(
  fixture: DomainFixture,
  instant: string,
  operations: readonly ConcurrentScheduleOperation[],
): Promise<readonly Record<string, unknown>[]> {
  const control = new Int32Array(new SharedArrayBuffer(4));
  const moduleUrl = new URL("../src/definition-store.js", import.meta.url).href;
  const source = String.raw`
    const { parentPort, workerData } = require("node:worker_threads");
    void (async () => {
      const { openQueueState } = await import(workerData.moduleUrl);
      const state = openQueueState(
        workerData.databasePath,
        {
          hostConfiguration: workerData.hostConfiguration,
          hostConfigurationFile: workerData.hostConfigurationFile,
        },
        { clock: { now: () => new Date(workerData.instant) } },
      );
      const control = new Int32Array(workerData.control);
      const sleeper = new Int32Array(new SharedArrayBuffer(4));
      parentPort.postMessage({ type: "ready" });
      Atomics.wait(control, 0, 0);
      try {
        for (let attempt = 0; attempt < 100; attempt += 1) {
          try {
            if (workerData.operation.action === "account") {
              const decisions = state.accountDueSchedules();
              parentPort.postMessage({
                type: "result",
                action: "account",
                status: decisions[0]?.occurrence.status,
                blockingJobId:
                  decisions[0]?.occurrence.overlapBlocker?.jobId ?? null,
                jobId: decisions[0]?.job?.jobId ?? null,
              });
            } else if (workerData.operation.action === "retry") {
              const recovery = state.retryJob(
                workerData.operation.jobId,
                workerData.operation.recoveryKey,
                false,
              );
              parentPort.postMessage({
                type: "result",
                action: "retry",
                requestJobId: workerData.operation.jobId,
                changed: recovery.changed,
                attemptId: recovery.manualRetry.attemptId,
              });
            } else {
              const release = state.releaseExecutionHold(
                workerData.operation.jobId,
              );
              parentPort.postMessage({
                type: "result",
                action: "release",
                changed: release.changed,
              });
            }
            return;
          } catch (error) {
            const code = error?.diagnostic?.code;
            if (
              code === "SCHEDULE_ACCOUNTING_FAILED" ||
              code === "MANUAL_RETRY_REQUEST_FAILED" ||
              code === "EXECUTION_HOLD_RELEASE_FAILED"
            ) {
              Atomics.wait(sleeper, 0, 0, 5);
              continue;
            }
            parentPort.postMessage({
              type: "result",
              action: workerData.operation.action,
              requestJobId: workerData.operation.jobId,
              code,
              blockingJobId: error?.diagnostic?.evidence?.blockingJobId,
            });
            return;
          }
        }
        throw new Error("concurrent Schedule operation did not settle");
      } finally {
        state.close();
      }
    })().catch((error) => {
      parentPort.postMessage({
        type: "failure",
        message: error instanceof Error ? error.message : String(error),
      });
    });
  `;
  const workers = operations.map(
    (operation) =>
      new Worker(source, {
        eval: true,
        workerData: {
          operation,
          control: control.buffer,
          databasePath: fixture.databasePath,
          hostConfiguration: fixture.configuration,
          hostConfigurationFile: fixture.hostConfigurationFile,
          instant,
          moduleUrl,
        },
      }),
  );
  const observations = workers.map((worker) => {
    let ready!: () => void;
    let resolveResult!: (result: Record<string, unknown>) => void;
    let rejectResult!: (error: Error) => void;
    const readyPromise = new Promise<void>((resolve) => (ready = resolve));
    const resultPromise = new Promise<Record<string, unknown>>(
      (resolve, reject) => {
        resolveResult = resolve;
        rejectResult = reject;
      },
    );
    worker.on("message", (message: unknown) => {
      if (
        typeof message !== "object" ||
        message === null ||
        !("type" in message)
      )
        return;
      const record = message as Record<string, unknown>;
      if (record.type === "ready") ready();
      if (record.type === "result") resolveResult(record);
      if (record.type === "failure" && typeof record.message === "string")
        rejectResult(new Error(record.message));
    });
    worker.once("error", rejectResult);
    worker.once("exit", (code) => {
      if (code !== 0) rejectResult(new Error(`Schedule worker exited ${code}`));
    });
    return { readyPromise, resultPromise };
  });

  try {
    await Promise.all(observations.map(({ readyPromise }) => readyPromise));
    Atomics.store(control, 0, 1);
    Atomics.notify(control, 0, workers.length);
    return await Promise.all(
      observations.map(({ resultPromise }) => resultPromise),
    );
  } finally {
    await Promise.all(workers.map(async (worker) => worker.terminate()));
  }
}

test("concurrent duplicate-effect release and Schedule firing preserve one atomic decision", async (t) => {
  const fixture = await createDomain("2026-08-01T14:30:30.000Z");
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture, 1);
  const first = createCurrentSchedule(fixture, definitionId, 1);
  const attempt = claimExpected(fixture, first.job.jobId);
  fixture.state.reconcileAttemptUnknown(
    attempt.attemptId,
    attempt.ownershipFence,
  );

  const results = await raceScheduleOperations(
    fixture,
    "2026-08-01T14:31:30.000Z",
    [{ action: "account" }, { action: "release", jobId: first.job.jobId }],
  );
  const accounting = results.find(({ action }) => action === "account");
  const release = results.find(({ action }) => action === "release");
  assert.equal(release?.changed, true);
  assert.ok(
    accounting?.status === "fired" || accounting?.status === "overlap_skipped",
  );
  if (accounting.status === "overlap_skipped") {
    assert.equal(accounting.blockingJobId, first.job.jobId);
  } else {
    assert.ok(typeof accounting.jobId === "string");
  }
  assert.equal(
    fixture.state.inspectJob(first.job.jobId).executionHold?.status,
    "released",
  );
  assert.equal(
    jobCountForSchedule(fixture.databasePath, first.occurrence.scheduleId),
    accounting.status === "fired" ? 2 : 1,
  );
});

test("concurrent Schedule firing and fresh recovery serialize to exactly one Schedule effect", async (t) => {
  const fixture = await createDomain("2026-08-01T15:00:30.000Z");
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture, 1);
  const first = createCurrentSchedule(fixture, definitionId, 1);
  const firstAttempt = claimExpected(fixture, first.job.jobId);
  await finalizeFailure(fixture, firstAttempt);

  const results = await raceScheduleOperations(
    fixture,
    "2026-08-01T15:01:30.000Z",
    [
      { action: "account" },
      {
        action: "retry",
        jobId: first.job.jobId,
        recoveryKey: "concurrent-schedule-recovery",
      },
    ],
  );
  const accounting = results.find(({ action }) => action === "account");
  const recovery = results.find(({ action }) => action === "retry");
  assert.ok(accounting !== undefined && recovery !== undefined);
  if (accounting.status === "fired") {
    assert.equal(recovery.code, "MANUAL_RETRY_BLOCKED");
    assert.equal(recovery.blockingJobId, accounting.jobId);
  } else {
    assert.equal(accounting.status, "overlap_skipped");
    assert.equal(accounting.blockingJobId, first.job.jobId);
    assert.equal(recovery.changed, true);
  }

  const database = new DatabaseSync(fixture.databasePath, { readOnly: true });
  try {
    const active = database
      .prepare(
        `SELECT job_id, state FROM jobs
          WHERE schedule_id = ?
            AND state IN ('queued', 'running', 'retry_wait', 'cancel_requested')`,
      )
      .all(first.occurrence.scheduleId);
    assert.equal(active.length, 1);
    assert.equal(
      (
        database
          .prepare(
            "SELECT count(*) AS count FROM schedule_occurrences WHERE schedule_id = ?",
          )
          .get(first.occurrence.scheduleId) as { readonly count: number }
      ).count,
      2,
    );
  } finally {
    database.close();
  }
});

test("concurrent fresh Schedule recoveries admit exactly one effect and preserve the rejected key", async (t) => {
  const fixture = await createDomain("2026-08-01T15:10:30.000Z");
  t.after(async () => {
    fixture.state.close();
    await rm(fixture.root, { recursive: true, force: true });
  });
  const definitionId = applyDefinition(fixture, 1);
  const first = createCurrentSchedule(fixture, definitionId, 1);
  await finalizeFailure(fixture, claimExpected(fixture, first.job.jobId));
  fixture.clock.set("2026-08-01T15:11:30.000Z");
  const second = fixture.state.accountDueSchedules()[0];
  assert.equal(second?.occurrence.status, "fired");
  assert.ok(second?.job !== undefined);
  await finalizeFailure(fixture, claimExpected(fixture, second.job.jobId));

  const keys = new Map([
    [first.job.jobId, "concurrent-first-recovery"],
    [second.job.jobId, "concurrent-second-recovery"],
  ]);
  const results = await raceScheduleOperations(
    fixture,
    "2026-08-01T15:11:30.000Z",
    [...keys].map(([jobId, recoveryKey]) => ({
      action: "retry" as const,
      jobId,
      recoveryKey,
    })),
  );
  const accepted = results.find(({ changed }) => changed === true);
  const rejected = results.find(({ code }) => code === "MANUAL_RETRY_BLOCKED");
  assert.ok(accepted !== undefined && rejected !== undefined);
  assert.equal(rejected.blockingJobId, accepted.requestJobId);
  assert.notEqual(rejected.requestJobId, accepted.requestJobId);

  fixture.state.requestCancellation(accepted.requestJobId as string);
  const recovered = fixture.state.retryJob(
    rejected.requestJobId as string,
    keys.get(rejected.requestJobId as string) as string,
    false,
  );
  assert.equal(recovered.changed, true);
});
