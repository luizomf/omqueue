import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import type { TerminalAttemptPacket } from "../src/attempt-protocol.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  openQueueState,
  type ClaimedAttempt,
  type QueueClock,
} from "../src/definition-store.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
import {
  ensureOutputArtifactDirectory,
  outputArtifactPath,
} from "../src/output.js";
import {
  prepareResultArtifactPath,
  validateResultPublication,
} from "../src/result.js";
import { parseScheduleApplyPayload } from "../src/schedule.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";

class ControlledClock implements QueueClock {
  constructor(private instant: Date) {}

  now(): Date {
    return new Date(this.instant);
  }

  set(instant: string): void {
    this.instant = new Date(instant);
  }
}

function definitionDocument(concurrencyKey?: string, maxAttempts = 1) {
  return parseDefinitionApplyPayload({
    command: {
      executable: process.execPath,
      arguments: ["fixture"],
      workingDirectory: tmpdir(),
    },
    triggerInputSchema: true,
    resourceLimits: {
      triggerInputBytes: 4096,
      attemptOutputBytes: 4096,
      resultArtifactBytes: 4096,
    },
    retryPolicy: { maxAttempts },
    ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
  });
}

async function createDomain(clock: QueueClock) {
  const root = await mkdtemp(join(tmpdir(), "omqueue-job-list-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  await chmod(stateRoot, 0o700);
  const migration = await runQueueMigrationGate(stateRoot);
  const state = openQueueState(
    migration.databasePath,
    {
      hostConfiguration: {
        ...DEFAULT_HOST_CONFIGURATION,
        dispatcher: { capacity: 10 },
      },
      hostConfigurationFile: join(root, "config.json"),
    },
    { clock },
  );
  return { root, stateRoot, state };
}

function acceptedJobId(
  result: ReturnType<ReturnType<typeof openQueueState>["triggerJob"]>,
): string {
  assert.equal(result.kind, "accepted");
  if (result.kind !== "accepted") assert.fail("expected accepted Trigger");
  return result.job.jobId;
}

async function finalizeAttempt(
  stateRoot: string,
  state: ReturnType<typeof openQueueState>,
  claimed: ClaimedAttempt,
  finishedAt: string,
  outcome: "success" | "failure",
  resultBytes?: Buffer,
): Promise<void> {
  await ensureOutputArtifactDirectory(stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stdout),
      Buffer.alloc(0),
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stderr),
      Buffer.alloc(0),
      { mode: 0o600 },
    ),
  ]);
  let result: TerminalAttemptPacket["result"] = null;
  if (resultBytes !== undefined) {
    const publication = await prepareResultArtifactPath(
      stateRoot,
      claimed.resultArtifact,
    );
    await writeFile(publication.stagingPath, resultBytes, { mode: 0o600 });
    await rename(publication.stagingPath, publication.path);
    const validation = await validateResultPublication(
      publication,
      claimed.resultArtifactByteLimit,
    );
    assert.ok(validation.valid && validation.result !== null);
    result = validation.result;
  }
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt,
    outcomeCode:
      outcome === "success" ? "COMMAND_SUCCEEDED" : "COMMAND_EXITED_NONZERO",
    exitCode: outcome === "success" ? 0 : 7,
    exitSignal: null,
    diagnostic:
      outcome === "success"
        ? "Command exited successfully."
        : "Command exited with status 7.",
    output: {
      stdout: { artifactId: claimed.outputArtifacts.stdout, totalBytes: 0 },
      stderr: { artifactId: claimed.outputArtifacts.stderr, totalBytes: 0 },
    },
    result,
  };
  assert.equal(state.finalizeAttempt(packet), "finalized");
}

test("SQLite Job list filters current state with OR semantics", async (t) => {
  const clock = new ControlledClock(new Date("2026-07-29T11:00:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const runningId = acceptedJobId(
    domain.state.triggerJob(definition.definitionId, "running", null),
  );
  assert.ok(domain.state.claimNextQueuedJob() !== undefined);
  const queuedId = acceptedJobId(
    domain.state.triggerJob(definition.definitionId, "queued", null),
  );

  assert.deepEqual(
    domain.state
      .listJobs(20, undefined, ["running"])
      .jobs.map((job) => job.jobId),
    [runningId],
  );
  assert.deepEqual(
    new Set(
      domain.state
        .listJobs(20, undefined, ["queued", "running"])
        .jobs.map((job) => job.jobId),
    ),
    new Set([queuedId, runningId]),
  );
});

test("SQLite Job list filters the exact captured Concurrency key with state AND semantics", async (t) => {
  const clock = new ControlledClock(new Date("2026-07-29T11:30:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const playback = domain.state.applyDefinition(
    definitionDocument("omnews-tts-playback"),
  );
  const similar = domain.state.applyDefinition(
    definitionDocument("omnews-tts-playback-other"),
  );
  domain.state.enableDefinition(playback.definitionId);
  domain.state.enableDefinition(similar.definitionId);

  const playbackIds: string[] = [];
  for (let index = 0; index < 117; index += 1) {
    playbackIds.push(
      acceptedJobId(
        domain.state.triggerJob(
          playback.definitionId,
          `playback-${index}`,
          null,
        ),
      ),
    );
  }
  const running = domain.state.claimNextQueuedJob();
  assert.ok(running !== undefined);

  assert.deepEqual(
    domain.state
      .listJobs(200, undefined, ["running"], "omnews-tts-playback")
      .jobs.map((job) => job.jobId),
    [running.jobId],
  );
  const active = domain.state.listJobs(
    200,
    undefined,
    ["queued", "running"],
    "omnews-tts-playback",
  );
  assert.equal(active.jobs.length, 117);
  assert.deepEqual(
    new Set(active.jobs.map((job) => job.jobId)),
    new Set(playbackIds),
  );
  const similarId = acceptedJobId(
    domain.state.triggerJob(similar.definitionId, "similar-key", null),
  );
  assert.ok(domain.state.claimNextQueuedJob() !== undefined);
  assert.equal(
    domain.state
      .listJobs(200, undefined, undefined, "omnews-tts-playback")
      .jobs.some((job) => job.jobId === similarId),
    false,
  );
  assert.deepEqual(
    domain.state.listJobs(50, undefined, undefined, "unmatched-valid-key"),
    { jobs: [], hasMore: false, nextCursor: undefined },
  );
  for (const invalidKey of ["", "invalid\0key", "invalid\ud800key"]) {
    assert.throws(
      () => domain.state.listJobs(50, undefined, undefined, invalidKey),
      (error: unknown) =>
        error instanceof Error &&
        "diagnostic" in error &&
        (error as { readonly diagnostic: { readonly code: string } }).diagnostic
          .code === "JOB_LIST_INVALID_FILTER",
    );
  }

  domain.state.disableDefinition(playback.definitionId);
  const revised = domain.state.applyDefinition({
    ...definitionDocument("revised-key"),
    definitionId: playback.definitionId,
    baseRevision: 1,
  });
  assert.equal(revised.revision, 2);
  domain.state.enableDefinition(playback.definitionId);
  const revisedJob = acceptedJobId(
    domain.state.triggerJob(playback.definitionId, "revised-job", null),
  );
  assert.equal(
    domain.state
      .listJobs(200, undefined, undefined, "omnews-tts-playback")
      .jobs.some((job) => job.jobId === revisedJob),
    false,
  );
  assert.equal(
    domain.state.listJobs(200, undefined, undefined, "omnews-tts-playback").jobs
      .length,
    117,
  );
  assert.deepEqual(
    domain.state
      .listJobs(20, undefined, undefined, "revised-key")
      .jobs.map((job) => job.jobId),
    [revisedJob],
  );
});

test("SQLite Job list filters exact immutable Labels and composes with state and Concurrency key", async (t) => {
  const clock = new ControlledClock(new Date("2026-07-29T11:45:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const shared = domain.state.applyDefinition(
    definitionDocument("shared-resource"),
  );
  const other = domain.state.applyDefinition(
    definitionDocument("other-resource"),
  );
  domain.state.enableDefinition(shared.definitionId);
  domain.state.enableDefinition(other.definitionId);

  const exactQueued = acceptedJobId(
    domain.state.triggerJob(shared.definitionId, "exact-queued", null, "Café"),
  );
  const exactCancelled = acceptedJobId(
    domain.state.triggerJob(
      shared.definitionId,
      "exact-cancelled",
      null,
      "Café",
    ),
  );
  domain.state.requestCancellation(exactCancelled);
  const duplicateOtherKey = acceptedJobId(
    domain.state.triggerJob(other.definitionId, "exact-other", null, "Café"),
  );
  const decomposed = acceptedJobId(
    domain.state.triggerJob(shared.definitionId, "decomposed", null, "Café"),
  );
  const differentCase = acceptedJobId(
    domain.state.triggerJob(
      shared.definitionId,
      "different-case",
      null,
      "café",
    ),
  );
  const padded = acceptedJobId(
    domain.state.triggerJob(shared.definitionId, "padded", null, "  Café  "),
  );
  acceptedJobId(
    domain.state.triggerJob(shared.definitionId, "unlabeled", null),
  );

  assert.deepEqual(
    new Set(
      domain.state
        .listJobs(20, undefined, undefined, undefined, "Café")
        .jobs.map((job) => job.jobId),
    ),
    new Set([exactQueued, exactCancelled, duplicateOtherKey]),
  );
  assert.deepEqual(
    domain.state
      .listJobs(20, undefined, undefined, undefined, "Café")
      .jobs.map((job) => job.jobId),
    [decomposed],
  );
  assert.deepEqual(
    domain.state
      .listJobs(20, undefined, undefined, undefined, "café")
      .jobs.map((job) => job.jobId),
    [differentCase],
  );
  assert.deepEqual(
    domain.state
      .listJobs(20, undefined, undefined, undefined, "  Café  ")
      .jobs.map((job) => job.jobId),
    [padded],
  );
  assert.deepEqual(
    new Set(
      domain.state
        .listJobs(
          20,
          undefined,
          ["queued", "cancelled"],
          "shared-resource",
          "Café",
        )
        .jobs.map((job) => job.jobId),
    ),
    new Set([exactQueued, exactCancelled]),
  );
  assert.deepEqual(
    domain.state
      .listJobs(20, undefined, ["queued"], "shared-resource", "Café")
      .jobs.map((job) => job.jobId),
    [exactQueued],
  );
  assert.deepEqual(
    domain.state.listJobs(20, undefined, undefined, undefined, "unmatched"),
    { jobs: [], hasMore: false, nextCursor: undefined },
  );
  assert.deepEqual(
    domain.state.listJobs(20, undefined, undefined, undefined, "é".repeat(128)),
    { jobs: [], hasMore: false, nextCursor: undefined },
  );

  for (const invalidLabel of [
    "",
    " \u0085\uFEFF",
    "invalid\0label",
    "invalid\ud800label",
    "x".repeat(257),
    null as unknown as string,
  ]) {
    assert.throws(
      () =>
        domain.state.listJobs(
          20,
          undefined,
          undefined,
          undefined,
          invalidLabel,
        ),
      (error: unknown) =>
        error instanceof Error &&
        "diagnostic" in error &&
        (error as { readonly diagnostic: { readonly code: string } }).diagnostic
          .code === "JOB_LIST_INVALID_FILTER",
    );
  }

  clock.set("2026-07-29T11:50:00.000Z");
  const existingOlder = acceptedJobId(
    domain.state.triggerJob(
      shared.definitionId,
      "label-existing-older",
      null,
      "Paged",
    ),
  );
  domain.state.requestCancellation(existingOlder);
  clock.set("2026-07-29T12:00:00.000Z");
  const enteringOlder = acceptedJobId(
    domain.state.triggerJob(shared.definitionId, "label-enters", null, "Paged"),
  );
  clock.set("2026-07-29T13:00:00.000Z");
  const firstMatch = acceptedJobId(
    domain.state.triggerJob(shared.definitionId, "label-first", null, "Paged"),
  );
  domain.state.requestCancellation(firstMatch);
  const firstPage = domain.state.listJobs(
    1,
    undefined,
    ["cancelled"],
    "shared-resource",
    "Paged",
  );
  assert.deepEqual(
    firstPage.jobs.map((job) => job.jobId),
    [firstMatch],
  );
  assert.ok(firstPage.nextCursor !== undefined);

  clock.set("2026-07-29T14:00:00.000Z");
  const insertedNewer = acceptedJobId(
    domain.state.triggerJob(shared.definitionId, "label-newer", null, "Paged"),
  );
  domain.state.requestCancellation(insertedNewer);
  domain.state.requestCancellation(enteringOlder);
  const secondPage = domain.state.listJobs(
    2,
    firstPage.nextCursor,
    ["cancelled"],
    "shared-resource",
    "Paged",
  );
  assert.deepEqual(
    secondPage.jobs.map((job) => job.jobId),
    [enteringOlder, existingOlder],
  );
  assert.equal(
    secondPage.jobs.some((job) => job.jobId === insertedNewer),
    false,
  );
});

test("SQLite Job list covers every public state and reevaluates membership between pages", async (t) => {
  const clock = new ControlledClock(new Date("2026-07-29T12:00:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const ordinary = domain.state.applyDefinition(definitionDocument());
  const retrying = domain.state.applyDefinition(
    definitionDocument(undefined, 2),
  );
  domain.state.enableDefinition(ordinary.definitionId);
  domain.state.enableDefinition(retrying.definitionId);
  assert.deepEqual(domain.state.listJobs(20, undefined, ["succeeded"]), {
    jobs: [],
    hasMore: false,
    nextCursor: undefined,
  });
  const submit = (key: string, definitionId = ordinary.definitionId) =>
    acceptedJobId(domain.state.triggerJob(definitionId, key, null));
  const claim = () => {
    const claimed = domain.state.claimNextQueuedJob();
    assert.ok(claimed !== undefined);
    return claimed;
  };

  const succeeded = submit("state-succeeded");
  await finalizeAttempt(
    domain.stateRoot,
    domain.state,
    claim(),
    "2026-07-29T12:00:01.000Z",
    "success",
  );
  const failed = submit("state-failed");
  await finalizeAttempt(
    domain.stateRoot,
    domain.state,
    claim(),
    "2026-07-29T12:00:02.000Z",
    "failure",
  );
  const retryWait = submit("state-retry-wait", retrying.definitionId);
  await finalizeAttempt(
    domain.stateRoot,
    domain.state,
    claim(),
    "2026-07-29T12:00:03.000Z",
    "failure",
  );
  const unknown = submit("state-unknown");
  const unknownAttempt = claim();
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      unknownAttempt.attemptId,
      unknownAttempt.ownershipFence,
    ),
    true,
  );
  const cancelRequested = submit("state-cancel-requested");
  claim();
  assert.equal(domain.state.requestCancellation(cancelRequested).changed, true);
  const running = submit("state-running");
  claim();
  const cancelled = submit("state-cancelled");
  assert.equal(domain.state.requestCancellation(cancelled).changed, true);
  const queued = submit("state-queued");

  const expected = {
    queued,
    running,
    retry_wait: retryWait,
    succeeded,
    failed,
    cancel_requested: cancelRequested,
    cancelled,
    unknown,
  } as const;
  for (const [state, jobId] of Object.entries(expected)) {
    const page = domain.state.listJobs(20, undefined, [
      state as keyof typeof expected,
    ]);
    assert.deepEqual(
      page.jobs.map((job) => job.jobId),
      [jobId],
      state,
    );
    assert.equal(page.hasMore, false);
  }
  assert.deepEqual(
    new Set(
      domain.state
        .listJobs(20, undefined, ["queued", "running", "failed"])
        .jobs.map((job) => job.jobId),
    ),
    new Set([queued, running, failed]),
  );
  clock.set("2026-07-29T13:00:00.000Z");
  const enteringOlder = submit("state-enters-between-pages");
  clock.set("2026-07-29T14:00:00.000Z");
  const newerCancelled = submit("state-newer-cancelled");
  domain.state.requestCancellation(newerCancelled);
  const firstCancelled = domain.state.listJobs(1, undefined, ["cancelled"]);
  assert.deepEqual(
    firstCancelled.jobs.map((job) => job.jobId),
    [newerCancelled],
  );
  assert.ok(firstCancelled.nextCursor !== undefined);
  domain.state.requestCancellation(enteringOlder);
  const secondCancelled = domain.state.listJobs(1, firstCancelled.nextCursor, [
    "cancelled",
  ]);
  assert.deepEqual(
    secondCancelled.jobs.map((job) => job.jobId),
    [enteringOlder],
  );

  clock.set("2026-07-29T15:00:00.000Z");
  const leavingIds = [
    submit("state-leaves-1"),
    submit("state-leaves-2"),
    submit("state-leaves-3"),
  ]
    .sort()
    .reverse();
  const firstQueued = domain.state.listJobs(1, undefined, ["queued"]);
  assert.deepEqual(
    firstQueued.jobs.map((job) => job.jobId),
    leavingIds.slice(0, 1),
  );
  assert.ok(firstQueued.nextCursor !== undefined);
  domain.state.requestCancellation(leavingIds[1] as string);
  const secondQueued = domain.state.listJobs(2, firstQueued.nextCursor, [
    "queued",
  ]);
  assert.equal(
    secondQueued.jobs.some((job) => job.jobId === leavingIds[1]),
    false,
  );
  assert.equal(
    secondQueued.jobs.some((job) => job.jobId === leavingIds[2]),
    true,
  );
});

test("SQLite Job list exposes only the highest persisted Attempt and compact artifact identities", async (t) => {
  const clock = new ControlledClock(new Date("2026-07-29T12:00:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const noAttemptId = acceptedJobId(
    domain.state.triggerJob(definition.definitionId, "no-attempt", {
      privateInput: "excluded",
    }),
  );
  domain.state.requestCancellation(noAttemptId);
  const noAttempt = domain.state
    .listJobs(20)
    .jobs.find((job) => job.jobId === noAttemptId);
  assert.equal(noAttempt?.latestAttempt, null);
  assert.equal("label" in (noAttempt ?? {}), false);

  clock.set("2026-07-29T12:01:00.000Z");
  const jobId = acceptedJobId(
    domain.state.triggerJob(
      definition.definitionId,
      "attempt-summary",
      { privateInput: "excluded" },
      "Observed Job",
    ),
  );
  const firstClaim = domain.state.claimNextQueuedJob();
  assert.ok(firstClaim !== undefined);
  assert.equal(firstClaim.jobId, jobId);
  const active = domain.state
    .listJobs(20)
    .jobs.find((job) => job.jobId === jobId);
  assert.equal(active?.label, "Observed Job");
  assert.deepEqual(active?.latestAttempt, {
    attemptId: firstClaim.attemptId,
    attemptNumber: 1,
    state: "running",
    claimedAt: "2026-07-29T12:01:00.000Z",
    stdoutArtifactId: firstClaim.outputArtifacts.stdout,
    stderrArtifactId: firstClaim.outputArtifacts.stderr,
  });

  await finalizeAttempt(
    domain.stateRoot,
    domain.state,
    firstClaim,
    "2026-07-29T12:01:01.000Z",
    "failure",
  );
  const failed = domain.state
    .listJobs(20)
    .jobs.find((job) => job.jobId === jobId);
  assert.deepEqual(failed?.latestAttempt, {
    attemptId: firstClaim.attemptId,
    attemptNumber: 1,
    state: "failed",
    claimedAt: "2026-07-29T12:01:00.000Z",
    finishedAt: "2026-07-29T12:01:01.000Z",
    outcomeCode: "COMMAND_EXITED_NONZERO",
    stdoutArtifactId: firstClaim.outputArtifacts.stdout,
    stderrArtifactId: firstClaim.outputArtifacts.stderr,
  });

  clock.set("2026-07-29T12:02:00.000Z");
  const reserved = domain.state.retryJob(jobId, "reserved-recovery", false);
  assert.equal(reserved.manualRetry.attemptNumber, 2);
  assert.equal(reserved.manualRetry.claimedAt, null);
  assert.equal(
    domain.state.listJobs(20).jobs.find((job) => job.jobId === jobId)
      ?.latestAttempt?.attemptId,
    firstClaim.attemptId,
  );

  const secondClaim = domain.state.claimNextQueuedJob();
  assert.ok(secondClaim !== undefined);
  assert.equal(secondClaim.attemptId, reserved.manualRetry.attemptId);
  assert.equal(
    domain.state.listJobs(20).jobs.find((job) => job.jobId === jobId)
      ?.latestAttempt?.attemptNumber,
    2,
  );
  await finalizeAttempt(
    domain.stateRoot,
    domain.state,
    secondClaim,
    "2026-07-29T12:02:01.000Z",
    "success",
    Buffer.from("opaque result"),
  );
  const terminal = domain.state
    .listJobs(20)
    .jobs.find((job) => job.jobId === jobId);
  assert.deepEqual(terminal?.latestAttempt, {
    attemptId: secondClaim.attemptId,
    attemptNumber: 2,
    state: "succeeded",
    claimedAt: "2026-07-29T12:02:00.000Z",
    finishedAt: "2026-07-29T12:02:01.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    stdoutArtifactId: secondClaim.outputArtifacts.stdout,
    stderrArtifactId: secondClaim.outputArtifacts.stderr,
    resultArtifactId: secondClaim.resultArtifact,
  });
  assert.deepEqual(Object.keys(terminal?.latestAttempt ?? {}).sort(), [
    "attemptId",
    "attemptNumber",
    "claimedAt",
    "finishedAt",
    "outcomeCode",
    "resultArtifactId",
    "state",
    "stderrArtifactId",
    "stdoutArtifactId",
  ]);
  const serialized = JSON.stringify(terminal);
  for (const excluded of [
    "privateInput",
    "attempts",
    "output",
    "preview",
    "diagnostic",
    "sha256",
    "path",
  ]) {
    assert.equal(
      serialized.toLowerCase().includes(excluded.toLowerCase()),
      false,
    );
  }
});

test("SQLite Job list is compact, newest-first, capped, and keyset-stable across newer inserts", async (t) => {
  const clock = new ControlledClock(new Date("2026-07-29T12:00:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const withoutKey = domain.state.applyDefinition(definitionDocument());
  const withKey = domain.state.applyDefinition(
    definitionDocument("shared-resource"),
  );
  domain.state.enableDefinition(withoutKey.definitionId);
  domain.state.enableDefinition(withKey.definitionId);

  const tiedIds = [
    acceptedJobId(
      domain.state.triggerJob(
        withoutKey.definitionId,
        "same-time-1",
        { secret: "excluded" },
        'Daily\n"work"',
      ),
    ),
    acceptedJobId(
      domain.state.triggerJob(withKey.definitionId, "same-time-2", {
        secret: "excluded",
      }),
    ),
    acceptedJobId(
      domain.state.triggerJob(withoutKey.definitionId, "same-time-3", {
        secret: "excluded",
      }),
    ),
  ];
  const expectedTies = [...tiedIds].sort().reverse();
  const first = domain.state.listJobs(2);
  assert.deepEqual(
    first.jobs.map((job) => job.jobId),
    expectedTies.slice(0, 2),
  );
  assert.equal(first.hasMore, true);
  assert.deepEqual(first.nextCursor, {
    createdAt: "2026-07-29T12:00:00.000Z",
    jobId: expectedTies[1],
  });
  const allRows = domain.state.listJobs(20).jobs;
  const labeledRow = allRows.find((job) => job.jobId === tiedIds[0]);
  const unlabeledRow = allRows.find((job) => job.jobId === tiedIds[2]);
  assert.equal(labeledRow?.label, 'Daily\n"work"');
  assert.equal("label" in (unlabeledRow ?? {}), false);
  assert.ok(allRows.every((job) => job.latestAttempt === null));
  assert.deepEqual(Object.keys(labeledRow ?? {}).sort(), [
    "concurrencyKey",
    "createdAt",
    "definitionId",
    "definitionRevision",
    "jobId",
    "label",
    "latestAttempt",
    "origin",
    "queuedAt",
    "state",
  ]);
  assert.deepEqual(
    first.jobs.map((job) => job.origin),
    [{ kind: "manual" }, { kind: "manual" }],
  );
  assert.equal(
    domain.state.listJobs(20).jobs.some((job) => job.concurrencyKey === null),
    true,
  );
  assert.equal(
    domain.state
      .listJobs(20)
      .jobs.some((job) => job.concurrencyKey === "shared-resource"),
    true,
  );

  clock.set("2026-07-29T12:01:00.000Z");
  const newerId = acceptedJobId(
    domain.state.triggerJob(withKey.definitionId, "newer-between-pages", {}),
  );
  const second = domain.state.listJobs(2, first.nextCursor);
  assert.deepEqual(
    second.jobs.map((job) => job.jobId),
    expectedTies.slice(2),
  );
  assert.equal(second.hasMore, false);
  assert.equal(second.nextCursor, undefined);
  assert.equal(
    second.jobs.some((job) => job.jobId === newerId),
    false,
  );
  assert.equal(
    new Set([...first.jobs, ...second.jobs].map((job) => job.jobId)).size,
    tiedIds.length,
  );

  const schedule = domain.state.applySchedule(
    parseScheduleApplyPayload({
      label: "Scheduled Job",
      definitionId: withoutKey.definitionId,
      triggerInput: { privateScheduleInput: "excluded" },
      timeZone: "UTC",
      at: "2026-07-29T12:01:00.000Z",
      latePolicy: "skip",
    }),
  );
  domain.state.enableSchedule(schedule.scheduleId);
  const accounted = domain.state.accountDueSchedules();
  assert.equal(accounted.length, 1);
  assert.ok(accounted[0]?.job !== undefined);
  const scheduledRow = domain.state
    .listJobs(20)
    .jobs.find((job) => job.jobId === accounted[0]?.job?.jobId);
  assert.deepEqual(scheduledRow?.origin, { kind: "schedule" });
  assert.equal(scheduledRow?.label, "Scheduled Job");
  assert.deepEqual(
    domain.state
      .listJobs(20, undefined, undefined, undefined, "Scheduled Job")
      .jobs.map((job) => job.jobId),
    [accounted[0]?.job?.jobId],
  );
  assert.equal(
    JSON.stringify(scheduledRow).includes("privateScheduleInput"),
    false,
  );

  clock.set("2026-07-29T12:02:00.000Z");
  for (let index = 0; index < 201; index += 1) {
    acceptedJobId(
      domain.state.triggerJob(withoutKey.definitionId, `cap-${index}`, index),
    );
  }
  const capped = domain.state.listJobs(999);
  assert.equal(capped.jobs.length, 200);
  assert.equal(capped.hasMore, true);
});
