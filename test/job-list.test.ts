import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { openQueueState, type QueueClock } from "../src/definition-store.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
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

function definitionDocument(concurrencyKey?: string) {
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
    retryPolicy: { maxAttempts: 1 },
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
      hostConfiguration: DEFAULT_HOST_CONFIGURATION,
      hostConfigurationFile: join(root, "config.json"),
    },
    { clock },
  );
  return { root, state };
}

function acceptedJobId(
  result: ReturnType<ReturnType<typeof openQueueState>["triggerJob"]>,
): string {
  assert.equal(result.kind, "accepted");
  if (result.kind !== "accepted") assert.fail("expected accepted Trigger");
  return result.job.jobId;
}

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
      domain.state.triggerJob(withoutKey.definitionId, "same-time-1", {
        secret: "excluded",
      }),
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
  assert.deepEqual(Object.keys(first.jobs[0] ?? {}).sort(), [
    "concurrencyKey",
    "createdAt",
    "definitionId",
    "definitionRevision",
    "jobId",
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
