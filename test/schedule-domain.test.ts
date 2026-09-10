import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { Worker } from "node:worker_threads";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  DefinitionProtectionError,
  openQueueState,
} from "../src/definition-store.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
import {
  canonicalizeCron,
  cronMatchesCalendarMinute,
  enumerateRecurringScheduleCandidates,
  parseScheduleApplyDocument,
  parseScheduleApplyPayload,
  resolveScheduleCalendarMinute,
  scheduleCalendarMinuteAt,
  type ScheduleCalendarMinute,
} from "../src/schedule.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";

function definitionDocument() {
  return parseDefinitionApplyPayload({
    command: {
      executable: process.execPath,
      arguments: ["--version"],
      workingDirectory: tmpdir(),
    },
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      properties: { count: { type: "integer" } },
      required: ["count"],
      additionalProperties: false,
    },
    resourceLimits: {
      triggerInputBytes: 128,
      attemptOutputBytes: 1024,
      resultArtifactBytes: 1024,
    },
    retryPolicy: { maxAttempts: 1 },
  });
}

function scheduleDocument(
  definitionId: string,
  overrides: Readonly<Record<string, unknown>> = {},
) {
  return parseScheduleApplyPayload({
    definitionId,
    triggerInput: { count: 1 },
    timeZone: "America/Sao_Paulo",
    cron: "*/15 0 1,2 1-2 7",
    ...overrides,
  });
}

class ControlledClock {
  constructor(private instant: Date) {}

  now(): Date {
    return new Date(this.instant);
  }

  set(instant: string): void {
    this.instant = new Date(instant);
  }
}

async function createDomain(clock?: ControlledClock) {
  const root = await mkdtemp(join(tmpdir(), "omqueue-schedule-domain-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  await chmod(stateRoot, 0o700);
  const migration = await runQueueMigrationGate(stateRoot);
  const state = openQueueState(
    migration.databasePath,
    {
      hostConfiguration: JSON.parse(
        JSON.stringify(DEFAULT_HOST_CONFIGURATION),
      ) as typeof DEFAULT_HOST_CONFIGURATION,
      hostConfigurationFile: join(root, "config.json"),
    },
    clock === undefined ? {} : { clock },
  );
  return { root, databasePath: migration.databasePath, state };
}

async function accountWithConcurrentWorkers(
  databasePath: string,
  hostConfigurationFile: string,
  instant: string,
): Promise<readonly number[]> {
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
            const accounted = state.accountDueSchedules();
            parentPort.postMessage({ type: "result", count: accounted.length });
            return;
          } catch (error) {
            if (error?.diagnostic?.code !== "SCHEDULE_ACCOUNTING_FAILED") {
              throw error;
            }
            Atomics.wait(sleeper, 0, 0, 5);
          }
        }
        throw new Error("concurrent Schedule accounting did not settle");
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
  const workers = Array.from(
    { length: 2 },
    () =>
      new Worker(source, {
        eval: true,
        workerData: {
          control: control.buffer,
          databasePath,
          hostConfiguration: JSON.parse(
            JSON.stringify(DEFAULT_HOST_CONFIGURATION),
          ),
          hostConfigurationFile,
          instant,
          moduleUrl,
        },
      }),
  );
  const observations = workers.map((worker) => {
    let ready!: () => void;
    let resolveResult!: (count: number) => void;
    let rejectResult!: (error: Error) => void;
    const readyPromise = new Promise<void>((resolve) => {
      ready = resolve;
    });
    const resultPromise = new Promise<number>((resolve, reject) => {
      resolveResult = resolve;
      rejectResult = reject;
    });
    worker.on("message", (message: unknown) => {
      if (
        typeof message !== "object" ||
        message === null ||
        !("type" in message)
      ) {
        return;
      }
      const record = message as Record<string, unknown>;
      if (record.type === "ready") ready();
      if (record.type === "result" && typeof record.count === "number") {
        resolveResult(record.count);
      }
      if (record.type === "failure" && typeof record.message === "string") {
        rejectResult(new Error(record.message));
      }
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

function counts(databasePath: string) {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const count = (sql: string): number =>
      (database.prepare(sql).get() as { readonly count: number }).count;
    return {
      schedules: count("SELECT count(*) AS count FROM schedules"),
      revisions: count("SELECT count(*) AS count FROM schedule_revisions"),
      scheduleEvents: count(
        "SELECT count(*) AS count FROM queue_events WHERE schedule_id IS NOT NULL",
      ),
      occurrences: count("SELECT count(*) AS count FROM schedule_occurrences"),
      jobs: count("SELECT count(*) AS count FROM jobs"),
      attempts: count("SELECT count(*) AS count FROM attempts"),
    };
  } finally {
    database.close();
  }
}

function assertCode(code: string) {
  return (error: unknown): boolean =>
    isQueueDiagnosticError(error) && error.diagnostic.code === code;
}

test("Schedule apply parsing canonicalizes instants, zones, cron, and default Late policy", () => {
  const recurring = parseScheduleApplyPayload({
    definitionId: "definition-1",
    triggerInput: { b: 2, a: 1 },
    timeZone: "America/Sao_Paulo",
    cron: "*/15 0 1,2 1-2 7",
  });
  assert.equal(recurring.cron, "0,15,30,45 0 1,2 1,2 0");
  assert.equal(recurring.timeZone, "America/Sao_Paulo");
  assert.equal(recurring.latePolicy, "skip");

  const oneTime = parseScheduleApplyPayload({
    definitionId: "definition-1",
    triggerInput: null,
    timeZone: "UTC",
    at: "2026-08-01T09:30:00-03:00",
    latePolicy: "fire_once",
  });
  assert.equal(oneTime.at, "2026-08-01T12:30:00.000Z");
  assert.equal(oneTime.latePolicy, "fire_once");

  const calendarDayMarkers = parseScheduleApplyPayload({
    definitionId: "definition-1",
    triggerInput: null,
    timeZone: "UTC",
    cron: "0 0 */2 * */2",
  });
  assert.equal(calendarDayMarkers.cron, "0 0 */2 * */2");
  const restrictedFullDayRange = parseScheduleApplyPayload({
    definitionId: "definition-1",
    triggerInput: null,
    timeZone: "UTC",
    cron: "0 0 1-31 * 0-7",
  });
  assert.notEqual(restrictedFullDayRange.cron?.split(" ")[2], "*");
  assert.notEqual(restrictedFullDayRange.cron?.split(" ")[4], "*");

  for (const document of [
    { ...recurring, unknown: true },
    { ...recurring, at: "2026-08-01T00:00:00Z" },
    { ...recurring, cron: "0 0 1 1" },
    { ...recurring, cron: "0 0 * JAN *" },
    { ...recurring, cron: "0 0 * * 8" },
    { ...oneTime, at: "2026-02-30T00:00:00Z" },
    { ...oneTime, at: "2026-08-01T12:30:45Z" },
    { ...oneTime, at: "2026-08-01T12:30:00.001Z" },
    { ...oneTime, timeZone: "Not/A_Zone" },
    { ...oneTime, timeZone: "+01:00" },
  ]) {
    assert.throws(
      () => parseScheduleApplyPayload(document),
      assertCode("SCHEDULE_APPLY_INVALID"),
    );
  }
  assert.throws(
    () =>
      parseScheduleApplyDocument(
        '{"definitionId":"d","definitionId":"e","triggerInput":null,"timeZone":"UTC","cron":"* * * * *"}',
      ),
    assertCode("SCHEDULE_APPLY_INVALID"),
  );
});

test("Schedule Label parsing preserves exact bounded Unicode and omission", () => {
  const base = {
    definitionId: "definition-1",
    triggerInput: null,
    timeZone: "UTC",
    cron: "0 0 * * *",
  };
  const unlabeled = parseScheduleApplyPayload(base);
  assert.equal(Object.hasOwn(unlabeled, "label"), false);

  const label = "  Café e\u0301  ";
  const labeled = parseScheduleApplyPayload({ ...base, label });
  assert.equal(
    (labeled as unknown as { readonly label?: string }).label,
    label,
  );
});

test("Schedule Label validation rejects unsafe forms at the bounded field path", () => {
  const base = {
    definitionId: "definition-1",
    triggerInput: null,
    timeZone: "UTC",
    cron: "0 0 * * *",
  };
  const boundary = "é".repeat(128);
  assert.equal(
    parseScheduleApplyPayload({ ...base, label: boundary }).label,
    boundary,
  );

  for (const label of [
    "",
    " \t\n\u3000",
    "\u0085",
    "\ud800",
    "contains\0null",
    "é".repeat(129),
    null,
  ]) {
    assert.throws(
      () => parseScheduleApplyPayload({ ...base, label }),
      (error: unknown) => {
        assert.ok(isQueueDiagnosticError(error));
        assert.equal(error.diagnostic.code, "SCHEDULE_APPLY_INVALID");
        assert.equal(error.diagnostic.evidence.path, "/label");
        assert.ok(error.diagnostic.nextAction.length > 0);
        assert.ok(error.diagnostic.nextAction.length <= 256);
        return true;
      },
    );
  }
});

test("cron grammar boundaries and traditional day-field OR semantics are deterministic", () => {
  assert.equal(
    canonicalizeCron("0,15,30,45 9-17/2 1-31 1,6,12 0,7"),
    "0,15,30,45 9,11,13,15,17 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31 1,6,12 0",
  );
  assert.equal(canonicalizeCron("*/59 */23 * * 7"), "0,59 0,23 * * 0");

  const monday = scheduleCalendarMinuteAt(
    Date.parse("2026-06-15T09:00:00.000Z"),
    "UTC",
  );
  const thirteenth = scheduleCalendarMinuteAt(
    Date.parse("2026-06-13T09:00:00.000Z"),
    "UTC",
  );
  const neither = scheduleCalendarMinuteAt(
    Date.parse("2026-06-16T09:00:00.000Z"),
    "UTC",
  );
  const restrictedDays = canonicalizeCron("0 9 13 * 1");
  assert.equal(cronMatchesCalendarMinute(restrictedDays, monday), true);
  assert.equal(cronMatchesCalendarMinute(restrictedDays, thirteenth), true);
  assert.equal(cronMatchesCalendarMinute(restrictedDays, neither), false);
  assert.equal(
    cronMatchesCalendarMinute(canonicalizeCron("0 9 * * 1"), thirteenth),
    false,
  );

  for (const cron of [
    "0 0 0 * * *",
    "0 0 * JAN *",
    "0 0 * * MON",
    "@daily",
    "tomorrow at noon",
    "in 5 minutes",
    "0 0 10-1 * *",
    "0 0 * * 8",
    "60 * * * *",
    "*/0 * * * *",
    "1/2 * * * *",
  ]) {
    let diagnostic: unknown;
    try {
      canonicalizeCron(cron);
      assert.fail(`${cron} unexpectedly parsed`);
    } catch (error) {
      diagnostic = error;
    }
    assert.ok(isQueueDiagnosticError(diagnostic));
    assert.equal(diagnostic.diagnostic.code, "SCHEDULE_APPLY_INVALID");
    assert.equal(typeof diagnostic.diagnostic.evidence.path, "string");
    assert.ok(diagnostic.diagnostic.nextAction.length > 0);
  }
});

test("sparse annual candidate discovery returns only matching local calendar minutes", () => {
  assert.deepEqual(
    enumerateRecurringScheduleCandidates(
      "0 0 1 1 *",
      "UTC",
      Date.parse("2026-01-02T00:00:00.000Z"),
      Date.parse("2027-01-02T00:00:00.000Z"),
    ),
    [
      {
        scheduledAt: "2027-01-01T00:00:00.000Z",
        localMinute: "2027-01-01T00:00",
      },
    ],
  );
});

test("IANA calendar resolution omits spring gaps and chooses the earlier autumn instant", () => {
  const springGap: ScheduleCalendarMinute = {
    localMinute: "2026-03-08T02:30",
    year: 2026,
    month: 3,
    dayOfMonth: 8,
    hour: 2,
    minute: 30,
    dayOfWeek: 0,
  };
  assert.equal(
    resolveScheduleCalendarMinute(springGap, "America/New_York"),
    undefined,
  );

  const firstAutumn = scheduleCalendarMinuteAt(
    Date.parse("2026-11-01T05:30:00.000Z"),
    "America/New_York",
  );
  const secondAutumn = scheduleCalendarMinuteAt(
    Date.parse("2026-11-01T06:30:00.000Z"),
    "America/New_York",
  );
  assert.equal(firstAutumn.localMinute, "2026-11-01T01:30");
  assert.deepEqual(secondAutumn, firstAutumn);
  assert.equal(
    resolveScheduleCalendarMinute(firstAutumn, "America/New_York"),
    "2026-11-01T05:30:00.000Z",
  );

  assert.equal(
    scheduleCalendarMinuteAt(
      Date.parse("2026-08-01T03:45:00.000Z"),
      "Asia/Kathmandu",
    ).localMinute,
    "2026-08-01T09:30",
  );
  assert.equal(
    scheduleCalendarMinuteAt(
      Date.parse("2026-08-01T12:30:00.000Z"),
      "America/Sao_Paulo",
    ).localMinute,
    "2026-08-01T09:30",
  );
});

test("Schedule revisions converge, validate enabled candidates, remain inert, and preserve lifecycle history", async (t) => {
  const domain = await createDomain();
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  assert.throws(
    () => domain.state.applySchedule(scheduleDocument("missing-definition")),
    assertCode("SCHEDULE_DEFINITION_NOT_FOUND"),
  );

  const definition = domain.state.applyDefinition(definitionDocument());
  const staged = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, {
      triggerInput: { count: "later" },
    }),
  );
  assert.deepEqual(staged, {
    scheduleId: staged.scheduleId,
    revision: 1,
    status: "disabled",
    changed: true,
    created: true,
  });
  assert.deepEqual(counts(domain.databasePath), {
    schedules: 1,
    revisions: 1,
    scheduleEvents: 1,
    occurrences: 0,
    jobs: 0,
    attempts: 0,
  });
  const canonicalDefaultReplay = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, {
      scheduleId: staged.scheduleId,
      baseRevision: 1,
      triggerInput: { count: "later" },
      latePolicy: "skip",
    }),
  );
  assert.equal(canonicalDefaultReplay.changed, false);
  assert.equal(canonicalDefaultReplay.revision, 1);

  assert.throws(
    () => domain.state.enableSchedule(staged.scheduleId),
    assertCode("SCHEDULE_DEFINITION_NOT_ENABLED"),
  );
  domain.state.enableDefinition(definition.definitionId);
  assert.throws(
    () => domain.state.enableSchedule(staged.scheduleId),
    assertCode("SCHEDULE_TRIGGER_INPUT_INVALID"),
  );
  assert.deepEqual(counts(domain.databasePath), {
    schedules: 1,
    revisions: 1,
    scheduleEvents: 1,
    occurrences: 0,
    jobs: 0,
    attempts: 0,
  });

  const valid = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, {
      scheduleId: staged.scheduleId,
      baseRevision: 1,
      triggerInput: { count: 1 },
      latePolicy: "skip",
    }),
  );
  assert.equal(valid.revision, 2);
  assert.equal(domain.state.enableSchedule(staged.scheduleId).changed, true);
  assert.equal(domain.state.enableSchedule(staged.scheduleId).changed, false);

  const converged = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, {
      scheduleId: staged.scheduleId,
      baseRevision: 1,
      triggerInput: { count: 1 },
    }),
  );
  assert.equal(converged.changed, false);
  assert.equal(converged.revision, 2);

  assert.throws(
    () =>
      domain.state.applySchedule(
        scheduleDocument(definition.definitionId, {
          scheduleId: staged.scheduleId,
          baseRevision: 1,
          cron: "0 * * * *",
        }),
      ),
    assertCode("SCHEDULE_UPDATE_REJECTED"),
  );
  assert.throws(
    () =>
      domain.state.applySchedule(
        scheduleDocument(definition.definitionId, {
          scheduleId: staged.scheduleId,
          baseRevision: 2,
          triggerInput: { count: "invalid" },
        }),
      ),
    assertCode("SCHEDULE_TRIGGER_INPUT_INVALID"),
  );

  const changed = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, {
      scheduleId: staged.scheduleId,
      baseRevision: 2,
      cron: "0 * * * *",
    }),
  );
  assert.equal(changed.revision, 3);
  const reverted = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, {
      scheduleId: staged.scheduleId,
      baseRevision: 3,
      triggerInput: { count: 1 },
    }),
  );
  assert.equal(reverted.revision, 4);

  assert.equal(domain.state.disableSchedule(staged.scheduleId).changed, true);
  assert.equal(domain.state.disableSchedule(staged.scheduleId).changed, false);
  assert.equal(domain.state.archiveSchedule(staged.scheduleId).changed, true);
  assert.equal(domain.state.archiveSchedule(staged.scheduleId).changed, false);
  assert.equal(domain.state.listSchedules(50).schedules.length, 0);
  assert.equal(
    domain.state.inspectSchedule(staged.scheduleId).status,
    "archived",
  );
  assert.equal(domain.state.exportSchedule(staged.scheduleId).revision, 4);
  assert.equal(
    domain.state.restoreSchedule(staged.scheduleId).status,
    "disabled",
  );
  assert.equal(domain.state.restoreSchedule(staged.scheduleId).changed, false);

  assert.deepEqual(
    domain.state
      .listScheduleRevisions(staged.scheduleId, 2)
      .revisions.map(({ revision }) => revision),
    [1, 2],
  );
  assert.deepEqual(counts(domain.databasePath), {
    schedules: 1,
    revisions: 4,
    scheduleEvents: 8,
    occurrences: 0,
    jobs: 0,
    attempts: 0,
  });

  const mutationProbe = new DatabaseSync(domain.databasePath);
  try {
    assert.throws(
      () =>
        mutationProbe
          .prepare(
            "UPDATE schedule_revisions SET cron = cron WHERE schedule_id = ? AND revision = ?",
          )
          .run(staged.scheduleId, 4),
      /Schedule revision is immutable/u,
    );
  } finally {
    mutationProbe.close();
  }
});

test("Schedule list exposes bounded current revision evidence across live keyset pages", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const labeledAt = domain.state.applySchedule({
    label: '(unnamed)\n"quoted"\u202e',
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "America/Sao_Paulo",
    at: "2026-08-01T13:00:00.000Z",
    latePolicy: "fire_once",
  });
  const recurring = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "Asia/Kathmandu",
    cron: "15 9 * * *",
    latePolicy: "skip",
  });
  domain.state.enableSchedule(recurring.scheduleId);
  const oneTime = domain.state.applySchedule({
    label: "Completing Schedule",
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    at: "2026-08-01T12:30:00.000Z",
    latePolicy: "skip",
  });
  domain.state.enableSchedule(oneTime.scheduleId);
  const archived = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "0 18 * * *",
    latePolicy: "skip",
  });
  domain.state.archiveSchedule(archived.scheduleId);

  clock.set("2026-08-01T12:30:30.000Z");
  const completionDecision = domain.state
    .accountDueSchedules()
    .find(({ occurrence }) => occurrence.scheduleId === oneTime.scheduleId);
  assert.ok(completionDecision !== undefined);

  const pageBeforeRevisionChange = domain.state.listSchedules(1);
  assert.equal(pageBeforeRevisionChange.schedules.length, 1);
  assert.equal(pageBeforeRevisionChange.hasMore, true);
  const firstId = pageBeforeRevisionChange.schedules[0]?.scheduleId;
  assert.ok(firstId !== undefined);
  const initialRows = domain.state.listSchedules(50).schedules;
  assert.equal(initialRows.length, 3);
  assert.deepEqual(
    initialRows.map(({ scheduleId }) => scheduleId),
    [...initialRows.map(({ scheduleId }) => scheduleId)].sort(),
  );
  assert.equal(
    initialRows.some(({ scheduleId }) => scheduleId === archived.scheduleId),
    false,
  );
  assert.deepEqual(
    new Set(initialRows.map(({ status }) => status)),
    new Set(["disabled", "enabled", "completed"]),
  );

  const atRow = initialRows.find(
    ({ scheduleId }) => scheduleId === labeledAt.scheduleId,
  );
  assert.deepEqual(atRow, {
    scheduleId: labeledAt.scheduleId,
    currentRevision: 1,
    status: "disabled",
    createdAt: "2026-08-01T12:29:00.000Z",
    updatedAt: "2026-08-01T12:29:00.000Z",
    completion: null,
    label: '(unnamed)\n"quoted"\u202e',
    definitionId: definition.definitionId,
    timeZone: "America/Sao_Paulo",
    latePolicy: "fire_once",
    at: "2026-08-01T13:00:00.000Z",
  });
  const cronRow = initialRows.find(
    ({ scheduleId }) => scheduleId === recurring.scheduleId,
  );
  assert.ok(cronRow !== undefined);
  assert.equal(Object.hasOwn(cronRow, "label"), false);
  assert.equal(Object.hasOwn(cronRow, "at"), false);
  assert.equal(cronRow.cron, "15 9 * * *");
  assert.equal(cronRow.definitionId, definition.definitionId);
  assert.equal(cronRow.timeZone, "Asia/Katmandu");
  assert.equal(cronRow.latePolicy, "skip");
  const completedRow = initialRows.find(
    ({ scheduleId }) => scheduleId === oneTime.scheduleId,
  );
  assert.equal(completedRow?.status, "completed");
  assert.equal(
    completedRow?.completion?.occurrence.occurrenceId,
    completionDecision.occurrence.occurrenceId,
  );
  assert.equal(
    completedRow?.completion?.occurrence.jobId,
    completionDecision.job?.jobId,
  );
  for (const row of initialRows) {
    assert.equal(Object.hasOwn(row, "triggerInput"), false);
    assert.equal(Object.hasOwn(row, "nextFire"), false);
    assert.equal(Object.hasOwn(row, "scheduleKind"), false);
    assert.notEqual(Object.hasOwn(row, "at"), Object.hasOwn(row, "cron"));
  }

  const target = initialRows.find(
    ({ scheduleId, status }) => scheduleId > firstId && status !== "completed",
  );
  assert.ok(target !== undefined);
  const revised = domain.state.applySchedule({
    scheduleId: target.scheduleId,
    baseRevision: target.currentRevision,
    label: "Changed between pages",
    definitionId: target.definitionId,
    triggerInput: { count: 1 },
    timeZone: target.timeZone,
    ...(target.at === undefined ? { cron: target.cron } : { at: target.at }),
    latePolicy: target.latePolicy,
  });
  assert.equal(revised.revision, target.currentRevision + 1);

  const traversed = [...pageBeforeRevisionChange.schedules];
  let afterScheduleId = pageBeforeRevisionChange.nextAfterScheduleId;
  while (afterScheduleId !== undefined) {
    const page = domain.state.listSchedules(1, afterScheduleId);
    traversed.push(...page.schedules);
    afterScheduleId = page.hasMore ? page.nextAfterScheduleId : undefined;
  }
  assert.equal(traversed.length, 3);
  assert.equal(new Set(traversed.map(({ scheduleId }) => scheduleId)).size, 3);
  const revisedRow = traversed.find(
    ({ scheduleId }) => scheduleId === target.scheduleId,
  );
  assert.equal(revisedRow?.currentRevision, revised.revision);
  assert.equal(revisedRow?.label, "Changed between pages");
});

test("Schedule list filters current normally discoverable statuses before keyset pagination", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const disabled = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, { cron: "0 0 1 1 *" }),
  );
  const enabled = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, { cron: "1 0 1 1 *" }),
  );
  domain.state.enableSchedule(enabled.scheduleId);
  const completed = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    at: "2026-08-01T12:30:00.000Z",
    latePolicy: "skip",
  });
  domain.state.enableSchedule(completed.scheduleId);
  const archived = domain.state.applySchedule(
    scheduleDocument(definition.definitionId, { cron: "2 0 1 1 *" }),
  );
  domain.state.archiveSchedule(archived.scheduleId);

  clock.set("2026-08-01T12:30:30.000Z");
  domain.state.accountDueSchedules();

  for (const [status, scheduleId] of [
    ["enabled", enabled.scheduleId],
    ["disabled", disabled.scheduleId],
    ["completed", completed.scheduleId],
  ] as const) {
    const page = domain.state.listSchedules(50, undefined, [status]);
    assert.deepEqual(
      page.schedules.map((schedule) => [schedule.scheduleId, schedule.status]),
      [[scheduleId, status]],
    );
    assert.equal(page.hasMore, false);
  }

  const combined = domain.state.listSchedules(50, undefined, [
    "completed",
    "enabled",
    "enabled",
  ]);
  assert.deepEqual(
    combined.schedules.map(({ scheduleId }) => scheduleId),
    [enabled.scheduleId, completed.scheduleId].sort(),
  );
  assert.equal(
    combined.schedules.some(
      ({ scheduleId }) => scheduleId === archived.scheduleId,
    ),
    false,
  );

  const firstPage = domain.state.listSchedules(1, undefined, [
    "disabled",
    "enabled",
  ]);
  assert.equal(firstPage.schedules.length, 1);
  assert.equal(firstPage.hasMore, true);
  const firstScheduleId = firstPage.schedules[0]?.scheduleId;
  assert.ok(firstScheduleId !== undefined);
  const continuation = domain.state.listSchedules(50, firstScheduleId, [
    "enabled",
    "disabled",
  ]);
  assert.deepEqual(
    [firstPage.schedules[0]!, ...continuation.schedules].map(
      ({ scheduleId }) => scheduleId,
    ),
    [disabled.scheduleId, enabled.scheduleId].sort(),
  );
});

test("Schedule list filters exact current Labels across live status keyset pages", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const schedules = Array.from({ length: 10 }, (_, index) =>
    domain.state.applySchedule(
      scheduleDocument(definition.definitionId, {
        cron: `${index} 0 1 1 *`,
      }),
    ),
  ).sort((left, right) => left.scheduleId.localeCompare(right.scheduleId));
  const [
    firstPaged,
    enteringPaged,
    leavingPaged,
    exactDisabled,
    exactEnabled,
    exactArchived,
    decomposed,
    differentCase,
    padded,
    unlabeled,
  ] = schedules;
  assert.ok(
    firstPaged !== undefined &&
      enteringPaged !== undefined &&
      leavingPaged !== undefined &&
      exactDisabled !== undefined &&
      exactEnabled !== undefined &&
      exactArchived !== undefined &&
      decomposed !== undefined &&
      differentCase !== undefined &&
      padded !== undefined &&
      unlabeled !== undefined,
  );

  const reviseLabel = (scheduleId: string, label?: string) => {
    const current = domain.state.inspectSchedule(scheduleId);
    return domain.state.applySchedule({
      scheduleId,
      baseRevision: current.currentRevision,
      ...(label === undefined ? {} : { label }),
      definitionId: current.definitionId,
      triggerInput: current.triggerInput,
      timeZone: current.timeZone,
      ...(current.at === undefined
        ? { cron: current.cron! }
        : { at: current.at }),
      latePolicy: current.latePolicy,
    });
  };

  reviseLabel(firstPaged.scheduleId, "Paged");
  reviseLabel(enteringPaged.scheduleId, "other");
  reviseLabel(leavingPaged.scheduleId, "Paged");
  reviseLabel(exactDisabled.scheduleId, "Café");
  reviseLabel(exactEnabled.scheduleId, "Café");
  reviseLabel(exactArchived.scheduleId, "Café");
  reviseLabel(decomposed.scheduleId, "Café");
  reviseLabel(differentCase.scheduleId, "café");
  reviseLabel(padded.scheduleId, "  Café  ");
  domain.state.enableSchedule(exactEnabled.scheduleId);
  domain.state.archiveSchedule(exactArchived.scheduleId);

  assert.deepEqual(
    domain.state
      .listSchedules(50, undefined, undefined, "Café")
      .schedules.map(({ scheduleId }) => scheduleId),
    [exactDisabled.scheduleId, exactEnabled.scheduleId].sort(),
  );
  assert.deepEqual(
    domain.state
      .listSchedules(50, undefined, ["disabled"], "Café")
      .schedules.map(({ scheduleId }) => scheduleId),
    [exactDisabled.scheduleId],
  );
  assert.deepEqual(
    domain.state
      .listSchedules(50, undefined, ["enabled", "disabled", "enabled"], "Café")
      .schedules.map(({ scheduleId }) => scheduleId),
    [exactDisabled.scheduleId, exactEnabled.scheduleId].sort(),
  );
  assert.deepEqual(
    domain.state
      .listSchedules(50, undefined, undefined, "Café")
      .schedules.map(({ scheduleId }) => scheduleId),
    [decomposed.scheduleId],
  );
  assert.deepEqual(
    domain.state
      .listSchedules(50, undefined, undefined, "café")
      .schedules.map(({ scheduleId }) => scheduleId),
    [differentCase.scheduleId],
  );
  assert.deepEqual(
    domain.state
      .listSchedules(50, undefined, undefined, "  Café  ")
      .schedules.map(({ scheduleId }) => scheduleId),
    [padded.scheduleId],
  );
  assert.deepEqual(
    domain.state.listSchedules(50, undefined, undefined, "unmatched"),
    { schedules: [], hasMore: false, nextAfterScheduleId: undefined },
  );
  assert.deepEqual(
    domain.state.listSchedules(50, undefined, undefined, "é".repeat(128)),
    { schedules: [], hasMore: false, nextAfterScheduleId: undefined },
  );
  assert.equal(
    domain.state
      .listSchedules(50)
      .schedules.some(({ scheduleId }) => scheduleId === unlabeled.scheduleId),
    true,
  );
  assert.equal(
    domain.state
      .listSchedules(50, undefined, undefined, "Café")
      .schedules.some(
        ({ scheduleId }) => scheduleId === exactArchived.scheduleId,
      ),
    false,
  );

  for (const invalidLabel of [
    "",
    " \u0085\uFEFF",
    "invalid\0label",
    "invalid\ud800label",
    "x".repeat(257),
    "é".repeat(129),
    null as unknown as string,
    7 as unknown as string,
  ]) {
    assert.throws(
      () => domain.state.listSchedules(50, undefined, undefined, invalidLabel),
      (error: unknown) =>
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "SCHEDULE_LIST_INVALID_FILTER" &&
        error.diagnostic.evidence.path === "/label",
    );
  }

  const firstPage = domain.state.listSchedules(
    1,
    undefined,
    ["disabled"],
    "Paged",
  );
  assert.deepEqual(
    firstPage.schedules.map(({ scheduleId }) => scheduleId),
    [firstPaged.scheduleId],
  );
  assert.equal(firstPage.hasMore, true);
  assert.equal(firstPage.nextAfterScheduleId, firstPaged.scheduleId);

  const enteredRevision = reviseLabel(enteringPaged.scheduleId, "Paged");
  const removedRevision = reviseLabel(leavingPaged.scheduleId);
  const continuation = domain.state.listSchedules(
    50,
    firstPage.nextAfterScheduleId,
    ["disabled"],
    "Paged",
  );
  assert.deepEqual(
    continuation.schedules.map(({ scheduleId, currentRevision, label }) => [
      scheduleId,
      currentRevision,
      label,
    ]),
    [[enteringPaged.scheduleId, enteredRevision.revision, "Paged"]],
  );
  assert.equal(continuation.hasMore, false);
  assert.equal(
    domain.state.inspectSchedule(leavingPaged.scheduleId).currentRevision,
    removedRevision.revision,
  );
  assert.equal(
    Object.hasOwn(
      domain.state
        .listSchedules(50)
        .schedules.find(
          ({ scheduleId }) => scheduleId === leavingPaged.scheduleId,
        ) ?? {},
      "label",
    ),
    false,
  );
});

test("Schedule Labels use immutable revision semantics without entering Queue mechanics", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const created = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "30 12 * * *",
  });
  assert.equal(
    Object.hasOwn(domain.state.inspectSchedule(created.scheduleId), "label"),
    false,
  );
  assert.equal(
    Object.hasOwn(
      domain.state.exportSchedule(created.scheduleId).schedule,
      "label",
    ),
    false,
  );
  domain.state.enableSchedule(created.scheduleId);

  const label = '  Café "daily" e\u0301  ';
  const labeled = domain.state.applySchedule({
    scheduleId: created.scheduleId,
    baseRevision: 1,
    label,
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "30 12 * * *",
  });
  assert.equal(labeled.revision, 2);
  assert.equal(domain.state.inspectSchedule(created.scheduleId).label, label);
  assert.equal(
    domain.state.exportSchedule(created.scheduleId).schedule.label,
    label,
  );

  const converged = domain.state.applySchedule({
    scheduleId: created.scheduleId,
    baseRevision: 1,
    label,
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "30 12 * * *",
  });
  assert.equal(converged.changed, false);
  assert.equal(converged.revision, 2);

  const beforeConflict = counts(domain.databasePath);
  assert.throws(
    () =>
      domain.state.applySchedule({
        scheduleId: created.scheduleId,
        baseRevision: 1,
        label: "stale label",
        definitionId: definition.definitionId,
        triggerInput: { count: 1 },
        timeZone: "UTC",
        cron: "30 12 * * *",
      }),
    assertCode("SCHEDULE_UPDATE_REJECTED"),
  );
  assert.throws(
    () =>
      domain.state.applySchedule({
        scheduleId: created.scheduleId,
        baseRevision: 2,
        label: " \t\n",
        definitionId: definition.definitionId,
        triggerInput: { count: 1 },
        timeZone: "UTC",
        cron: "30 12 * * *",
      }),
    assertCode("SCHEDULE_APPLY_INVALID"),
  );
  assert.deepEqual(counts(domain.databasePath), beforeConflict);

  clock.set("2026-08-01T12:30:30.000Z");
  const accounted = domain.state.accountDueSchedules();
  assert.equal(accounted.length, 1);
  assert.equal(accounted[0]?.occurrence.scheduleRevision, 2);
  assert.equal(
    accounted[0]?.occurrence.scheduledAt,
    "2026-08-01T12:30:00.000Z",
  );
  const scheduledJob = accounted[0]?.job;
  assert.ok(scheduledJob !== undefined);
  assert.equal(scheduledJob.label, label);
  assert.equal(domain.state.inspectJob(scheduledJob.jobId).job.label, label);
  assert.deepEqual(scheduledJob.origin, {
    kind: "schedule",
    scheduleId: created.scheduleId,
    scheduleRevision: 2,
    occurrenceId: accounted[0]?.occurrence.occurrenceId,
    scheduledAt: "2026-08-01T12:30:00.000Z",
    localMinute: "2026-08-01T12:30",
    timeZone: "UTC",
    latenessMs: 0,
  });

  const removed = domain.state.applySchedule({
    scheduleId: created.scheduleId,
    baseRevision: 2,
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "30 12 * * *",
  });
  assert.equal(removed.revision, 3);
  assert.equal(
    Object.hasOwn(domain.state.inspectSchedule(created.scheduleId), "label"),
    false,
  );
  assert.equal(
    domain.state.inspectSchedule(created.scheduleId, 2).label,
    label,
  );
  assert.equal(domain.state.inspectJob(scheduledJob.jobId).job.label, label);

  const cancelled = domain.state.requestCancellation(scheduledJob.jobId);
  assert.equal(cancelled.job.state, "cancelled");
  assert.equal(cancelled.job.label, label);
  clock.set("2026-08-02T12:30:30.000Z");
  const unlabeledAccounting = domain.state.accountDueSchedules();
  assert.equal(unlabeledAccounting.length, 1);
  assert.equal(unlabeledAccounting[0]?.occurrence.scheduleRevision, 3);
  const unlabeledJob = unlabeledAccounting[0]?.job;
  assert.ok(unlabeledJob !== undefined);
  assert.equal(Object.hasOwn(unlabeledJob, "label"), false);
  assert.equal(
    Object.hasOwn(domain.state.inspectJob(unlabeledJob.jobId).job, "label"),
    false,
  );
  assert.equal(domain.state.inspectJob(scheduledJob.jobId).job.label, label);

  const reverted = domain.state.applySchedule({
    scheduleId: created.scheduleId,
    baseRevision: 3,
    label,
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "30 12 * * *",
  });
  assert.equal(reverted.revision, 4);
  assert.equal(domain.state.inspectSchedule(created.scheduleId).label, label);

  const events = domain.state
    .catchUpEvents(50)
    .events.filter((event) => event.scheduleId === created.scheduleId);
  assert.ok(events.length > 0);
  assert.ok(events.every((event) => !Object.hasOwn(event.details, "label")));
});

test("Schedule enable rejects Trigger input above the effective byte ceiling without mutation", async (t) => {
  const domain = await createDomain();
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const created = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1, padding: "x".repeat(256) },
    timeZone: "UTC",
    cron: "0 * * * *",
  });
  assert.throws(
    () => domain.state.enableSchedule(created.scheduleId),
    assertCode("SCHEDULE_TRIGGER_INPUT_TOO_LARGE"),
  );
  assert.equal(
    domain.state.inspectSchedule(created.scheduleId).status,
    "disabled",
  );
  assert.deepEqual(counts(domain.databasePath), {
    schedules: 1,
    revisions: 1,
    scheduleEvents: 1,
    occurrences: 0,
    jobs: 0,
    attempts: 0,
  });
});

test("Definition edits protect every enabled Schedule reference atomically and preserve precedence", async (t) => {
  const domain = await createDomain();
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const created = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(created.definitionId);
  const first = domain.state.applySchedule(
    scheduleDocument(created.definitionId, {
      triggerInput: { count: 1 },
      cron: "0 * * * *",
    }),
  );
  const second = domain.state.applySchedule(
    scheduleDocument(created.definitionId, {
      triggerInput: { count: 2 },
      cron: "15 * * * *",
    }),
  );
  const disabled = domain.state.applySchedule(
    scheduleDocument(created.definitionId, {
      triggerInput: { count: "staged" },
      cron: "30 * * * *",
    }),
  );
  const archived = domain.state.applySchedule(
    scheduleDocument(created.definitionId, {
      triggerInput: { count: "history" },
      cron: "45 * * * *",
    }),
  );
  domain.state.enableSchedule(first.scheduleId);
  domain.state.enableSchedule(second.scheduleId);
  domain.state.archiveSchedule(archived.scheduleId);

  const before = counts(domain.databasePath);
  let archiveError: unknown;
  try {
    domain.state.archiveDefinition(created.definitionId);
    assert.fail("archive unexpectedly succeeded");
  } catch (error) {
    archiveError = error;
  }
  assert.ok(
    archiveError instanceof DefinitionProtectionError &&
      archiveError.diagnostic.code === "DEFINITION_IN_USE",
  );
  assert.equal(archiveError.evaluation.findings.length, 2);
  assert.deepEqual(counts(domain.databasePath), before);
  assert.equal(
    domain.state.inspectDefinition(created.definitionId).status,
    "enabled",
  );

  const incompatible = parseDefinitionApplyPayload({
    ...definitionDocument(),
    definitionId: created.definitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      properties: {
        requiredText: { type: "string" },
      },
      required: ["requiredText"],
      additionalProperties: false,
    },
    resourceLimits: {
      ...definitionDocument().resourceLimits,
      triggerInputBytes: 8,
    },
  });
  let applyError: unknown;
  try {
    domain.state.applyDefinition(incompatible);
    assert.fail("incompatible Definition apply unexpectedly succeeded");
  } catch (error) {
    applyError = error;
  }
  assert.ok(
    applyError instanceof DefinitionProtectionError &&
      applyError.diagnostic.code === "SCHEDULE_INPUT_INCOMPATIBLE",
  );
  const findings = applyError.evaluation.findings;
  assert.deepEqual(
    new Set(findings.map(({ evidence }) => evidence.scheduleId)),
    new Set([first.scheduleId, second.scheduleId]),
  );
  assert.ok(
    findings.some(({ code }) => code === "SCHEDULE_TRIGGER_INPUT_TOO_LARGE"),
  );
  assert.ok(
    findings.filter(
      ({ code }) => code === "SCHEDULE_TRIGGER_INPUT_SCHEMA_VIOLATION",
    ).length >= 4,
  );
  assert.deepEqual(counts(domain.databasePath), before);
  assert.equal(
    domain.state.inspectDefinition(created.definitionId).currentRevision,
    1,
  );

  assert.throws(
    () =>
      domain.state.applyDefinition(
        parseDefinitionApplyPayload({
          ...incompatible,
          command: {
            ...incompatible.command,
            executable: join(domain.root, "missing-executable"),
          },
        }),
      ),
    assertCode("DEFINITION_NOT_READY"),
  );
  assert.equal(
    domain.state.applyDefinition({
      ...definitionDocument(),
      definitionId: created.definitionId,
      baseRevision: 0,
    }).changed,
    false,
  );
  assert.throws(
    () =>
      domain.state.applyDefinition({
        ...definitionDocument(),
        definitionId: created.definitionId,
        baseRevision: 0,
        concurrencyKey: "different",
      }),
    assertCode("DEFINITION_UPDATE_REJECTED"),
  );

  const acceptedJob = domain.state.triggerJob(
    created.definitionId,
    "definition-disable-does-not-cascade",
    { count: 1 },
  );
  assert.equal(acceptedJob.kind, "accepted");
  assert.equal(
    domain.state.disableDefinition(created.definitionId).changed,
    true,
  );
  assert.equal(
    domain.state.inspectSchedule(first.scheduleId).status,
    "enabled",
  );
  assert.equal(
    domain.state.inspectSchedule(second.scheduleId).status,
    "enabled",
  );
  if (acceptedJob.kind === "accepted") {
    assert.equal(
      domain.state.inspectJob(acceptedJob.job.jobId).job.state,
      "queued",
    );
  }

  assert.throws(
    () => domain.state.archiveDefinition(created.definitionId),
    assertCode("DEFINITION_IN_USE"),
  );
  domain.state.disableSchedule(first.scheduleId);
  domain.state.archiveSchedule(second.scheduleId);
  assert.equal(
    domain.state.inspectSchedule(disabled.scheduleId).status,
    "disabled",
  );
  assert.equal(
    domain.state.archiveDefinition(created.definitionId).changed,
    true,
  );
});

test("one-time Scheduler fires once in the due minute, snapshots the current Definition revision, and survives restart", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:29:59.999Z"));
  const domain = await createDomain(clock);
  let state = domain.state;
  t.after(async () => {
    state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = state.applyDefinition(definitionDocument());
  state.enableDefinition(definition.definitionId);
  const label = "Restart-safe Schedule Job";
  const schedule = state.applySchedule({
    label,
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "America/Sao_Paulo",
    at: "2026-08-01T12:30:00.000Z",
    latePolicy: "skip",
  });
  state.enableSchedule(schedule.scheduleId);
  assert.deepEqual(state.accountDueSchedules(), []);

  const revised = state.applyDefinition({
    ...definitionDocument(),
    definitionId: definition.definitionId,
    baseRevision: 1,
    command: {
      ...definitionDocument().command,
      arguments: ["--help"],
    },
  });
  assert.equal(revised.revision, 2);

  clock.set("2026-08-01T12:30:59.999Z");
  state.close();
  const competingCounts = await accountWithConcurrentWorkers(
    domain.databasePath,
    join(domain.root, "config.json"),
    "2026-08-01T12:30:59.999Z",
  );
  assert.equal(
    competingCounts.reduce((total, count) => total + count, 0),
    1,
  );
  state = openQueueState(
    domain.databasePath,
    {
      hostConfiguration: JSON.parse(
        JSON.stringify(DEFAULT_HOST_CONFIGURATION),
      ) as typeof DEFAULT_HOST_CONFIGURATION,
      hostConfigurationFile: join(domain.root, "config.json"),
    },
    { clock },
  );
  const completed = state.inspectSchedule(schedule.scheduleId);
  const occurrence = completed.completion?.occurrence;
  assert.ok(occurrence !== undefined);
  const jobId = occurrence.jobId;
  assert.ok(jobId !== null);
  const accounted = {
    occurrence,
    job: state.inspectJob(jobId).job,
  };
  assert.ok(accounted.job !== undefined);
  assert.equal(accounted.occurrence.status, "fired");
  assert.equal(accounted.occurrence.scheduledAt, "2026-08-01T12:30:00.000Z");
  assert.equal(accounted.occurrence.latenessMs, 0);
  assert.equal(accounted.job.definitionRevision, 2);
  assert.equal(accounted.job.label, label);
  assert.deepEqual(accounted.job.origin, {
    kind: "schedule",
    scheduleId: schedule.scheduleId,
    scheduleRevision: 1,
    occurrenceId: accounted.occurrence.occurrenceId,
    scheduledAt: "2026-08-01T12:30:00.000Z",
    localMinute: "2026-08-01T09:30",
    timeZone: "America/Sao_Paulo",
    latenessMs: 0,
  });
  assert.equal(completed.status, "completed");
  assert.equal(
    completed.completion?.occurrence.occurrenceId,
    accounted.occurrence.occurrenceId,
  );
  assert.equal(completed.completion?.occurrence.jobId, accounted.job.jobId);
  assert.deepEqual(state.accountDueSchedules(), []);
  assert.throws(
    () => state.archiveSchedule(schedule.scheduleId),
    assertCode("SCHEDULE_COMPLETED"),
  );
  assert.equal(state.inspectSchedule(schedule.scheduleId).status, "completed");

  const beforeRestart = counts(domain.databasePath);
  assert.deepEqual(beforeRestart, {
    schedules: 1,
    revisions: 1,
    scheduleEvents: 4,
    occurrences: 1,
    jobs: 1,
    attempts: 0,
  });
  state.close();
  state = openQueueState(
    domain.databasePath,
    {
      hostConfiguration: JSON.parse(
        JSON.stringify(DEFAULT_HOST_CONFIGURATION),
      ) as typeof DEFAULT_HOST_CONFIGURATION,
      hostConfigurationFile: join(domain.root, "config.json"),
    },
    { clock },
  );
  assert.deepEqual(state.accountDueSchedules(), []);
  assert.deepEqual(counts(domain.databasePath), beforeRestart);
  assert.equal(state.inspectJob(accounted.job.jobId).job.label, label);

  const mutationProbe = new DatabaseSync(domain.databasePath);
  try {
    assert.throws(
      () =>
        mutationProbe
          .prepare(
            "UPDATE schedule_occurrences SET accounted_at = accounted_at WHERE occurrence_id = ?",
          )
          .run(accounted.occurrence.occurrenceId),
      /Schedule Occurrence is immutable/u,
    );
  } finally {
    mutationProbe.close();
  }
});

test("one-time Scheduler applies disabled precedence and the exact next-minute Late boundary", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:30:59.999Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const createEnabledDefinition = (): string => {
    const definition = domain.state.applyDefinition(definitionDocument());
    domain.state.enableDefinition(definition.definitionId);
    return definition.definitionId;
  };
  const skippedDefinitionId = createEnabledDefinition();
  const firedDefinitionId = createEnabledDefinition();
  const disabledDefinitionId = createEnabledDefinition();
  const create = (definitionId: string, latePolicy: "skip" | "fire_once") => {
    const schedule = domain.state.applySchedule({
      definitionId,
      triggerInput: { count: 1 },
      timeZone: "UTC",
      at: "2026-08-01T12:30:00.000Z",
      latePolicy,
    });
    domain.state.enableSchedule(schedule.scheduleId);
    return schedule;
  };
  const skipped = create(skippedDefinitionId, "skip");
  const fired = create(firedDefinitionId, "fire_once");
  const disabled = create(disabledDefinitionId, "skip");
  domain.state.disableDefinition(disabledDefinitionId);
  domain.state.applyDefinition({
    ...definitionDocument(),
    definitionId: disabledDefinitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      required: ["name"],
      properties: { name: { type: "string" } },
      additionalProperties: false,
    },
    resourceLimits: {
      ...definitionDocument().resourceLimits,
      triggerInputBytes: 8,
    },
  });

  clock.set("2026-08-01T12:31:00.000Z");
  const decisions = domain.state.accountDueSchedules();
  const bySchedule = new Map(
    decisions.map((decision) => [decision.occurrence.scheduleId, decision]),
  );
  assert.equal(
    bySchedule.get(skipped.scheduleId)?.occurrence.missReason,
    "late_policy_skip",
  );
  assert.equal(bySchedule.get(skipped.scheduleId)?.job, undefined);
  assert.equal(bySchedule.get(fired.scheduleId)?.occurrence.status, "fired");
  assert.equal(bySchedule.get(fired.scheduleId)?.occurrence.latenessMs, 60_000);
  assert.equal(bySchedule.get(fired.scheduleId)?.job?.origin.kind, "schedule");
  assert.equal(
    bySchedule.get(disabled.scheduleId)?.occurrence.missReason,
    "definition_disabled",
  );
  assert.equal(bySchedule.get(disabled.scheduleId)?.job, undefined);
  assert.ok(
    decisions.every(
      ({ occurrence }) =>
        domain.state.inspectSchedule(occurrence.scheduleId).status ===
        "completed",
    ),
  );
});

test("recurring Scheduler uses current Schedule and Definition revisions while preserving calendar cadence", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T03:44:00.000Z"));
  const domain = await createDomain(clock);
  let state = domain.state;
  t.after(async () => {
    state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const definition = state.applyDefinition(definitionDocument());
  state.enableDefinition(definition.definitionId);
  const schedule = state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "Asia/Kathmandu",
    cron: "31 9 * * *",
    latePolicy: "fire_once",
  });
  state.enableSchedule(schedule.scheduleId);
  assert.deepEqual(state.accountDueSchedules(), []);

  const edited = state.applySchedule({
    scheduleId: schedule.scheduleId,
    baseRevision: 1,
    definitionId: definition.definitionId,
    triggerInput: { count: 2 },
    timeZone: "Asia/Kathmandu",
    cron: "30 9 * * *",
    latePolicy: "fire_once",
  });
  assert.equal(edited.revision, 2);
  const revisedDefinition = state.applyDefinition({
    ...definitionDocument(),
    definitionId: definition.definitionId,
    baseRevision: 1,
    command: {
      ...definitionDocument().command,
      arguments: ["--help"],
    },
  });
  assert.equal(revisedDefinition.revision, 2);

  clock.set("2026-08-01T03:45:59.999Z");
  const first = state.accountDueSchedules();
  assert.equal(first.length, 1);
  assert.equal(first[0]?.occurrence.scheduleRevision, 2);
  assert.equal(first[0]?.occurrence.localMinute, "2026-08-01T09:30");
  assert.equal(
    first[0]?.occurrence.timeZone,
    state.inspectSchedule(schedule.scheduleId).timeZone,
  );
  assert.equal(first[0]?.occurrence.scheduledAt, "2026-08-01T03:45:00.000Z");
  assert.equal(first[0]?.job?.definitionRevision, 2);
  assert.equal(first[0]?.job?.origin.kind, "schedule");
  assert.ok(first[0]?.job !== undefined);
  state.requestCancellation(first[0].job.jobId);
  assert.deepEqual(state.accountDueSchedules(), []);
  const afterAccountingEdit = state.applySchedule({
    scheduleId: schedule.scheduleId,
    baseRevision: 2,
    definitionId: definition.definitionId,
    triggerInput: { count: 3 },
    timeZone: "Asia/Kathmandu",
    cron: "30 9 * * *",
    latePolicy: "fire_once",
  });
  assert.equal(afterAccountingEdit.revision, 3);
  assert.deepEqual(state.accountDueSchedules(), []);
  assert.equal(state.inspectSchedule(schedule.scheduleId).status, "enabled");
  assert.equal(state.inspectSchedule(schedule.scheduleId).completion, null);

  clock.set("2026-08-02T03:45:15.000Z");
  const second = state.accountDueSchedules();
  assert.equal(second.length, 1);
  assert.equal(second[0]?.occurrence.scheduleRevision, 3);
  assert.notEqual(
    second[0]?.occurrence.occurrenceId,
    first[0]?.occurrence.occurrenceId,
  );
  assert.equal(counts(domain.databasePath).jobs, 2);
  assert.equal(counts(domain.databasePath).occurrences, 2);

  state.close();
  state = openQueueState(
    domain.databasePath,
    {
      hostConfiguration: JSON.parse(
        JSON.stringify(DEFAULT_HOST_CONFIGURATION),
      ) as typeof DEFAULT_HOST_CONFIGURATION,
      hostConfigurationFile: join(domain.root, "config.json"),
    },
    { clock },
  );
  assert.deepEqual(state.accountDueSchedules(), []);
  assert.equal(state.inspectSchedule(schedule.scheduleId).status, "enabled");
});

test("recurring day-field OR matches both calendar lanes against durable state", async (t) => {
  const clock = new ControlledClock(new Date("2026-06-15T09:00:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const schedule = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "0 9 13 * 1",
  });
  domain.state.enableSchedule(schedule.scheduleId);

  assert.equal(domain.state.accountDueSchedules().length, 1);
  clock.set("2026-07-13T09:00:00.000Z");
  assert.equal(domain.state.accountDueSchedules().length, 4);
  clock.set("2026-08-13T09:00:00.000Z");
  assert.equal(domain.state.accountDueSchedules().length, 5);
  clock.set("2026-08-14T09:00:00.000Z");
  assert.deepEqual(domain.state.accountDueSchedules(), []);
  assert.equal(counts(domain.databasePath).occurrences, 10);
});

test("recurring DST accounting skips spring gaps and deduplicates the autumn minute across competing ticks and restart", async (t) => {
  const clock = new ControlledClock(new Date("2026-03-08T06:59:00.000Z"));
  const domain = await createDomain(clock);
  let state = domain.state;
  t.after(async () => {
    state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const definition = state.applyDefinition(definitionDocument());
  state.enableDefinition(definition.definitionId);
  const spring = state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "America/New_York",
    cron: "30 2 8 3 *",
  });
  const autumn = state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 2 },
    timeZone: "America/New_York",
    cron: "30 1 1 11 *",
  });
  state.enableSchedule(spring.scheduleId);
  state.enableSchedule(autumn.scheduleId);
  assert.deepEqual(state.accountDueSchedules(), []);
  clock.set("2026-03-08T07:30:00.000Z");
  assert.deepEqual(state.accountDueSchedules(), []);
  assert.equal(counts(domain.databasePath).occurrences, 0);

  state.close();
  const competingCounts = await accountWithConcurrentWorkers(
    domain.databasePath,
    join(domain.root, "config.json"),
    "2026-11-01T05:30:45.000Z",
  );
  assert.equal(
    competingCounts.reduce((total, count) => total + count, 0),
    1,
  );
  clock.set("2026-11-01T06:30:30.000Z");
  state = openQueueState(
    domain.databasePath,
    {
      hostConfiguration: JSON.parse(
        JSON.stringify(DEFAULT_HOST_CONFIGURATION),
      ) as typeof DEFAULT_HOST_CONFIGURATION,
      hostConfigurationFile: join(domain.root, "config.json"),
    },
    { clock },
  );
  assert.deepEqual(state.accountDueSchedules(), []);
  assert.equal(counts(domain.databasePath).occurrences, 1);
  assert.equal(counts(domain.databasePath).jobs, 1);

  const database = new DatabaseSync(domain.databasePath, { readOnly: true });
  try {
    const occurrence = database
      .prepare(
        `SELECT schedule_revision, scheduled_at, local_minute, time_zone, status
           FROM schedule_occurrences
          WHERE schedule_id = ?`,
      )
      .get(autumn.scheduleId);
    assert.deepEqual(
      { ...occurrence },
      {
        schedule_revision: 1,
        scheduled_at: "2026-11-01T05:30:00.000Z",
        local_minute: "2026-11-01T01:30",
        time_zone: "America/New_York",
        status: "fired",
      },
    );
  } finally {
    database.close();
  }
});

test("recurring Scheduler revalidates disabled, schema-invalid, and oversized Definition state without shifting cadence", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const prepare = () => {
    const definition = domain.state.applyDefinition(definitionDocument());
    domain.state.enableDefinition(definition.definitionId);
    const schedule = domain.state.applySchedule({
      definitionId: definition.definitionId,
      triggerInput: { count: 1 },
      timeZone: "UTC",
      cron: "30 12 * * *",
    });
    domain.state.enableSchedule(schedule.scheduleId);
    domain.state.disableDefinition(definition.definitionId);
    return { definition, schedule };
  };
  const disabled = prepare();
  const invalid = prepare();
  const oversized = prepare();
  domain.state.applyDefinition({
    ...definitionDocument(),
    definitionId: invalid.definition.definitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      required: ["name"],
      properties: { name: { type: "string" } },
      additionalProperties: false,
    },
  });
  domain.state.enableDefinition(invalid.definition.definitionId);
  domain.state.applyDefinition({
    ...definitionDocument(),
    definitionId: oversized.definition.definitionId,
    baseRevision: 1,
    resourceLimits: {
      ...definitionDocument().resourceLimits,
      triggerInputBytes: 8,
    },
  });
  domain.state.enableDefinition(oversized.definition.definitionId);

  clock.set("2026-08-01T12:30:30.000Z");
  const decisions = domain.state.accountDueSchedules();
  const bySchedule = new Map(
    decisions.map(({ occurrence }) => [occurrence.scheduleId, occurrence]),
  );
  assert.equal(
    bySchedule.get(disabled.schedule.scheduleId)?.missReason,
    "definition_disabled",
  );
  assert.equal(
    bySchedule.get(invalid.schedule.scheduleId)?.missReason,
    "trigger_input_invalid",
  );
  assert.equal(
    bySchedule.get(oversized.schedule.scheduleId)?.missReason,
    "trigger_input_too_large",
  );
  assert.equal(counts(domain.databasePath).jobs, 0);
  assert.equal(counts(domain.databasePath).occurrences, 3);
  assert.ok(
    [disabled, invalid, oversized].every(
      ({ schedule }) =>
        domain.state.inspectSchedule(schedule.scheduleId).status === "enabled",
    ),
  );

  clock.set("2026-08-02T12:30:00.000Z");
  assert.equal(domain.state.accountDueSchedules().length, 3);
  assert.equal(counts(domain.databasePath).occurrences, 6);
});

test("one-time Scheduler durably misses schema-invalid and oversized stored input revalidation", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const prepare = () => {
    const definition = domain.state.applyDefinition(definitionDocument());
    domain.state.enableDefinition(definition.definitionId);
    const schedule = domain.state.applySchedule({
      definitionId: definition.definitionId,
      triggerInput: { count: 1 },
      timeZone: "UTC",
      at: "2026-08-01T12:30:00.000Z",
    });
    domain.state.enableSchedule(schedule.scheduleId);
    domain.state.disableDefinition(definition.definitionId);
    return { definition, schedule };
  };
  const invalid = prepare();
  const oversized = prepare();

  domain.state.applyDefinition({
    ...definitionDocument(),
    definitionId: invalid.definition.definitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      required: ["name"],
      properties: { name: { type: "string" } },
      additionalProperties: false,
    },
  });
  domain.state.enableDefinition(invalid.definition.definitionId);
  domain.state.applyDefinition({
    ...definitionDocument(),
    definitionId: oversized.definition.definitionId,
    baseRevision: 1,
    resourceLimits: {
      ...definitionDocument().resourceLimits,
      triggerInputBytes: 8,
    },
  });
  domain.state.enableDefinition(oversized.definition.definitionId);

  clock.set("2026-08-01T12:30:00.000Z");
  const decisions = domain.state.accountDueSchedules();
  const bySchedule = new Map(
    decisions.map(({ occurrence }) => [occurrence.scheduleId, occurrence]),
  );
  assert.equal(
    bySchedule.get(invalid.schedule.scheduleId)?.missReason,
    "trigger_input_invalid",
  );
  assert.equal(
    bySchedule.get(oversized.schedule.scheduleId)?.missReason,
    "trigger_input_too_large",
  );
  assert.equal(counts(domain.databasePath).jobs, 0);
  assert.equal(counts(domain.databasePath).occurrences, 2);
});

test("Schedule catch-up accounts every due instant and fire_once creates only the newest late Job", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:00:30.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const create = (latePolicy: "skip" | "fire_once") => {
    const schedule = domain.state.applySchedule({
      label: `Late ${latePolicy}`,
      definitionId: definition.definitionId,
      triggerInput: { count: 1 },
      timeZone: "UTC",
      cron: "1-3 12 * * *",
      latePolicy,
    });
    domain.state.enableSchedule(schedule.scheduleId);
    return schedule;
  };
  const skipped = create("skip");
  const firedOnce = create("fire_once");
  assert.deepEqual(domain.state.accountDueSchedules(), []);

  clock.set("2026-08-01T12:04:30.000Z");
  const decisions = domain.state.accountDueSchedules();
  const forSchedule = (scheduleId: string) =>
    decisions.filter(({ occurrence }) => occurrence.scheduleId === scheduleId);
  const skippedDecisions = forSchedule(skipped.scheduleId);
  assert.deepEqual(
    skippedDecisions.map(({ occurrence }) => [
      occurrence.localMinute,
      occurrence.status,
      occurrence.missReason,
      occurrence.latenessMs,
    ]),
    [
      ["2026-08-01T12:01", "missed", "late_policy_skip", 210_000],
      ["2026-08-01T12:02", "missed", "late_policy_skip", 150_000],
      ["2026-08-01T12:03", "missed", "late_policy_skip", 90_000],
    ],
  );
  const fireOnceDecisions = forSchedule(firedOnce.scheduleId);
  assert.deepEqual(
    fireOnceDecisions.map(({ occurrence }) => [
      occurrence.localMinute,
      occurrence.status,
      occurrence.missReason,
      occurrence.latenessMs,
    ]),
    [
      ["2026-08-01T12:01", "missed", "late_policy_coalesced", 210_000],
      ["2026-08-01T12:02", "missed", "late_policy_coalesced", 150_000],
      ["2026-08-01T12:03", "fired", null, 90_000],
    ],
  );
  assert.equal(
    fireOnceDecisions.filter(({ job }) => job !== undefined).length,
    1,
  );
  assert.equal(fireOnceDecisions[2]?.job?.label, "Late fire_once");
  assert.equal(counts(domain.databasePath).occurrences, 6);
  assert.equal(counts(domain.databasePath).jobs, 1);
  const database = new DatabaseSync(domain.databasePath, { readOnly: true });
  try {
    assert.deepEqual(
      database
        .prepare(
          `SELECT local_minute, coalesced_by_fire_once
             FROM schedule_occurrences
            WHERE schedule_id = ?
            ORDER BY scheduled_at`,
        )
        .all(firedOnce.scheduleId)
        .map((row) => ({ ...row })),
      [
        { local_minute: "2026-08-01T12:01", coalesced_by_fire_once: 1 },
        { local_minute: "2026-08-01T12:02", coalesced_by_fire_once: 1 },
        { local_minute: "2026-08-01T12:03", coalesced_by_fire_once: 0 },
      ],
    );
  } finally {
    database.close();
  }
  assert.deepEqual(domain.state.accountDueSchedules(), []);
});

test("catch-up applies Late policy before validating only the fire_once firing candidate", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:00:30.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const create = (latePolicy: "skip" | "fire_once") => {
    const schedule = domain.state.applySchedule({
      definitionId: definition.definitionId,
      triggerInput: { count: 1 },
      timeZone: "UTC",
      cron: "1-2 12 * * *",
      latePolicy,
    });
    domain.state.enableSchedule(schedule.scheduleId);
    return schedule;
  };
  const skipped = create("skip");
  const firedOnce = create("fire_once");
  assert.deepEqual(domain.state.accountDueSchedules(), []);
  domain.state.disableDefinition(definition.definitionId);
  domain.state.applyDefinition({
    ...definitionDocument(),
    definitionId: definition.definitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      required: ["name"],
      properties: { name: { type: "string" } },
      additionalProperties: false,
    },
  });
  domain.state.enableDefinition(definition.definitionId);

  clock.set("2026-08-01T12:03:30.000Z");
  const decisions = domain.state.accountDueSchedules();
  const reasons = (scheduleId: string) =>
    decisions
      .filter(({ occurrence }) => occurrence.scheduleId === scheduleId)
      .map(({ occurrence }) => occurrence.missReason);
  assert.deepEqual(reasons(skipped.scheduleId), [
    "late_policy_skip",
    "late_policy_skip",
  ]);
  assert.deepEqual(reasons(firedOnce.scheduleId), [
    "late_policy_coalesced",
    "trigger_input_invalid",
  ]);
  assert.equal(counts(domain.databasePath).jobs, 0);
});

test("Schedule enablement frontier excludes disabled minutes but admits the matching current minute", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:00:30.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const schedule = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "* * * * *",
  });
  domain.state.enableSchedule(schedule.scheduleId);
  assert.equal(
    domain.state.accountDueSchedules()[0]?.occurrence.localMinute,
    "2026-08-01T12:00",
  );
  domain.state.disableSchedule(schedule.scheduleId);

  clock.set("2026-08-01T12:03:30.000Z");
  domain.state.enableSchedule(schedule.scheduleId);
  const afterDisabledWindow = domain.state.accountDueSchedules();
  assert.deepEqual(
    afterDisabledWindow.map(({ occurrence }) => occurrence.localMinute),
    ["2026-08-01T12:03"],
  );
  assert.equal(counts(domain.databasePath).occurrences, 2);
});

test("a catch-up failure rolls back Occurrences, events, Jobs, and the accounting frontier", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:00:30.000Z"));
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const definition = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(definition.definitionId);
  const schedule = domain.state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "1-2 12 * * *",
    latePolicy: "fire_once",
  });
  domain.state.enableSchedule(schedule.scheduleId);
  assert.deepEqual(domain.state.accountDueSchedules(), []);
  const database = new DatabaseSync(domain.databasePath);
  database.exec(`
    CREATE TRIGGER reject_second_catch_up_occurrence
      BEFORE INSERT ON schedule_occurrences
      WHEN NEW.local_minute = '2026-08-01T12:02'
      BEGIN
        SELECT RAISE(ABORT, 'simulated catch-up crash');
      END;
  `);
  database.close();

  clock.set("2026-08-01T12:03:30.000Z");
  assert.throws(
    () => domain.state.accountDueSchedules(),
    assertCode("SCHEDULE_ACCOUNTING_FAILED"),
  );
  assert.equal(counts(domain.databasePath).occurrences, 0);
  assert.equal(counts(domain.databasePath).jobs, 0);
  const repair = new DatabaseSync(domain.databasePath);
  repair.exec("DROP TRIGGER reject_second_catch_up_occurrence");
  repair.close();
  assert.equal(domain.state.accountDueSchedules().length, 2);
  assert.equal(counts(domain.databasePath).occurrences, 2);
  assert.equal(counts(domain.databasePath).jobs, 1);
});

test("populated schema-v22 migration baselines recurring catch-up and preserves due one-time accounting", async (t) => {
  const clock = new ControlledClock(new Date("2026-08-01T12:00:30.000Z"));
  const domain = await createDomain(clock);
  let state = domain.state;
  t.after(async () => {
    state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const definition = state.applyDefinition(definitionDocument());
  state.enableDefinition(definition.definitionId);
  const schedule = state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "* * * * *",
    latePolicy: "fire_once",
  });
  state.enableSchedule(schedule.scheduleId);
  const oneTime = state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: { count: 2 },
    timeZone: "UTC",
    at: "2026-08-01T12:01:00.000Z",
    latePolicy: "fire_once",
  });
  state.enableSchedule(oneTime.scheduleId);
  state.close();

  const version22 = new DatabaseSync(domain.databasePath);
  version22.exec(`
    ALTER TABLE attempt_unknown_outcomes DROP COLUMN termination_evidence;
    DELETE FROM omqueue_schema_migrations WHERE version = 27;
    DROP TRIGGER jobs_label_immutable;
    ALTER TABLE jobs DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 26;
    ALTER TABLE schedule_revisions DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 25;
    DELETE FROM omqueue_schema_migrations WHERE version = 24;
    ALTER TABLE schedules DROP COLUMN accounting_frontier_at;
    DROP TRIGGER schedule_occurrences_coalescing_valid;
    ALTER TABLE schedule_occurrences DROP COLUMN coalesced_by_fire_once;
    DELETE FROM omqueue_schema_migrations WHERE version = 23;
    PRAGMA user_version = 22;
  `);
  version22.close();
  clock.set("2026-08-01T12:05:30.000Z");
  const migration = await runQueueMigrationGate(join(domain.root, "state"));
  assert.equal(migration.migratedFrom, 22);
  state = openQueueState(
    migration.databasePath,
    {
      hostConfiguration: JSON.parse(
        JSON.stringify(DEFAULT_HOST_CONFIGURATION),
      ) as typeof DEFAULT_HOST_CONFIGURATION,
      hostConfigurationFile: join(domain.root, "config.json"),
    },
    { clock },
  );
  const decisions = state.accountDueSchedules();
  assert.deepEqual(
    decisions.map(({ occurrence }) => [
      occurrence.scheduleId,
      occurrence.localMinute,
      occurrence.latenessMs,
    ]),
    [
      [oneTime.scheduleId, "2026-08-01T12:01", 270_000],
      [schedule.scheduleId, "2026-08-01T12:05", 0],
    ],
  );
  assert.equal(state.inspectSchedule(oneTime.scheduleId).status, "completed");
  assert.equal(counts(domain.databasePath).occurrences, 2);
  assert.equal(counts(domain.databasePath).jobs, 2);
});
