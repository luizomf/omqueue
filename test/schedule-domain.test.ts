import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  DefinitionProtectionError,
  openQueueState,
} from "../src/definition-store.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
import {
  parseScheduleApplyDocument,
  parseScheduleApplyPayload,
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

async function createDomain() {
  const root = await mkdtemp(join(tmpdir(), "omqueue-schedule-domain-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  await chmod(stateRoot, 0o700);
  const migration = await runQueueMigrationGate(stateRoot);
  const state = openQueueState(migration.databasePath, {
    hostConfiguration: JSON.parse(
      JSON.stringify(DEFAULT_HOST_CONFIGURATION),
    ) as typeof DEFAULT_HOST_CONFIGURATION,
    hostConfigurationFile: join(root, "config.json"),
  });
  return { root, databasePath: migration.databasePath, state };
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
