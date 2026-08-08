import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { canonicalJson } from "../src/canonical-json.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { openQueueState } from "../src/definition-store.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";
import { evaluateTriggerInput } from "../src/trigger.js";

function cloneHostConfiguration(): HostConfiguration {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as HostConfiguration;
}

function definitionDocument(
  overrides: {
    readonly definitionId?: string;
    readonly baseRevision?: number;
    readonly triggerInputSchema?: unknown;
    readonly triggerInputBytes?: number;
    readonly executable?: string;
    readonly workingDirectory?: string;
    readonly arguments?: readonly string[];
  } = {},
) {
  return parseDefinitionApplyPayload({
    command: {
      executable: overrides.executable ?? process.execPath,
      arguments: overrides.arguments ?? ["fixture"],
      workingDirectory: overrides.workingDirectory ?? tmpdir(),
    },
    triggerInputSchema:
      overrides.triggerInputSchema ??
      ({
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: {
          count: { type: "integer" },
          nested: {
            type: "object",
            properties: {
              a: { type: "integer" },
              b: { type: "integer" },
            },
            required: ["a", "b"],
            additionalProperties: false,
          },
        },
        required: ["count", "nested"],
        additionalProperties: false,
      } as const),
    resourceLimits: {
      triggerInputBytes: overrides.triggerInputBytes ?? 4096,
      attemptOutputBytes: 4096,
      resultArtifactBytes: 4096,
    },
    retryPolicy: { maxAttempts: 1 },
    ...(overrides.definitionId === undefined
      ? {}
      : { definitionId: overrides.definitionId }),
    ...(overrides.baseRevision === undefined
      ? {}
      : { baseRevision: overrides.baseRevision }),
  });
}

async function createDomain(hostConfiguration = cloneHostConfiguration()) {
  const root = await mkdtemp(join(tmpdir(), "omqueue-trigger-domain-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  await chmod(stateRoot, 0o700);
  const migration = await runQueueMigrationGate(stateRoot);
  const state = openQueueState(migration.databasePath, {
    hostConfiguration,
    hostConfigurationFile: join(root, "config.json"),
  });
  return { root, stateRoot, databasePath: migration.databasePath, state };
}

function durableCounts(databasePath: string): {
  readonly jobs: number;
  readonly bindings: number;
  readonly queuedEvents: number;
} {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const count = (sql: string): number =>
      (database.prepare(sql).get() as { readonly count: number }).count;
    return {
      jobs: count("SELECT count(*) AS count FROM jobs"),
      bindings: count(
        "SELECT count(*) AS count FROM trigger_idempotency_bindings",
      ),
      queuedEvents: count(
        "SELECT count(*) AS count FROM queue_events WHERE event_code = 'JOB_QUEUED'",
      ),
    };
  } finally {
    database.close();
  }
}

test("canonical OMQueue JSON is deterministic, non-recursive, and preserves values", () => {
  const first = {
    z: -0,
    emoji: "😀",
    a: [3, { b: 2, a: 1 }],
  };
  const second = {
    a: [3, { a: 1, b: 2 }],
    emoji: "😀",
    z: 0,
  };

  assert.equal(
    canonicalJson(first),
    '{"a":[3,{"a":1,"b":2}],"emoji":"😀","z":0}',
  );
  assert.equal(canonicalJson(first), canonicalJson(second));
  assert.equal(
    canonicalJson({ "10": "ten", "2": "two", "01": "one" }),
    '{"2":"two","10":"ten","01":"one"}',
  );
  assert.deepEqual(first.a[1], { b: 2, a: 1 });
  assert.throws(() => canonicalJson({ invalid: Number.NaN }), TypeError);

  let deeplyNested: unknown = null;
  for (let depth = 0; depth < 5_000; depth += 1) deeplyNested = [deeplyNested];
  const canonicalDeepInput = canonicalJson(deeplyNested);
  assert.equal(canonicalDeepInput.length, 10_004);
  assert.ok(canonicalDeepInput.startsWith("[[[["));
  assert.ok(canonicalDeepInput.endsWith("]]]]"));
});

test("Trigger validation rejects async schemas and orders unique long-path locators canonically", () => {
  assert.throws(
    () =>
      evaluateTriggerInput(
        "async-definition",
        1,
        {
          $schema: "https://json-schema.org/draft/2020-12/schema",
          $async: true,
          type: "string",
        },
        42,
        "42",
        1024,
      ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_TRIGGER_SCHEMA_UNSUPPORTED",
  );

  const prefix = "p".repeat(17_000);
  const firstPath = `${prefix}\ud800`;
  const secondPath = `${prefix}\ud801`;
  const schema = {
    $schema: "https://json-schema.org/draft/2020-12/schema",
    type: "object",
    additionalProperties: false,
  };
  const firstInput = { [firstPath]: 1, [secondPath]: 2 };
  const secondInput = { [secondPath]: 2, [firstPath]: 1 };
  const firstEvaluation = evaluateTriggerInput(
    "long-path-definition",
    1,
    schema,
    firstInput,
    canonicalJson(firstInput),
    100_000,
  );
  const secondEvaluation = evaluateTriggerInput(
    "long-path-definition",
    1,
    schema,
    secondInput,
    canonicalJson(secondInput),
    100_000,
  );
  assert.equal(firstEvaluation.fingerprint, secondEvaluation.fingerprint);
  assert.deepEqual(firstEvaluation.findings, secondEvaluation.findings);
  const hashes = firstEvaluation.findings.map(
    (finding) => finding.evidence.inputPathCanonicalJsonSha256,
  );
  assert.equal(hashes.length, 2);
  assert.equal(new Set(hashes).size, 2);
});

test("SQLite Trigger admission binds one immutable Job and replays it across Definition revisions", async (t) => {
  const domain = await createDomain();
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const created = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(created.definitionId);
  const firstInput = { nested: { b: 2, a: 1 }, count: 1 };
  const first = domain.state.triggerJob(
    created.definitionId,
    "manual-request-1",
    firstInput,
  );
  assert.equal(first.kind, "accepted");
  if (first.kind !== "accepted") assert.fail("expected accepted Trigger");
  assert.equal(first.job.state, "queued");
  assert.equal(first.job.definitionRevision, 1);
  assert.equal(
    first.job.triggerInputBytes,
    Buffer.byteLength('{"count":1,"nested":{"a":1,"b":2}}', "utf8"),
  );
  assert.deepEqual(firstInput, { nested: { b: 2, a: 1 }, count: 1 });
  assert.deepEqual(durableCounts(domain.databasePath), {
    jobs: 1,
    bindings: 1,
    queuedEvents: 1,
  });

  const replay = domain.state.triggerJob(
    created.definitionId,
    "manual-request-1",
    { count: 1, nested: { a: 1, b: 2 } },
  );
  assert.deepEqual(replay, first);

  const updated = domain.state.applyDefinition(
    definitionDocument({
      definitionId: created.definitionId,
      baseRevision: 1,
      arguments: ["revision-2"],
    }),
  );
  assert.equal(updated.revision, 2);
  const replayAfterEdit = domain.state.triggerJob(
    created.definitionId,
    "manual-request-1",
    { nested: { b: 2, a: 1 }, count: 1 },
  );
  assert.deepEqual(replayAfterEdit, first);

  const current = domain.state.triggerJob(
    created.definitionId,
    "manual-request-2",
    { count: 2, nested: { a: 3, b: 4 } },
  );
  assert.equal(current.kind, "accepted");
  if (current.kind !== "accepted") assert.fail("expected accepted Trigger");
  assert.equal(current.job.definitionRevision, 2);
  assert.notEqual(
    current.job.definitionSnapshotSha256,
    first.job.definitionSnapshotSha256,
  );

  assert.throws(
    () =>
      domain.state.triggerJob(created.definitionId, "manual-request-1", {
        count: 99,
        nested: { a: 1, b: 2 },
      }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "IDEMPOTENCY_CONFLICT" &&
      error.diagnostic.evidence.originalJobId === first.job.jobId,
  );

  const other = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(other.definitionId);
  assert.throws(
    () =>
      domain.state.triggerJob(other.definitionId, "manual-request-1", {
        count: 1,
        nested: { a: 1, b: 2 },
      }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "IDEMPOTENCY_CONFLICT",
  );
  assert.deepEqual(durableCounts(domain.databasePath), {
    jobs: 2,
    bindings: 2,
    queuedEvents: 2,
  });

  const database = new DatabaseSync(domain.databasePath, { readOnly: true });
  try {
    const readSnapshot = (jobId: string) =>
      database
        .prepare(
          "SELECT trigger_input_json, definition_snapshot_json FROM jobs WHERE job_id = ?",
        )
        .get(jobId) as {
        readonly trigger_input_json: string;
        readonly definition_snapshot_json: string;
      };
    const firstSnapshot = readSnapshot(first.job.jobId);
    const currentSnapshot = readSnapshot(current.job.jobId);
    assert.equal(
      firstSnapshot.trigger_input_json,
      '{"count":1,"nested":{"a":1,"b":2}}',
    );
    assert.match(firstSnapshot.definition_snapshot_json, /"fixture"/u);
    assert.match(currentSnapshot.definition_snapshot_json, /"revision-2"/u);
  } finally {
    database.close();
  }

  const mutationProbe = new DatabaseSync(domain.databasePath);
  try {
    assert.throws(
      () =>
        mutationProbe
          .prepare("UPDATE jobs SET trigger_input_json = ? WHERE job_id = ?")
          .run("null", first.job.jobId),
      /Job snapshot is immutable/u,
    );
    assert.throws(
      () =>
        mutationProbe
          .prepare(
            "UPDATE trigger_idempotency_bindings SET definition_id = definition_id WHERE job_id = ?",
          )
          .run(first.job.jobId),
      /Trigger Idempotency binding is immutable/u,
    );
  } finally {
    mutationProbe.close();
  }
});

test("manual Job Labels validate before mutation, bind exact replay, and survive every Job state and restart", async (t) => {
  const domain = await createDomain();
  let state = domain.state;
  t.after(async () => {
    state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const created = state.applyDefinition(definitionDocument());
  state.enableDefinition(created.definitionId);
  const input = { count: 1, nested: { a: 1, b: 2 } };
  for (const [index, label] of [
    null,
    "",
    " \t\n",
    "\u0085",
    "\uFEFF",
    "contains\0null",
    "\ud800",
    "é".repeat(129),
  ].entries()) {
    assert.throws(
      () =>
        state.triggerJob(
          created.definitionId,
          `invalid-label-${index}`,
          input,
          label as string,
        ),
      (error: unknown) =>
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "TRIGGER_LABEL_INVALID" &&
        error.diagnostic.evidence.path === "/label",
    );
  }
  assert.deepEqual(durableCounts(domain.databasePath), {
    jobs: 0,
    bindings: 0,
    queuedEvents: 0,
  });

  const label = '  Café "manual" e\u0301\n  ';
  const accepted = state.triggerJob(
    created.definitionId,
    "labeled-request",
    input,
    label,
  );
  assert.equal(accepted.kind, "accepted");
  if (accepted.kind !== "accepted") assert.fail("expected accepted Trigger");
  assert.equal(accepted.job.label, label);
  assert.equal(state.inspectJob(accepted.job.jobId).job.label, label);

  assert.deepEqual(
    state.triggerJob(
      created.definitionId,
      "labeled-request",
      { nested: { b: 2, a: 1 }, count: 1 },
      label,
    ),
    accepted,
  );
  for (const changedLabel of [undefined, `${label}!`]) {
    assert.throws(
      () =>
        state.triggerJob(
          created.definitionId,
          "labeled-request",
          input,
          changedLabel,
        ),
      (error: unknown) =>
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "IDEMPOTENCY_CONFLICT" &&
        error.diagnostic.evidence.originalJobId === accepted.job.jobId,
    );
  }

  const duplicate = state.triggerJob(
    created.definitionId,
    "duplicate-label-request",
    { count: 2, nested: { a: 2, b: 2 } },
    label,
  );
  assert.equal(duplicate.kind, "accepted");
  if (duplicate.kind !== "accepted") assert.fail("expected accepted Trigger");
  assert.notEqual(duplicate.job.jobId, accepted.job.jobId);
  assert.equal(duplicate.job.label, label);

  const unlabeled = state.triggerJob(
    created.definitionId,
    "unlabeled-request",
    { count: 3, nested: { a: 3, b: 3 } },
  );
  assert.equal(unlabeled.kind, "accepted");
  if (unlabeled.kind !== "accepted") assert.fail("expected accepted Trigger");
  assert.equal(Object.hasOwn(unlabeled.job, "label"), false);

  const boundaryLabel = "é".repeat(128);
  const states = [
    "queued",
    "running",
    "retry_wait",
    "succeeded",
    "failed",
    "cancel_requested",
    "cancelled",
    "unknown",
  ] as const;
  const stateJobs = states.map((jobState, index) => {
    const admission = state.triggerJob(
      created.definitionId,
      `lifecycle-label-${jobState}`,
      { count: index + 10, nested: { a: index, b: index } },
      boundaryLabel,
    );
    assert.equal(admission.kind, "accepted");
    if (admission.kind !== "accepted") assert.fail("expected accepted Trigger");
    return { jobId: admission.job.jobId, jobState };
  });
  const fixture = new DatabaseSync(domain.databasePath);
  try {
    for (const { jobId, jobState } of stateJobs) {
      fixture
        .prepare("UPDATE jobs SET state = ? WHERE job_id = ?")
        .run(jobState, jobId);
    }
    assert.throws(
      () =>
        fixture
          .prepare("UPDATE jobs SET label = 'renamed' WHERE job_id = ?")
          .run(accepted.job.jobId),
      /Job Label is immutable/u,
    );
    const eventDetails = fixture
      .prepare(
        "SELECT details_json FROM queue_events WHERE event_code = 'JOB_QUEUED'",
      )
      .all() as unknown as readonly { readonly details_json: string }[];
    assert.ok(
      eventDetails.every(
        ({ details_json }) =>
          !Object.hasOwn(JSON.parse(details_json) as object, "label"),
      ),
    );
  } finally {
    fixture.close();
  }
  for (const { jobId, jobState } of stateJobs) {
    const inspected = state.inspectJob(jobId).job;
    assert.equal(inspected.state, jobState);
    assert.equal(inspected.label, boundaryLabel);
  }

  state.applyDefinition(
    definitionDocument({
      definitionId: created.definitionId,
      baseRevision: 1,
      arguments: ["revision-2"],
    }),
  );
  assert.deepEqual(
    state.triggerJob(created.definitionId, "labeled-request", input, label),
    accepted,
  );

  state.close();
  state = openQueueState(domain.databasePath, {
    hostConfiguration: cloneHostConfiguration(),
    hostConfigurationFile: join(domain.root, "config.json"),
  });
  assert.equal(state.inspectJob(accepted.job.jobId).job.label, label);
  assert.equal(
    Object.hasOwn(state.inspectJob(unlabeled.job.jobId).job, "label"),
    false,
  );
});

test("disabling a Definition preserves accepted Jobs and appends one convergent lifecycle event", async (t) => {
  const domain = await createDomain();
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const created = domain.state.applyDefinition(definitionDocument());
  domain.state.enableDefinition(created.definitionId);
  const queued = domain.state.triggerJob(
    created.definitionId,
    "queued-before-disable",
    { count: 1, nested: { a: 1, b: 1 } },
  );
  const running = domain.state.triggerJob(
    created.definitionId,
    "running-before-disable",
    { count: 2, nested: { a: 2, b: 2 } },
  );
  const retryWait = domain.state.triggerJob(
    created.definitionId,
    "retry-before-disable",
    { count: 3, nested: { a: 3, b: 3 } },
  );
  assert.equal(queued.kind, "accepted");
  assert.equal(running.kind, "accepted");
  assert.equal(retryWait.kind, "accepted");
  if (
    queued.kind !== "accepted" ||
    running.kind !== "accepted" ||
    retryWait.kind !== "accepted"
  ) {
    assert.fail("expected accepted Jobs");
  }

  const fixture = new DatabaseSync(domain.databasePath);
  try {
    fixture
      .prepare("UPDATE jobs SET state = 'running' WHERE job_id = ?")
      .run(running.job.jobId);
    fixture
      .prepare("UPDATE jobs SET state = 'retry_wait' WHERE job_id = ?")
      .run(retryWait.job.jobId);
  } finally {
    fixture.close();
  }

  const disabled = domain.state.disableDefinition(created.definitionId);
  assert.deepEqual(disabled, {
    definitionId: created.definitionId,
    revision: 1,
    status: "disabled",
    changed: true,
  });
  assert.deepEqual(domain.state.disableDefinition(created.definitionId), {
    ...disabled,
    changed: false,
  });
  assert.throws(
    () =>
      domain.state.triggerJob(created.definitionId, "after-disable", {
        count: 4,
        nested: { a: 4, b: 4 },
      }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_DISABLED",
  );

  const database = new DatabaseSync(domain.databasePath, { readOnly: true });
  try {
    const states = database
      .prepare("SELECT state FROM jobs ORDER BY created_at, job_id")
      .all() as unknown as ReadonlyArray<{ readonly state: string }>;
    assert.deepEqual(states.map((row) => row.state).sort(), [
      "queued",
      "retry_wait",
      "running",
    ]);
    const events = database
      .prepare(
        "SELECT event_code FROM queue_events WHERE definition_id = ? ORDER BY event_id",
      )
      .all(created.definitionId) as unknown as ReadonlyArray<{
      readonly event_code: string;
    }>;
    assert.deepEqual(
      events.map((row) => row.event_code),
      [
        "DEFINITION_APPLIED",
        "DEFINITION_ENABLED",
        "JOB_QUEUED",
        "JOB_QUEUED",
        "JOB_QUEUED",
        "DEFINITION_DISABLED",
      ],
    );
  } finally {
    database.close();
  }
});

test("archive removes normal discovery and restore requires a separate ready enable", async (t) => {
  const domain = await createDomain();
  const executable = join(domain.root, "fixture-tool");
  await writeFile(executable, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
  await chmod(executable, 0o755);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const created = domain.state.applyDefinition(
    definitionDocument({ executable, workingDirectory: domain.root }),
  );
  domain.state.enableDefinition(created.definitionId);
  const accepted = domain.state.triggerJob(
    created.definitionId,
    "accepted-before-archive",
    { count: 1, nested: { a: 1, b: 1 } },
  );
  assert.equal(accepted.kind, "accepted");

  const archived = domain.state.archiveDefinition(created.definitionId);
  assert.deepEqual(archived, {
    definitionId: created.definitionId,
    revision: 1,
    status: "archived",
    changed: true,
  });
  assert.deepEqual(domain.state.archiveDefinition(created.definitionId), {
    ...archived,
    changed: false,
  });
  assert.deepEqual(domain.state.listDefinitions(50).definitions, []);
  assert.equal(
    domain.state.inspectDefinition(created.definitionId).status,
    "archived",
  );
  assert.deepEqual(
    domain.state
      .listDefinitionRevisions(created.definitionId, 50)
      .revisions.map((revision) => revision.revision),
    [1],
  );
  assert.deepEqual(
    domain.state.triggerJob(created.definitionId, "accepted-before-archive", {
      nested: { b: 1, a: 1 },
      count: 1,
    }),
    accepted,
  );
  assert.throws(
    () => domain.state.enableDefinition(created.definitionId),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_ARCHIVED",
  );
  assert.throws(
    () =>
      domain.state.triggerJob(created.definitionId, "while-archived", {
        count: 2,
        nested: { a: 2, b: 2 },
      }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_ARCHIVED",
  );

  await rm(executable);
  const restored = domain.state.restoreDefinition(created.definitionId);
  assert.deepEqual(restored, {
    definitionId: created.definitionId,
    revision: 1,
    status: "disabled",
    changed: true,
  });
  assert.deepEqual(domain.state.restoreDefinition(created.definitionId), {
    ...restored,
    changed: false,
  });
  assert.equal(
    domain.state.listDefinitions(50).definitions[0]?.status,
    "disabled",
  );
  assert.throws(
    () => domain.state.enableDefinition(created.definitionId),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_NOT_READY",
  );

  await writeFile(executable, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
  await chmod(executable, 0o755);
  assert.equal(
    domain.state.enableDefinition(created.definitionId).status,
    "enabled",
  );
  const future = domain.state.triggerJob(
    created.definitionId,
    "after-explicit-enable",
    { count: 3, nested: { a: 3, b: 3 } },
  );
  assert.equal(future.kind, "accepted");

  const database = new DatabaseSync(domain.databasePath, { readOnly: true });
  try {
    const events = database
      .prepare(
        "SELECT event_code FROM queue_events WHERE definition_id = ? ORDER BY event_id",
      )
      .all(created.definitionId) as unknown as ReadonlyArray<{
      readonly event_code: string;
    }>;
    assert.deepEqual(
      events.map((row) => row.event_code),
      [
        "DEFINITION_APPLIED",
        "DEFINITION_ENABLED",
        "JOB_QUEUED",
        "DEFINITION_ARCHIVED",
        "DEFINITION_RESTORED",
        "DEFINITION_ENABLED",
        "JOB_QUEUED",
      ],
    );
  } finally {
    database.close();
  }
});

test("Trigger validation is non-mutating, exhaustive, and does not apply defaults or coercion", async (t) => {
  const domain = await createDomain();
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const schema = {
    $schema: "https://json-schema.org/draft/2020-12/schema",
    type: "object",
    properties: {
      count: { type: "integer", default: 7 },
      name: { type: "string", default: "inserted" },
    },
    required: ["count", "name"],
    additionalProperties: false,
  } as const;
  const created = domain.state.applyDefinition(
    definitionDocument({ triggerInputSchema: schema }),
  );
  domain.state.enableDefinition(created.definitionId);

  const input = { count: "1", extra: true };
  const invalid = domain.state.triggerJob(
    created.definitionId,
    "invalid-request",
    input,
  );
  assert.equal(invalid.kind, "invalid");
  if (invalid.kind !== "invalid") assert.fail("expected invalid Trigger");
  assert.deepEqual(input, { count: "1", extra: true });
  assert.deepEqual(
    invalid.evaluation.findings.map((finding) => finding.evidence.path),
    ["/count", "/extra", "/name"],
  );
  assert.deepEqual(durableCounts(domain.databasePath), {
    jobs: 0,
    bindings: 0,
    queuedEvents: 0,
  });
});

test("the effective loaded Host ceiling can lower a previously enabled Definition limit", async (t) => {
  const domain = await createDomain();
  let state = domain.state;
  t.after(async () => {
    state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const created = state.applyDefinition(
    definitionDocument({
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "string",
      },
      triggerInputBytes: 16,
    }),
  );
  state.enableDefinition(created.definitionId);
  state.close();

  const driftedHost = cloneHostConfiguration();
  (driftedHost.resources as { triggerInputBytes: number }).triggerInputBytes =
    8;
  state = openQueueState(domain.databasePath, {
    hostConfiguration: driftedHost,
    hostConfigurationFile: join(domain.root, "config.json"),
  });
  assert.throws(
    () =>
      state.triggerJob(created.definitionId, "host-lowered-request", "1234567"),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "TRIGGER_INPUT_TOO_LARGE" &&
      error.diagnostic.evidence.definitionLimitBytes === 16 &&
      error.diagnostic.evidence.hostLimitBytes === 8 &&
      error.diagnostic.evidence.effectiveLimitBytes === 8,
  );
  assert.deepEqual(durableCounts(domain.databasePath), {
    jobs: 0,
    bindings: 0,
    queuedEvents: 0,
  });
});

test("oversized and disabled Triggers fail before Job or Idempotency creation", async (t) => {
  const domain = await createDomain();
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const created = domain.state.applyDefinition(
    definitionDocument({
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "string",
      },
      triggerInputBytes: 8,
    }),
  );

  assert.throws(
    () =>
      domain.state.triggerJob(created.definitionId, "disabled-request", "ok"),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_DISABLED",
  );
  domain.state.enableDefinition(created.definitionId);
  assert.throws(
    () =>
      domain.state.triggerJob(
        created.definitionId,
        "oversized-request",
        "1234567",
      ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "TRIGGER_INPUT_TOO_LARGE" &&
      error.diagnostic.evidence.inputBytes === 9 &&
      error.diagnostic.evidence.effectiveLimitBytes === 8,
  );
  const boundary = domain.state.triggerJob(
    created.definitionId,
    "boundary-request",
    "123456",
  );
  assert.equal(boundary.kind, "accepted");
  assert.deepEqual(durableCounts(domain.databasePath), {
    jobs: 1,
    bindings: 1,
    queuedEvents: 1,
  });
});
