import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createHash } from "node:crypto";
import { connect, createServer } from "node:net";
import { DatabaseSync } from "node:sqlite";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import {
  PROTOCOL_FRAME_BYTES,
  requestQueueDefinitionApply,
  requestQueueDefinitionArchive,
  requestQueueDefinitionDisable,
  requestQueueDefinitionEnable,
  requestQueueDefinitionExport,
  requestQueueDefinitionInspect,
  requestQueueDefinitionList,
  requestQueueDefinitionReadiness,
  requestQueueDefinitionRestore,
  requestQueueDefinitionRevisions,
  requestQueueEventCatchUp,
  requestQueueJobCancel,
  requestQueueJobInspect,
  requestQueueJobList,
  requestQueueScheduleApply,
  requestQueueScheduleArchive,
  requestQueueScheduleDisable,
  requestQueueScheduleEnable,
  requestQueueScheduleExport,
  requestQueueScheduleInspect,
  requestQueueScheduleList,
  requestQueueScheduleRevisions,
  requestQueueStatus,
  requestQueueTrigger,
  type QueueStatus,
} from "../src/protocol.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { hashScheduleApplyPayload } from "../src/schedule.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

class ControlledClock {
  constructor(private instant: Date) {}

  now(): Date {
    return new Date(this.instant);
  }

  set(instant: string): void {
    this.instant = new Date(instant);
  }
}

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly socketPath: string;
  readonly ownershipPath: string;
  readonly databasePath: string;
}

function cloneConfiguration(): HostConfiguration {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as HostConfiguration;
}

// A ControlledClock drives the daemon, but Attempt supervisors stamp terminal
// packets with the real time, and appending that event prunes by age. Keep
// events from a fixed historical clock regardless of the wall date.
function controlledClockConfiguration(): HostConfiguration {
  const configuration = cloneConfiguration();
  return {
    ...configuration,
    retention: { ...configuration.retention, eventMs: Number.MAX_SAFE_INTEGER },
  };
}

function definitionDocument(
  overrides: {
    readonly definitionId?: string;
    readonly baseRevision?: number;
    readonly command?: {
      readonly executable: string;
      readonly arguments: readonly string[];
      readonly workingDirectory: string;
    };
    readonly triggerInputSchema?: unknown;
    readonly resourceLimits?: {
      readonly triggerInputBytes: number;
      readonly attemptOutputBytes: number;
      readonly resultArtifactBytes: number;
    };
    readonly retryPolicy?: { readonly maxAttempts: number };
    readonly executionTimeoutMs?: number;
    readonly concurrencyKey?: string;
  } = {},
) {
  return parseDefinitionApplyPayload({
    command: {
      executable: "echo",
      arguments: ["hello"],
      workingDirectory: "/tmp",
      ...(overrides.command === undefined ? {} : overrides.command),
    },
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      properties: {
        message: { type: "string" },
        metadata: {
          const: { $ref: "https://example.invalid/literal-instance-value" },
        },
      },
    },
    resourceLimits: {
      triggerInputBytes: 1024,
      attemptOutputBytes: 2048,
      resultArtifactBytes: 4096,
    },
    retryPolicy: { maxAttempts: 3 },
    ...(overrides.definitionId === undefined
      ? {}
      : { definitionId: overrides.definitionId }),
    ...(overrides.baseRevision === undefined
      ? {}
      : { baseRevision: overrides.baseRevision }),
    ...(overrides.triggerInputSchema === undefined
      ? {}
      : { triggerInputSchema: overrides.triggerInputSchema }),
    ...(overrides.resourceLimits === undefined
      ? {}
      : { resourceLimits: overrides.resourceLimits }),
    ...(overrides.retryPolicy === undefined
      ? {}
      : { retryPolicy: overrides.retryPolicy }),
    ...(overrides.executionTimeoutMs === undefined
      ? {}
      : { executionTimeoutMs: overrides.executionTimeoutMs }),
    ...(overrides.concurrencyKey === undefined
      ? {}
      : { concurrencyKey: overrides.concurrencyKey }),
  });
}

async function runCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return new Promise((resolveResult, reject) => {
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
    child.once("close", (code) => resolveResult({ code, stdout, stderr }));
  });
}

async function exchangeProtocolFrame(
  socketPath: string,
  input: Uint8Array,
): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const socket = connect(socketPath);
    const chunks: Buffer[] = [];
    let receivedBytes = 0;
    socket.once("connect", () => socket.end(input));
    socket.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
      receivedBytes += chunk.length;
    });
    socket.once("error", reject);
    socket.once("close", () => resolve(Buffer.concat(chunks, receivedBytes)));
  });
}

function protocolFrameWithBodyBytes(
  value: Readonly<Record<string, unknown>>,
  bodyBytes: number,
): Buffer {
  const json = Buffer.from(JSON.stringify(value));
  assert.ok(json.length <= bodyBytes);
  return Buffer.concat([
    Buffer.alloc(bodyBytes - json.length, 0x20),
    json,
    Buffer.from("\n"),
  ]);
}

function splitFrame(frame: Buffer, fragmentCount: number): readonly Buffer[] {
  return Array.from({ length: fragmentCount }, (_, index) =>
    frame.subarray(
      Math.floor((frame.length * index) / fragmentCount),
      Math.floor((frame.length * (index + 1)) / fragmentCount),
    ),
  );
}

async function writeSocketFragment(
  socket: ReturnType<typeof connect>,
  fragment: Buffer,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    socket.write(fragment, (error) => (error ? reject(error) : resolve()));
  });
  await new Promise<void>((resolve) => setImmediate(resolve));
}

async function createInstallation(
  configuration: HostConfiguration = cloneConfiguration(),
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-daemon-test-"));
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
  const document = join(root, "host.json");
  await writeFile(document, JSON.stringify(configuration), "utf8");
  const apply = await runCommand(["config", "apply", document, "--json"], env);
  assert.equal(apply.code, 0, apply.stderr);
  return {
    root,
    env,
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
    ownershipPath: join(stateHome, "omqueue", "run", "daemon.lock"),
    databasePath: join(stateHome, "omqueue", "queue.sqlite3"),
  };
}

async function writeExecutable(path: string): Promise<void> {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
  await chmod(path, 0o755);
}

function inspectDefinitionCounts(databasePath: string): {
  readonly definitions: number;
  readonly revisions: number;
  readonly events: number;
} {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const count = (table: string): number =>
      (
        database.prepare(`SELECT count(*) AS count FROM ${table}`).get() as {
          readonly count: number;
        }
      ).count;
    return {
      definitions: count("definitions"),
      revisions: count("definition_revisions"),
      events: count("queue_events"),
    };
  } finally {
    database.close();
  }
}

function inspectDefinitionPersistence(
  databasePath: string,
  definitionId: string,
): {
  readonly definitions: number;
  readonly revisions: number;
  readonly events: number;
  readonly currentRevision: number;
  readonly status: string;
  readonly definitionEventRevisions: readonly number[];
  readonly definitionEventCodes: readonly string[];
  readonly jobs: number;
} {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const count = (table: string): number => {
      const row = database
        .prepare(`SELECT count(*) AS count FROM ${table}`)
        .get() as {
        readonly count: number;
      };
      return row.count;
    };
    const current = database
      .prepare(
        "SELECT current_revision, status FROM definitions WHERE definition_id = ?",
      )
      .get(definitionId) as {
      readonly current_revision: number;
      readonly status: string;
    };
    const eventRows = database
      .prepare(
        "SELECT event_code, definition_revision FROM queue_events WHERE definition_id = ? ORDER BY event_id",
      )
      .all(definitionId) as unknown as ReadonlyArray<{
      readonly event_code: string;
      readonly definition_revision: number;
    }>;
    const jobsTable = database
      .prepare(
        "SELECT count(*) AS count FROM sqlite_schema WHERE type = 'table' AND name = 'jobs'",
      )
      .get() as { readonly count: number };
    return {
      definitions: count("definitions"),
      revisions: count("definition_revisions"),
      events: count("queue_events"),
      currentRevision: current.current_revision,
      status: current.status,
      definitionEventRevisions: eventRows.map((row) => row.definition_revision),
      definitionEventCodes: eventRows.map((row) => row.event_code),
      jobs: jobsTable.count === 0 ? 0 : count("jobs"),
    };
  } finally {
    database.close();
  }
}

function startDaemon(installation: Installation): {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
} {
  const child = spawn(process.execPath, [cliPath, "daemon", "run"], {
    env: installation.env,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const output = { stdout: "", stderr: "" };
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => (output.stdout += chunk));
  child.stderr.on("data", (chunk: string) => (output.stderr += chunk));
  return { child, output };
}

async function waitForSocket(
  path: string,
  daemon: ReturnType<typeof startDaemon>,
): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    try {
      if (
        (await lstat(path)).isSocket() &&
        daemon.output.stdout.includes("Queue daemon ready:")
      ) {
        return;
      }
    } catch {
      // The daemon may still be starting.
    }
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(
        `daemon exited before opening its socket: ${daemon.output.stderr}`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`daemon did not open ${path}: ${daemon.output.stderr}`);
}

async function waitForInProcessSocket(path: string): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    try {
      if ((await lstat(path)).isSocket()) return;
    } catch {
      // The daemon may still be starting.
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`daemon did not open ${path}`);
}

async function createUnrecordedSocket(
  path: string,
): Promise<() => Promise<void>> {
  const fixture = spawn(
    process.execPath,
    [
      "-e",
      "const net=require('node:net');net.createServer().listen(process.argv[1],()=>process.stdout.write('ready\\n'));",
      path,
    ],
    { stdio: ["pipe", "pipe", "pipe"] },
  );
  fixture.stdout.setEncoding("utf8");
  await new Promise<void>((resolve, reject) => {
    fixture.once("error", reject);
    fixture.stdout.once("data", () => resolve());
    fixture.once("close", (code) =>
      reject(new Error(`socket fixture exited early with ${code ?? "signal"}`)),
    );
  });
  return async () => {
    if (fixture.exitCode !== null || fixture.signalCode !== null) return;
    fixture.kill("SIGKILL");
    await new Promise<void>((resolve) =>
      fixture.once("close", () => resolve()),
    );
  };
}

async function killDaemon(
  daemon: ReturnType<typeof startDaemon>,
): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGKILL");
  await new Promise<void>((resolve) =>
    daemon.child.once("close", () => resolve()),
  );
}

async function stopDaemon(
  daemon: ReturnType<typeof startDaemon>,
): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGTERM");
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      daemon.child.kill("SIGKILL");
      reject(new Error("daemon did not stop after SIGTERM"));
    }, 5_000);
    daemon.child.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function waitForJobTerminal(
  environment: NodeJS.ProcessEnv,
  jobId: string,
): Promise<void> {
  for (let attempt = 0; attempt < 100; attempt += 1) {
    const inspection = await requestQueueJobInspect(environment, jobId);
    if (
      inspection.job.state === "succeeded" ||
      inspection.job.state === "failed"
    ) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`Job ${jobId} did not reach a terminal state`);
}

test("protocol returns stable diagnostics for malformed frames, shapes, and operations", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const cases: ReadonlyArray<{
    name: string;
    input: Buffer;
    code: string;
    requestId?: string;
  }> = [
    {
      name: "invalid UTF-8",
      input: Buffer.from([0xff, 0x0a]),
      code: "PROTOCOL_FRAME_MALFORMED",
    },
    {
      name: "invalid JSON",
      input: Buffer.from("{bad json}\n"),
      code: "PROTOCOL_FRAME_MALFORMED",
    },
    {
      name: "non-object shape",
      input: Buffer.from("[]\n"),
      code: "PROTOCOL_REQUEST_INVALID",
    },
    {
      name: "duplicate non-identity field",
      input: Buffer.from(
        '{"protocolVersion":1,"requestId":"duplicate-other","operation":"status","operation":"status"}\n',
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "duplicate-other",
    },
    {
      name: "duplicate request identity",
      input: Buffer.from(
        '{"protocolVersion":1,"requestId":"first","requestId":"second","operation":"status"}\n',
      ),
      code: "PROTOCOL_REQUEST_INVALID",
    },
    {
      name: "unknown request field",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "shape", operation: "status", extra: true })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "shape",
    },
    {
      name: "unsupported operation",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "operation", operation: "submit" })}\n`,
      ),
      code: "PROTOCOL_OPERATION_UNSUPPORTED",
      requestId: "operation",
    },
    {
      name: "Definition deletion is not a protocol operation",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "no-definition-delete", operation: "definition delete", definitionId: "definition" })}\n`,
      ),
      code: "PROTOCOL_OPERATION_UNSUPPORTED",
      requestId: "no-definition-delete",
    },
    {
      name: "invalid Definition revision preserves request identity",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "definition-revision", operation: "definition inspect", definitionId: "missing", revision: 0 })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "definition-revision",
    },
    {
      name: "invalid Definition cursor preserves request identity",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "definition-cursor", operation: "definition list", cursor: "not-base64-json" })}\n`,
      ),
      code: "PROTOCOL_CURSOR_INVALID",
      requestId: "definition-cursor",
    },
    {
      name: "invalid Draft 2020-12 schema preserves request identity",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "definition-schema", operation: "definition apply", definition: { ...definitionDocument(), triggerInputSchema: { $schema: "https://json-schema.org/draft/2020-12/schema", type: "not-a-json-schema-type" } } })}\n`,
      ),
      code: "DEFINITION_APPLY_INVALID",
      requestId: "definition-schema",
    },
    {
      name: "external JSON Schema reference is rejected",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "definition-external-ref", operation: "definition apply", definition: { ...definitionDocument(), triggerInputSchema: { $schema: "https://json-schema.org/draft/2020-12/schema", $ref: "https://example.invalid/schema.json" } } })}\n`,
      ),
      code: "DEFINITION_APPLY_INVALID",
      requestId: "definition-external-ref",
    },
    {
      name: "asynchronous JSON Schema validation is rejected",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "definition-async-schema", operation: "definition apply", definition: { ...definitionDocument(), triggerInputSchema: { $schema: "https://json-schema.org/draft/2020-12/schema", $async: true, type: "string" } } })}\n`,
      ),
      code: "DEFINITION_APPLY_INVALID",
      requestId: "definition-async-schema",
    },
    {
      name: "manual Trigger requires an Idempotency key",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "trigger-key", operation: "trigger", definitionId: "missing", input: null })}\n`,
      ),
      code: "TRIGGER_IDEMPOTENCY_KEY_INVALID",
      requestId: "trigger-key",
    },
    {
      name: "manual Trigger requires explicit input including null",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "trigger-input", operation: "trigger", definitionId: "missing", idempotencyKey: "key" })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "trigger-input",
    },
    ...[
      "",
      " ",
      "queued,",
      ",queued",
      "queued,,running",
      "Queued",
      "queued, running",
      "not_a_state",
    ].map((state) => ({
      name: `invalid Job state filter ${JSON.stringify(state)}`,
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: `job-state-${Buffer.from(state).toString("hex")}`, operation: "job list", state })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: `job-state-${Buffer.from(state).toString("hex")}`,
    })),
    {
      name: "non-string Job state filter",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "job-state-type", operation: "job list", state: ["queued"] })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "job-state-type",
    },
    ...[
      { name: "empty", value: "" },
      { name: "null-byte", value: "invalid\0key" },
      { name: "unpaired-surrogate", value: "invalid\ud800key" },
      { name: "non-string", value: 7 },
    ].map(({ name, value }) => ({
      name: `invalid Job Concurrency-key filter ${name}`,
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: `job-concurrency-${name}`, operation: "job list", concurrencyKey: value })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: `job-concurrency-${name}`,
    })),
    ...[
      { name: "empty", value: "" },
      { name: "blank", value: " \u0085\uFEFF" },
      { name: "null-byte", value: "invalid\0label" },
      { name: "unpaired-surrogate", value: "invalid\ud800label" },
      { name: "oversized", value: "x".repeat(257) },
      { name: "non-string", value: 7 },
      { name: "null", value: null },
    ].map(({ name, value }) => ({
      name: `invalid Job Label filter ${name}`,
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: `job-label-${name}`, operation: "job list", label: value })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: `job-label-${name}`,
    })),
    {
      name: "duplicate Job Label filter field",
      input: Buffer.from(
        '{"protocolVersion":1,"requestId":"job-label-duplicate","operation":"job list","label":"one","label":"two"}\n',
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "job-label-duplicate",
    },
    ...[
      { name: "empty", value: "" },
      { name: "blank", value: " \u0085\uFEFF" },
      { name: "null-byte", value: "invalid\0label" },
      { name: "unpaired-surrogate", value: "invalid\ud800label" },
      { name: "oversized", value: "x".repeat(257) },
      { name: "multibyte-oversized", value: "é".repeat(129) },
      { name: "non-string", value: 7 },
      { name: "null", value: null },
    ].map(({ name, value }) => ({
      name: `invalid Schedule Label filter ${name}`,
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: `schedule-label-${name}`, operation: "schedule list", label: value })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: `schedule-label-${name}`,
      path: "/label",
      nextActionPattern: /exact nonblank well-formed Unicode Label/u,
    })),
    {
      name: "duplicate Schedule Label filter field",
      input: Buffer.from(
        '{"protocolVersion":1,"requestId":"schedule-label-duplicate","operation":"schedule list","label":"one","label":"two"}\n',
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "schedule-label-duplicate",
    },
    {
      name: "unknown Job list field",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "job-list-unknown", operation: "job list", concurrency_key: "key" })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "job-list-unknown",
    },
    {
      name: "missing newline",
      input: Buffer.from(
        JSON.stringify({
          protocolVersion: 1,
          requestId: "missing-newline",
          operation: "status",
        }),
      ),
      code: "PROTOCOL_FRAME_MALFORMED",
      requestId: "missing-newline",
    },
  ];

  for (const testCase of cases) {
    await t.test(testCase.name, async () => {
      const raw = await exchangeProtocolFrame(
        installation.socketPath,
        testCase.input,
      );
      assert.equal(raw.subarray(0, -1).includes(0x0a), false);
      const response = JSON.parse(raw.toString("utf8")) as {
        ok: boolean;
        requestId?: string;
        error: {
          code: string;
          evidence?: { path?: string };
          nextAction: string;
        };
      };
      assert.equal(response.ok, false);
      assert.equal(response.requestId, testCase.requestId);
      assert.equal(response.error.code, testCase.code);
      assert.ok(response.error.nextAction.length > 0);
      if ("path" in testCase) {
        assert.equal(response.error.evidence?.path, testCase.path);
      }
      if (
        "nextActionPattern" in testCase &&
        testCase.nextActionPattern instanceof RegExp
      ) {
        assert.match(response.error.nextAction, testCase.nextActionPattern);
      }
    });
  }
});

test("definition protocol supports immutable revisions, pagination, and export", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const first = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  const createdId = first.definitionId;
  const firstCreated = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  const third = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );

  const created = [first, firstCreated, third]
    .map((entry) => entry.definitionId)
    .sort();

  const paged = await requestQueueDefinitionList(installation.env, 2);
  assert.equal(paged.definitions.length, 2);
  assert.equal(paged.hasMore, true);
  assert.equal(typeof paged.nextCursor, "string");
  assert.ok(paged.nextAction.length > 0);

  const next = await requestQueueDefinitionList(
    installation.env,
    2,
    paged.nextCursor,
  );
  assert.equal(next.definitions.length, 1);
  assert.equal(next.hasMore, false);
  assert.equal(next.nextCursor, undefined);
  assert.match(next.nextAction, /result is complete/u);
  const listed = [...paged.definitions, ...next.definitions].map(
    (entry) => entry.definitionId,
  );
  assert.deepEqual(listed, created);
  await assert.rejects(
    requestQueueDefinitionList(installation.env, 1, paged.nextCursor),
    (error: unknown) => {
      if (
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH"
      ) {
        return true;
      }
      return false;
    },
  );

  const inspect1 = await requestQueueDefinitionInspect(
    installation.env,
    createdId,
    1,
  );
  assert.equal(inspect1.revision, 1);

  const secondRevision = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      definitionId: createdId,
      baseRevision: 1,
      command: {
        executable: "echo",
        arguments: ["updated"],
        workingDirectory: "/tmp",
      },
    }),
  );
  assert.equal(secondRevision.changed, true);
  assert.equal(secondRevision.revision, 2);

  const thirdRevision = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      definitionId: createdId,
      baseRevision: 2,
      command: {
        executable: "echo",
        arguments: ["updated-again"],
        workingDirectory: "/tmp",
      },
    }),
  );
  assert.equal(thirdRevision.revision, 3);

  const idempotent = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      definitionId: createdId,
      baseRevision: 3,
      command: {
        executable: "echo",
        arguments: ["updated-again"],
        workingDirectory: "/tmp",
      },
    }),
  );
  assert.equal(idempotent.changed, false);
  assert.equal(idempotent.revision, 3);

  const staleIdentical = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      definitionId: createdId,
      baseRevision: 1,
      command: {
        executable: "echo",
        arguments: ["updated-again"],
        workingDirectory: "/tmp",
      },
    }),
  );
  assert.equal(staleIdentical.changed, false);
  assert.equal(staleIdentical.revision, 3);

  await assert.rejects(
    requestQueueDefinitionApply(
      installation.env,
      definitionDocument({
        definitionId: createdId,
        baseRevision: 1,
        command: {
          executable: "echo",
          arguments: ["conflict"],
          workingDirectory: "/tmp",
        },
      }),
    ),
    (error: unknown) => {
      if (
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "DEFINITION_UPDATE_REJECTED"
      ) {
        return true;
      }
      return false;
    },
  );

  assert.deepEqual(
    inspectDefinitionPersistence(installation.databasePath, createdId),
    {
      definitions: 3,
      revisions: 5,
      events: 5,
      currentRevision: 3,
      status: "disabled",
      definitionEventRevisions: [1, 2, 3],
      definitionEventCodes: [
        "DEFINITION_APPLIED",
        "DEFINITION_APPLIED",
        "DEFINITION_APPLIED",
      ],
      jobs: 0,
    },
  );

  const revisionsPage1 = await requestQueueDefinitionRevisions(
    installation.env,
    createdId,
    1,
  );
  assert.equal(revisionsPage1.revisions.length, 1);
  const revision1 = revisionsPage1.revisions[0];
  assert.ok(revision1 !== undefined);
  assert.equal(revision1.revision, 1);
  assert.equal(revisionsPage1.hasMore, true);
  assert.equal(typeof revisionsPage1.nextCursor, "string");

  const revisionsPage2 = await requestQueueDefinitionRevisions(
    installation.env,
    createdId,
    1,
    revisionsPage1.nextCursor,
  );
  assert.equal(revisionsPage2.revisions.length, 1);
  const revision2 = revisionsPage2.revisions[0];
  assert.ok(revision2 !== undefined);
  assert.equal(revision2.revision, 2);

  const revisionsPage3 = await requestQueueDefinitionRevisions(
    installation.env,
    createdId,
    1,
    revisionsPage2.nextCursor,
  );
  assert.equal(revisionsPage3.revisions.length, 1);
  const revision3 = revisionsPage3.revisions[0];
  assert.ok(revision3 !== undefined);
  assert.equal(revision3.revision, 3);
  assert.equal(revisionsPage3.hasMore, false);
  assert.equal(revisionsPage3.nextCursor, undefined);

  const latest = await requestQueueDefinitionExport(
    installation.env,
    createdId,
  );
  assert.equal(latest.revision, 3);
  assert.equal(latest.definition.command.arguments[0], "updated-again");

  const reverted = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({ definitionId: createdId, baseRevision: 3 }),
  );
  assert.equal(reverted.changed, true);
  assert.equal(reverted.revision, 4);
  const revertedExport = await requestQueueDefinitionExport(
    installation.env,
    createdId,
  );
  assert.equal(revertedExport.revision, 4);
  assert.deepEqual(revertedExport.definition.command.arguments, ["hello"]);
  assert.deepEqual(
    inspectDefinitionPersistence(installation.databasePath, createdId),
    {
      definitions: 3,
      revisions: 6,
      events: 6,
      currentRevision: 4,
      status: "disabled",
      definitionEventRevisions: [1, 2, 3, 4],
      definitionEventCodes: [
        "DEFINITION_APPLIED",
        "DEFINITION_APPLIED",
        "DEFINITION_APPLIED",
        "DEFINITION_APPLIED",
      ],
      jobs: 0,
    },
  );

  await assert.rejects(
    requestQueueDefinitionInspect(installation.env, createdId, 99),
    (error: unknown) => {
      if (
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "DEFINITION_REVISION_NOT_FOUND"
      ) {
        return true;
      }
      return false;
    },
  );
});

test("Definition lifecycle converges through protocol and both CLI surfaces without changing accepted Jobs", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);
  const accepted = await requestQueueTrigger(
    installation.env,
    created.definitionId,
    "accepted-before-lifecycle",
    { message: "preserved" },
  );

  const disabled = await requestQueueDefinitionDisable(
    installation.env,
    created.definitionId,
  );
  assert.equal(disabled.changed, true);
  assert.equal(disabled.status, "disabled");
  const repeatedDisable = await runCommand(
    ["definition", "disable", created.definitionId, "--json"],
    installation.env,
  );
  assert.equal(repeatedDisable.code, 0, repeatedDisable.stderr);
  assert.deepEqual(JSON.parse(repeatedDisable.stdout), {
    ok: true,
    operation: "definition disable",
    result: { ...disabled, changed: false },
  });
  const acceptedReplay = await requestQueueTrigger(
    installation.env,
    created.definitionId,
    "accepted-before-lifecycle",
    { message: "preserved" },
  );
  assert.equal(acceptedReplay.jobId, accepted.jobId);
  assert.equal(acceptedReplay.definitionRevision, accepted.definitionRevision);
  assert.equal(
    acceptedReplay.definitionSnapshotSha256,
    accepted.definitionSnapshotSha256,
  );
  await assert.rejects(
    requestQueueTrigger(
      installation.env,
      created.definitionId,
      "rejected-while-disabled",
      { message: "future" },
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_DISABLED",
  );

  await requestQueueDefinitionEnable(installation.env, created.definitionId);
  const archivedCli = await runCommand(
    ["definition", "archive", created.definitionId],
    installation.env,
  );
  assert.equal(archivedCli.code, 0, archivedCli.stderr);
  assert.equal(
    archivedCli.stdout,
    `Definition ${created.definitionId} archived at revision 1.\n`,
  );
  const inspectedArchived = await requestQueueDefinitionInspect(
    installation.env,
    created.definitionId,
  );
  assert.equal(inspectedArchived.status, "archived");
  assert.deepEqual(
    (await requestQueueDefinitionList(installation.env)).definitions,
    [],
  );
  assert.equal(
    (
      await requestQueueDefinitionArchive(
        installation.env,
        created.definitionId,
      )
    ).changed,
    false,
  );
  await assert.rejects(
    requestQueueTrigger(
      installation.env,
      created.definitionId,
      "rejected-while-archived",
      { message: "future" },
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_ARCHIVED",
  );

  const restoredCli = await runCommand(
    ["definition", "restore", created.definitionId, "--json"],
    installation.env,
  );
  assert.equal(restoredCli.code, 0, restoredCli.stderr);
  const restoredBody = JSON.parse(restoredCli.stdout) as {
    readonly operation: string;
    readonly result: {
      readonly status: string;
      readonly changed: boolean;
    };
  };
  assert.equal(restoredBody.operation, "definition restore");
  assert.deepEqual(restoredBody.result, {
    definitionId: created.definitionId,
    revision: 1,
    status: "disabled",
    changed: true,
  });
  assert.equal(
    (
      await requestQueueDefinitionRestore(
        installation.env,
        created.definitionId,
      )
    ).changed,
    false,
  );
  await assert.rejects(
    requestQueueTrigger(
      installation.env,
      created.definitionId,
      "rejected-before-enable",
      { message: "future" },
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_DISABLED",
  );

  const enabledCli = await runCommand(
    ["definition", "enable", created.definitionId],
    installation.env,
  );
  assert.equal(enabledCli.code, 0, enabledCli.stderr);
  assert.equal(
    enabledCli.stdout,
    `Definition ${created.definitionId} enabled at revision 1.\n`,
  );
  const future = await requestQueueTrigger(
    installation.env,
    created.definitionId,
    "accepted-after-enable",
    { message: "future" },
  );
  assert.equal(future.state, "queued");

  const persistence = inspectDefinitionPersistence(
    installation.databasePath,
    created.definitionId,
  );
  assert.equal(persistence.definitions, 1);
  assert.equal(persistence.revisions, 1);
  assert.ok(persistence.events >= 9);
  assert.equal(persistence.currentRevision, 1);
  assert.equal(persistence.status, "enabled");
  assert.equal(persistence.jobs, 2);
  assert.deepEqual(
    persistence.definitionEventCodes.filter(
      (code) => code !== "JOB_SUCCEEDED" && code !== "JOB_FAILED",
    ),
    [
      "DEFINITION_APPLIED",
      "DEFINITION_ENABLED",
      "JOB_QUEUED",
      "DEFINITION_DISABLED",
      "DEFINITION_ENABLED",
      "DEFINITION_ARCHIVED",
      "DEFINITION_RESTORED",
      "DEFINITION_ENABLED",
      "JOB_QUEUED",
    ],
  );
  assert.ok(
    persistence.definitionEventRevisions.every((revision) => revision === 1),
  );
});

test("definition list defaults to 50 records and caps pages at 200", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  for (let index = 0; index < 201; index += 1) {
    await requestQueueDefinitionApply(
      installation.env,
      definitionDocument({
        command: {
          executable: "echo",
          arguments: [`definition-${index}`],
          workingDirectory: "/tmp",
        },
      }),
    );
  }

  const defaultPage = await requestQueueDefinitionList(installation.env);
  assert.equal(defaultPage.definitions.length, 50);
  assert.equal(defaultPage.hasMore, true);

  const cappedPage = await requestQueueDefinitionList(installation.env, 999);
  assert.equal(cappedPage.definitions.length, 200);
  assert.equal(cappedPage.hasMore, true);
  assert.ok(cappedPage.nextCursor !== undefined);
  assert.match(cappedPage.nextAction, /"limit":200/u);

  const finalPage = await requestQueueDefinitionList(
    installation.env,
    999,
    cappedPage.nextCursor,
  );
  assert.equal(finalPage.definitions.length, 1);
  assert.equal(finalPage.hasMore, false);
  assert.equal(finalPage.nextCursor, undefined);
});

test("Job list exposes compact current state through protocol and real CLI with exact keyset continuation", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({ concurrencyKey: "list-resource" }),
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);
  const originalIds: string[] = [];
  for (let index = 0; index < 201; index += 1) {
    const job = await requestQueueTrigger(
      installation.env,
      created.definitionId,
      `job-list-${index}`,
      { privateTriggerInput: index },
    );
    originalIds.push(job.jobId);
  }

  const defaultPage = await requestQueueJobList(installation.env);
  assert.equal(defaultPage.jobs.length, 50);
  assert.equal(defaultPage.hasMore, true);

  const cappedPage = await requestQueueJobList(installation.env, 999);
  assert.equal(cappedPage.jobs.length, 200);
  assert.equal(cappedPage.hasMore, true);
  assert.match(cappedPage.nextAction, /omqueue job list --limit 200/u);
  assert.match(cappedPage.nextAction, /"operation":"job list"/u);
  assert.equal(cappedPage.nextCursor !== undefined, true);
  const capEnd = await requestQueueJobList(
    installation.env,
    999,
    cappedPage.nextCursor,
  );
  assert.equal(capEnd.jobs.length, 1);
  assert.equal(capEnd.hasMore, false);
  assert.equal(capEnd.nextCursor, undefined);
  assert.equal(
    capEnd.nextAction,
    "No further 'job list' page is available; this result is complete.",
  );

  const first = await requestQueueJobList(installation.env, 2);
  assert.equal(first.jobs.length, 2);
  assert.ok(first.nextCursor !== undefined);
  await new Promise((resolve) => setTimeout(resolve, 5));
  const newer = await requestQueueTrigger(
    installation.env,
    created.definitionId,
    "job-list-newer",
    { privateTriggerInput: "newer" },
  );
  const traversed = [...first.jobs.map((job) => job.jobId)];
  let cursor: string | undefined = first.nextCursor;
  while (cursor !== undefined) {
    const page = await requestQueueJobList(installation.env, 2, cursor);
    traversed.push(...page.jobs.map((job) => job.jobId));
    cursor = page.nextCursor;
  }
  assert.equal(traversed.length, originalIds.length);
  assert.equal(new Set(traversed).size, originalIds.length);
  assert.deepEqual(new Set(traversed), new Set(originalIds));
  assert.equal(traversed.includes(newer.jobId), false);

  const normalizedFilter = await requestQueueJobList(
    installation.env,
    1,
    undefined,
    "running,queued,queued",
    "list-resource",
  );
  assert.ok(
    normalizedFilter.jobs.every(
      (job) =>
        (job.state === "queued" || job.state === "running") &&
        job.concurrencyKey === "list-resource",
    ),
  );
  assert.ok(normalizedFilter.nextCursor !== undefined);
  const equivalentContinuation = await requestQueueJobList(
    installation.env,
    1,
    normalizedFilter.nextCursor,
    "queued,running",
    "list-resource",
  );
  assert.equal(equivalentContinuation.jobs.length, 1);
  await assert.rejects(
    requestQueueJobList(
      installation.env,
      1,
      normalizedFilter.nextCursor,
      "failed",
      "list-resource",
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH",
  );
  await assert.rejects(
    requestQueueJobList(
      installation.env,
      1,
      normalizedFilter.nextCursor,
      "queued,running",
      "different-resource",
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH",
  );
  const emptyFiltered = await requestQueueJobList(
    installation.env,
    50,
    undefined,
    "unknown",
  );
  assert.deepEqual(emptyFiltered.jobs, []);
  assert.equal(emptyFiltered.hasMore, false);
  const unmatchedKey = await requestQueueJobList(
    installation.env,
    50,
    undefined,
    undefined,
    "unmatched-valid-key",
  );
  assert.deepEqual(unmatchedKey.jobs, []);
  assert.equal(unmatchedKey.hasMore, false);

  await assert.rejects(
    requestQueueJobList(installation.env, 1, first.nextCursor),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH",
  );
  await assert.rejects(
    requestQueueJobList(
      installation.env,
      50,
      (await requestQueueEventCatchUp(installation.env, 50)).nextCursor,
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_INVALID",
  );

  const json = await runCommand(
    ["job", "list", "--limit", "1", "--json"],
    installation.env,
  );
  assert.equal(json.code, 0, json.stderr);
  const jsonBody = JSON.parse(json.stdout) as {
    readonly operation: string;
    readonly jobs: readonly Record<string, unknown>[];
    readonly hasMore: boolean;
    readonly nextCursor: string;
    readonly nextAction: string;
  };
  assert.equal(jsonBody.operation, "job list");
  assert.equal(jsonBody.jobs.length, 1);
  assert.deepEqual(Object.keys(jsonBody.jobs[0] ?? {}).sort(), [
    "concurrencyKey",
    "createdAt",
    "definitionId",
    "definitionRevision",
    "jobId",
    "latestAttempt",
    "origin",
    "queuedAt",
    "state",
  ]);
  assert.equal(jsonBody.jobs[0]?.concurrencyKey, "list-resource");
  assert.deepEqual(jsonBody.jobs[0]?.origin, { kind: "manual" });
  assert.equal(json.stdout.includes("privateTriggerInput"), false);
  assert.equal(json.stdout.includes("attempts"), false);
  assert.equal(json.stdout.includes("output"), false);

  const filteredJson = await runCommand(
    [
      "job",
      "list",
      "--state",
      "running,queued,queued",
      "--concurrency-key",
      "list-resource",
      "--limit",
      "2",
      "--json",
    ],
    installation.env,
  );
  assert.equal(filteredJson.code, 0, filteredJson.stderr);
  const filteredJsonBody = JSON.parse(filteredJson.stdout) as {
    readonly jobs: readonly {
      readonly state: string;
      readonly concurrencyKey: string | null;
    }[];
    readonly nextAction: string;
  };
  assert.ok(
    filteredJsonBody.jobs.every(
      (job) =>
        (job.state === "queued" || job.state === "running") &&
        job.concurrencyKey === "list-resource",
    ),
  );
  assert.match(filteredJsonBody.nextAction, /unchanged filters/u);
  assert.equal(filteredJsonBody.nextAction.includes("list-resource"), false);

  const human = await runCommand(
    ["job", "list", "--state", "queued", "--limit", "1"],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /state=/u);
  assert.match(human.stdout, /concurrencyKey="list-resource"/u);
  assert.match(human.stdout, /origin=manual/u);
  assert.match(human.stdout, /Inspect: omqueue job inspect [0-9a-f-]+/u);
  assert.match(human.stdout, /Has more: true/u);
  assert.match(human.stdout, /Next action:/u);
  const unmatchedCli = await runCommand(
    ["job", "list", "--concurrency-key", "unmatched-valid-key", "--json"],
    installation.env,
  );
  assert.equal(unmatchedCli.code, 0, unmatchedCli.stderr);
  const unmatchedCliBody = JSON.parse(unmatchedCli.stdout) as {
    readonly jobs: readonly unknown[];
    readonly hasMore: boolean;
  };
  assert.deepEqual(unmatchedCliBody.jobs, []);
  assert.equal(unmatchedCliBody.hasMore, false);

  for (const invalidState of ["", "queued,", "Queued", "queued, running"]) {
    const invalid = await runCommand(
      ["job", "list", "--state", invalidState, "--json"],
      installation.env,
    );
    assert.equal(invalid.code, 2);
    const invalidBody = JSON.parse(invalid.stderr) as {
      readonly error: { readonly code: string; readonly nextAction: string };
    };
    assert.equal(invalidBody.error.code, "PROTOCOL_REQUEST_INVALID");
    assert.match(invalidBody.error.nextAction, /exact tokens|exact lowercase/u);
  }
  for (const invalidKey of [""]) {
    const invalid = await runCommand(
      ["job", "list", "--concurrency-key", invalidKey, "--json"],
      installation.env,
    );
    assert.equal(invalid.code, 2);
    const invalidBody = JSON.parse(invalid.stderr) as {
      readonly error: { readonly code: string };
    };
    assert.equal(invalidBody.error.code, "PROTOCOL_REQUEST_INVALID");
  }

  for (;;) {
    const active = await requestQueueJobList(
      installation.env,
      200,
      undefined,
      "queued,running,cancel_requested",
      "list-resource",
    );
    if (active.jobs.length === 0) break;
    for (let index = 0; index < active.jobs.length; index += 10) {
      await Promise.all(
        active.jobs.slice(index, index + 10).map(async (job) => {
          try {
            await requestQueueJobCancel(installation.env, job.jobId);
          } catch (error) {
            if (
              !isQueueDiagnosticError(error) ||
              error.diagnostic.code !== "JOB_CANCELLATION_NOT_ACTIVE"
            ) {
              throw error;
            }
          }
        }),
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  await stopDaemon(daemon);
  const additiveResult = {
    ...defaultPage,
    futurePageField: "same-major-addition",
    jobs: defaultPage.jobs.map((job) => ({
      ...job,
      futureJobField: true,
      origin: { ...job.origin, futureOriginField: "preserved-compatible" },
    })),
  };
  let fakeServerRequestCount = 0;
  const server = createServer((socket) => {
    fakeServerRequestCount += 1;
    socket.resume();
    socket.once("end", () => {
      socket.end(
        `${JSON.stringify({
          ok: true,
          protocolVersion: 1,
          result: additiveResult,
        })}\n`,
      );
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(installation.socketPath, () => {
      server.off("error", reject);
      resolve();
    });
  });
  try {
    const additivePage = await requestQueueJobList(installation.env);
    assert.equal(additivePage.jobs.length, defaultPage.jobs.length);
    assert.equal(additivePage.jobs[0]?.jobId, defaultPage.jobs[0]?.jobId);
    const beforeCli = fakeServerRequestCount;
    const additiveCli = await runCommand(
      ["job", "list", "--json"],
      installation.env,
    );
    assert.equal(additiveCli.code, 0, additiveCli.stderr);
    assert.equal(
      fakeServerRequestCount,
      beforeCli + 1,
      "Job list CLI must not issue per-row Job inspection requests",
    );
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test("Job list filters exact immutable Labels through protocol and real CLI", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const shared = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({ concurrencyKey: "label-shared" }),
  );
  const other = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({ concurrencyKey: "label-other" }),
  );
  await requestQueueDefinitionEnable(installation.env, shared.definitionId);
  await requestQueueDefinitionEnable(installation.env, other.definitionId);
  const trigger = async (definitionId: string, key: string, label?: string) =>
    requestQueueTrigger(
      installation.env,
      definitionId,
      key,
      {},
      undefined,
      undefined,
      label,
    );

  const exact = await Promise.all([
    trigger(shared.definitionId, "label-exact-1", "Café"),
    trigger(shared.definitionId, "label-exact-2", "Café"),
    trigger(other.definitionId, "label-exact-other", "Café"),
  ]);
  const decomposed = await trigger(
    shared.definitionId,
    "label-decomposed",
    "Café",
  );
  const differentCase = await trigger(
    shared.definitionId,
    "label-case",
    "café",
  );
  const unlabeled = await trigger(shared.definitionId, "label-absent");
  const optionLikeLabels = await Promise.all(
    ["--json", "--help"].map((label, index) =>
      trigger(shared.definitionId, `label-option-like-${index}`, label),
    ),
  );
  const everyState =
    "unknown,queued,running,retry_wait,succeeded,failed,cancel_requested,cancelled,queued";

  const exactPage = await requestQueueJobList(
    installation.env,
    20,
    undefined,
    everyState,
    undefined,
    "Café",
  );
  assert.deepEqual(
    new Set(exactPage.jobs.map((job) => job.jobId)),
    new Set(exact.map((job) => job.jobId)),
  );
  assert.equal(
    exactPage.jobs.some(
      (job) =>
        job.jobId === decomposed.jobId ||
        job.jobId === differentCase.jobId ||
        job.jobId === unlabeled.jobId,
    ),
    false,
  );
  const composed = await requestQueueJobList(
    installation.env,
    20,
    undefined,
    everyState,
    "label-shared",
    "Café",
  );
  assert.deepEqual(
    new Set(composed.jobs.map((job) => job.jobId)),
    new Set(exact.slice(0, 2).map((job) => job.jobId)),
  );
  assert.deepEqual(
    (
      await requestQueueJobList(
        installation.env,
        20,
        undefined,
        undefined,
        undefined,
        "Café",
      )
    ).jobs.map((job) => job.jobId),
    [decomposed.jobId],
  );
  assert.deepEqual(
    (
      await requestQueueJobList(
        installation.env,
        20,
        undefined,
        undefined,
        undefined,
        "café",
      )
    ).jobs.map((job) => job.jobId),
    [differentCase.jobId],
  );
  const unmatched = await requestQueueJobList(
    installation.env,
    20,
    undefined,
    undefined,
    undefined,
    "unmatched",
  );
  assert.deepEqual(unmatched.jobs, []);
  assert.equal(unmatched.hasMore, false);
  assert.equal(
    (await requestQueueJobList(installation.env)).jobs.some(
      (job) => job.jobId === unlabeled.jobId,
    ),
    true,
  );

  const first = await requestQueueJobList(
    installation.env,
    1,
    undefined,
    everyState,
    "label-shared",
    "Café",
  );
  assert.ok(first.nextCursor !== undefined);
  assert.equal(first.nextCursor.includes("Café"), false);
  const decodedCursor = Buffer.from(first.nextCursor, "base64").toString(
    "utf8",
  );
  assert.equal(decodedCursor.includes("Café"), false);
  assert.equal(
    (JSON.parse(decodedCursor) as { readonly labelHash?: string }).labelHash,
    createHash("sha256").update("Café", "utf8").digest("hex"),
  );
  assert.equal(first.nextAction.includes("Café"), false);
  const continued = await requestQueueJobList(
    installation.env,
    1,
    first.nextCursor,
    "queued,running,retry_wait,succeeded,failed,cancel_requested,cancelled,unknown",
    "label-shared",
    "Café",
  );
  assert.equal(continued.jobs.length, 1);
  await assert.rejects(
    requestQueueJobList(
      installation.env,
      1,
      first.nextCursor,
      everyState,
      "label-shared",
      "CAFÉ",
    ),
    (error: unknown) => {
      if (
        !isQueueDiagnosticError(error) ||
        error.diagnostic.code !== "PROTOCOL_CURSOR_MISMATCH"
      ) {
        return false;
      }
      const diagnostic = JSON.stringify(error.diagnostic);
      assert.equal(diagnostic.includes("Café"), false);
      assert.equal(diagnostic.includes("CAFÉ"), false);
      return true;
    },
  );

  const json = await runCommand(
    ["job", "list", "--label", "Café", "--json"],
    installation.env,
  );
  assert.equal(json.code, 0, json.stderr);
  const jsonBody = JSON.parse(json.stdout) as {
    readonly jobs: readonly {
      readonly jobId: string;
      readonly label?: string;
    }[];
  };
  assert.deepEqual(
    new Set(jsonBody.jobs.map((job) => job.jobId)),
    new Set(exact.map((job) => job.jobId)),
  );
  assert.ok(jsonBody.jobs.every((job) => job.label === "Café"));

  const human = await runCommand(
    ["job", "list", "--label", "Café"],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  for (const job of exact)
    assert.match(human.stdout, new RegExp(job.jobId, "u"));
  for (const job of [decomposed, differentCase, unlabeled]) {
    assert.equal(human.stdout.includes(job.jobId), false);
  }
  assert.match(human.stdout, /label="Café"/u);

  for (const [index, label] of ["--json", "--help"].entries()) {
    const optionLikeJson = await runCommand(
      ["job", "list", "--label", label, "--json"],
      installation.env,
    );
    assert.equal(optionLikeJson.code, 0, optionLikeJson.stderr);
    const optionLikeJsonBody = JSON.parse(optionLikeJson.stdout) as {
      readonly jobs: readonly {
        readonly jobId: string;
        readonly label?: string;
      }[];
    };
    assert.equal(optionLikeJsonBody.jobs.length, 1);
    assert.equal(
      optionLikeJsonBody.jobs[0]?.jobId,
      optionLikeLabels[index]?.jobId,
    );
    assert.equal(optionLikeJsonBody.jobs[0]?.label, label);

    const optionLikeHuman = await runCommand(
      ["job", "list", "--label", label],
      installation.env,
    );
    assert.equal(optionLikeHuman.code, 0, optionLikeHuman.stderr);
    assert.match(
      optionLikeHuman.stdout,
      new RegExp(optionLikeLabels[index]?.jobId ?? "unreachable", "u"),
    );
  }

  const unmatchedCli = await runCommand(
    ["job", "list", "--label", "unmatched", "--json"],
    installation.env,
  );
  assert.equal(unmatchedCli.code, 0, unmatchedCli.stderr);
  assert.deepEqual(
    (JSON.parse(unmatchedCli.stdout) as { readonly jobs: readonly unknown[] })
      .jobs,
    [],
  );
  const unmatchedHuman = await runCommand(
    ["job", "list", "--label", "unmatched"],
    installation.env,
  );
  assert.equal(unmatchedHuman.code, 0, unmatchedHuman.stderr);
  assert.doesNotMatch(unmatchedHuman.stdout, /^Job /mu);
  assert.match(unmatchedHuman.stdout, /Has more: false/u);
  assert.match(unmatchedHuman.stdout, /result is complete/u);
  for (const args of [
    ["job", "list", "--label", "", "--json"],
    ["job", "list", "--label", "x".repeat(257), "--json"],
    ["job", "list", "--label", "one", "--label", "two", "--json"],
  ]) {
    const invalid = await runCommand(args, installation.env);
    assert.equal(invalid.code, 2);
    const body = JSON.parse(invalid.stderr) as {
      readonly error: { readonly code: string; readonly nextAction: string };
    };
    assert.match(
      body.error.code,
      /PROTOCOL_REQUEST_INVALID|CLI_USAGE_INVALID/u,
    );
    assert.ok(body.error.nextAction.length > 0);
  }
});

test("Job list exposes Labels and latest Attempt artifact identities through protocol and real CLI", async (t) => {
  const configuration = cloneConfiguration();
  Object.assign(configuration.dispatcher, { capacity: 1 });
  const installation = await createInstallation(configuration);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const fixture = join(installation.root, "fixtures", "job-list.mjs");
  await mkdir(dirname(fixture), { recursive: true, mode: 0o700 });
  await writeFile(
    fixture,
    `
      import { rename, writeFile } from "node:fs/promises";
      if (process.argv[2] === "hold") {
        process.once("SIGTERM", () => process.exit(0));
        setInterval(() => undefined, 1_000);
      } else {
        process.stdout.write("stdout excluded from Job list");
        process.stderr.write("stderr excluded from Job list");
        await writeFile(process.env.OMQUEUE_RESULT_PATH + ".atomic", "result excluded from Job list");
        await rename(process.env.OMQUEUE_RESULT_PATH + ".atomic", process.env.OMQUEUE_RESULT_PATH);
      }
    `,
    { mode: 0o755 },
  );
  await chmod(fixture, 0o755);
  const applyFixture = async (mode: "hold" | "result") => {
    const definition = await requestQueueDefinitionApply(
      installation.env,
      definitionDocument({
        command: {
          executable: process.execPath,
          arguments: [fixture, mode],
          workingDirectory: installation.root,
        },
        retryPolicy: { maxAttempts: 1 },
      }),
    );
    await requestQueueDefinitionEnable(
      installation.env,
      definition.definitionId,
    );
    return definition;
  };
  const waitForListedState = async (jobId: string, state: string) => {
    for (let attempt = 0; attempt < 200; attempt += 1) {
      const row = (await requestQueueJobList(installation.env, 50)).jobs.find(
        (job) => job.jobId === jobId,
      );
      if (row?.state === state) return row;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.fail(`Job ${jobId} did not reach ${state}`);
  };

  const holdDefinition = await applyFixture("hold");
  const activeJob = await requestQueueTrigger(
    installation.env,
    holdDefinition.definitionId,
    "job-list-active",
    {},
    undefined,
    undefined,
    "Active Job",
  );
  const active = await waitForListedState(activeJob.jobId, "running");
  assert.equal(active.label, "Active Job");
  assert.equal(active.latestAttempt?.state, "running");
  assert.equal(active.latestAttempt?.attemptNumber, 1);
  assert.ok(active.latestAttempt?.stdoutArtifactId.length !== 0);
  assert.ok(active.latestAttempt?.stderrArtifactId.length !== 0);
  assert.equal("finishedAt" in (active.latestAttempt ?? {}), false);
  assert.equal("outcomeCode" in (active.latestAttempt ?? {}), false);
  assert.equal("resultArtifactId" in (active.latestAttempt ?? {}), false);

  const legacyUnlabeled = await requestQueueTrigger(
    installation.env,
    holdDefinition.definitionId,
    "job-list-unlabeled",
    { privateInput: "excluded" },
  );
  const suppliedUnnamed = await requestQueueTrigger(
    installation.env,
    holdDefinition.definitionId,
    "job-list-supplied-unnamed",
    {},
    undefined,
    undefined,
    "(unnamed)",
  );
  const waitingRows = await requestQueueJobList(
    installation.env,
    50,
    undefined,
    "queued",
  );
  const unlabeledRow = waitingRows.jobs.find(
    (job) => job.jobId === legacyUnlabeled.jobId,
  );
  const suppliedRow = waitingRows.jobs.find(
    (job) => job.jobId === suppliedUnnamed.jobId,
  );
  assert.equal(unlabeledRow?.latestAttempt, null);
  assert.equal("label" in (unlabeledRow ?? {}), false);
  assert.equal(suppliedRow?.label, "(unnamed)");
  assert.equal(suppliedRow.latestAttempt, null);

  const human = await runCommand(
    ["job", "list", "--state", "queued", "--limit", "50"],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /label=\(unnamed\)/u);
  assert.match(human.stdout, /label="\(unnamed\)"/u);
  assert.match(human.stdout, /Latest Attempt: none/u);

  await requestQueueJobCancel(installation.env, legacyUnlabeled.jobId);
  await requestQueueJobCancel(installation.env, suppliedUnnamed.jobId);
  await requestQueueJobCancel(installation.env, activeJob.jobId);
  const cancelled = await waitForListedState(activeJob.jobId, "cancelled");
  assert.equal(cancelled.latestAttempt?.state, "cancelled");
  assert.equal(cancelled.latestAttempt?.outcomeCode, "CANCELLATION_CONFIRMED");
  assert.ok(cancelled.latestAttempt?.finishedAt !== undefined);
  assert.equal("resultArtifactId" in (cancelled.latestAttempt ?? {}), false);

  const resultDefinition = await applyFixture("result");
  const resultJob = await requestQueueTrigger(
    installation.env,
    resultDefinition.definitionId,
    "job-list-result",
    {},
    undefined,
    undefined,
    "Result Job",
  );
  const succeeded = await waitForListedState(resultJob.jobId, "succeeded");
  assert.equal(succeeded.latestAttempt?.state, "succeeded");
  assert.equal(succeeded.latestAttempt?.outcomeCode, "COMMAND_SUCCEEDED");
  assert.ok(succeeded.latestAttempt?.finishedAt !== undefined);
  assert.ok(
    succeeded.latestAttempt?.resultArtifactId !== undefined &&
      succeeded.latestAttempt.resultArtifactId.length !== 0,
  );
  const structured = JSON.stringify(succeeded);
  for (const excluded of [
    "stdout excluded",
    "stderr excluded",
    "result excluded",
    "privateInput",
    "preview",
    "diagnostic",
    "sha256",
    "path",
    "attempts",
  ]) {
    assert.equal(structured.includes(excluded), false);
  }

  const json = await runCommand(
    ["job", "list", "--state", "succeeded", "--json"],
    installation.env,
  );
  assert.equal(json.code, 0, json.stderr);
  const jsonBody = JSON.parse(json.stdout) as {
    readonly jobs: readonly {
      readonly jobId: string;
      readonly label?: string;
      readonly latestAttempt: {
        readonly stdoutArtifactId: string;
        readonly stderrArtifactId: string;
        readonly resultArtifactId?: string;
      } | null;
    }[];
  };
  const jsonRow = jsonBody.jobs.find((job) => job.jobId === resultJob.jobId);
  assert.equal(jsonRow?.label, "Result Job");
  assert.equal(
    jsonRow?.latestAttempt?.resultArtifactId,
    succeeded.latestAttempt?.resultArtifactId,
  );
});

test("Job list answers the 117-Job serialized playback benchmark through protocol and real CLI", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const executable = join(installation.root, "fixtures", "hold-playback");
  await mkdir(dirname(executable), { recursive: true, mode: 0o700 });
  await writeFile(
    executable,
    "#!/bin/sh\ntrap 'exit 0' TERM INT\nwhile :; do sleep 1; done\n",
    { mode: 0o755 },
  );
  await chmod(executable, 0o755);
  const concurrencyKey = "omnews-tts-playback";
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable,
        arguments: [],
        workingDirectory: installation.root,
      },
      concurrencyKey,
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  const first = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "playback-benchmark-0",
    {},
  );
  let runningId: string | undefined;
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const running = await requestQueueJobList(
      installation.env,
      2,
      undefined,
      "running",
      concurrencyKey,
    );
    runningId = running.jobs[0]?.jobId;
    if (runningId !== undefined) break;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  assert.equal(runningId, first.jobId);

  const submitted = [first.jobId];
  for (let index = 1; index < 117; index += 1) {
    const job = await requestQueueTrigger(
      installation.env,
      definition.definitionId,
      `playback-benchmark-${index}`,
      {},
    );
    submitted.push(job.jobId);
  }

  const running = await requestQueueJobList(
    installation.env,
    200,
    undefined,
    "running",
    concurrencyKey,
  );
  assert.deepEqual(
    running.jobs.map((job) => job.jobId),
    [first.jobId],
  );
  const active = await requestQueueJobList(
    installation.env,
    200,
    undefined,
    "queued,running",
    concurrencyKey,
  );
  assert.equal(active.jobs.length, 117);
  assert.equal(active.jobs.filter((job) => job.state === "running").length, 1);
  assert.equal(active.jobs.filter((job) => job.state === "queued").length, 116);
  assert.deepEqual(
    new Set(active.jobs.map((job) => job.jobId)),
    new Set(submitted),
  );

  const runningCli = await runCommand(
    [
      "job",
      "list",
      "--state",
      "running",
      "--concurrency-key",
      concurrencyKey,
      "--json",
    ],
    installation.env,
  );
  assert.equal(runningCli.code, 0, runningCli.stderr);
  const runningCliBody = JSON.parse(runningCli.stdout) as {
    readonly jobs: readonly {
      readonly jobId: string;
      readonly state: string;
    }[];
  };
  assert.deepEqual(
    runningCliBody.jobs.map((job) => ({ jobId: job.jobId, state: job.state })),
    [{ jobId: first.jobId, state: "running" }],
  );

  const activeCli = await runCommand(
    [
      "job",
      "list",
      "--state",
      "queued,running",
      "--concurrency-key",
      concurrencyKey,
      "--limit",
      "200",
      "--json",
    ],
    installation.env,
  );
  assert.equal(activeCli.code, 0, activeCli.stderr);
  const activeCliBody = JSON.parse(activeCli.stdout) as {
    readonly jobs: readonly {
      readonly jobId: string;
      readonly state: string;
    }[];
  };
  assert.equal(activeCliBody.jobs.length, 117);
  assert.equal(
    activeCliBody.jobs.filter((job) => job.state === "running").length,
    1,
  );
  assert.equal(
    activeCliBody.jobs.filter((job) => job.state === "queued").length,
    116,
  );

  for (const job of active.jobs) {
    await requestQueueJobCancel(installation.env, job.jobId);
  }
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const remaining = await requestQueueJobList(
      installation.env,
      200,
      undefined,
      "queued,running,cancel_requested",
      concurrencyKey,
    );
    if (remaining.jobs.length === 0) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  assert.fail("playback benchmark Jobs did not finish Cancellation");
});

test("Job list keeps large captured Concurrency-key pages within the protocol frame", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const concurrencyKey = "k".repeat(300_000);
  const label = "é".repeat(128);
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({ concurrencyKey, retryPolicy: { maxAttempts: 1 } }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const submitted: string[] = [];
  for (let index = 0; index < 8; index += 1) {
    const job = await requestQueueTrigger(
      installation.env,
      definition.definitionId,
      `large-concurrency-key-${index}`,
      {},
      undefined,
      undefined,
      label,
    );
    submitted.push(job.jobId);
  }

  const traversed: string[] = [];
  let cursor: string | undefined;
  do {
    const page = await requestQueueJobList(
      installation.env,
      8,
      cursor,
      undefined,
      concurrencyKey,
      label,
    );
    traversed.push(...page.jobs.map((job) => job.jobId));
    if (page.hasMore) {
      assert.ok(page.jobs.length > 0 && page.jobs.length < 8);
      assert.ok(page.nextCursor !== undefined);
      assert.ok(page.nextCursor.length < 1_000);
      assert.equal(page.nextCursor.includes(label), false);
      assert.equal(page.nextAction.includes(concurrencyKey), false);
      assert.equal(page.nextAction.includes(label), false);
    }
    cursor = page.nextCursor;
  } while (cursor !== undefined);

  assert.equal(traversed.length, submitted.length);
  assert.deepEqual(new Set(traversed), new Set(submitted));
});

test("definition CLI supports apply, inspect, list, revisions, and export operations", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const definitionPath = join(installation.root, "definition.json");
  const createdPayload = definitionDocument();
  const duplicateDocument = JSON.stringify(createdPayload).replace(
    '"maxAttempts":3',
    '"maxAttempts":3,"maxAttempts":4',
  );
  const duplicatePath = join(installation.root, "definition-duplicate.json");
  await writeFile(duplicatePath, duplicateDocument, "utf8");
  const duplicateApply = await runCommand(
    ["definition", "apply", duplicatePath, "--json"],
    installation.env,
  );
  assert.equal(duplicateApply.code, 2, duplicateApply.stderr);
  const duplicateError = JSON.parse(duplicateApply.stderr) as {
    readonly error: { readonly code: string };
  };
  assert.equal(duplicateError.error.code, "DEFINITION_APPLY_INVALID");

  await writeFile(definitionPath, JSON.stringify(createdPayload), "utf8");
  const humanCreate = await runCommand(
    ["definition", "apply", definitionPath],
    installation.env,
  );
  assert.equal(humanCreate.code, 0, humanCreate.stderr);
  assert.match(humanCreate.stdout, /revision 1 created\./u);

  const created = await runCommand(
    ["definition", "apply", definitionPath, "--json"],
    installation.env,
  );
  assert.equal(created.code, 0, created.stderr);
  const createBody = JSON.parse(created.stdout) as {
    ok: boolean;
    operation: string;
    result: { definitionId: string; revision: number; changed: boolean };
  };
  assert.equal(createBody.ok, true);
  assert.equal(createBody.operation, "definition apply");
  const definitionId = createBody.result.definitionId;
  assert.equal(createBody.result.revision, 1);

  const updateBodyPayload = definitionDocument({
    definitionId,
    baseRevision: 1,
    concurrencyKey: "queue-identity",
  });
  await writeFile(definitionPath, JSON.stringify(updateBodyPayload), "utf8");
  const updated = await runCommand(
    ["definition", "apply", definitionPath, "--json"],
    installation.env,
  );
  assert.equal(updated.code, 0, updated.stderr);
  const updateBody = JSON.parse(updated.stdout) as {
    ok: boolean;
    operation: string;
    result: { definitionId: string; revision: number; changed: boolean };
  };
  assert.equal(updateBody.operation, "definition apply");
  assert.equal(updateBody.result.changed, true);
  assert.equal(updateBody.result.revision, 2);

  const secondBodyPayload = definitionDocument({ concurrencyKey: "second" });
  await writeFile(definitionPath, JSON.stringify(secondBodyPayload), "utf8");
  const secondCreate = await runCommand(
    ["definition", "apply", definitionPath, "--json"],
    installation.env,
  );
  assert.equal(secondCreate.code, 0, secondCreate.stderr);

  const inspect = await runCommand(
    ["definition", "inspect", definitionId, "--json"],
    installation.env,
  );
  assert.equal(inspect.code, 0, inspect.stderr);
  const inspectBody = JSON.parse(inspect.stdout) as {
    ok: boolean;
    operation: string;
    definition: { definitionId: string; revision: number };
  };
  assert.equal(inspectBody.operation, "definition inspect");
  assert.equal(inspectBody.definition.definitionId, definitionId);

  const list = await runCommand(
    ["definition", "list", "--limit", "1", "--json"],
    installation.env,
  );
  assert.equal(list.code, 0, list.stderr);
  const listBody = JSON.parse(list.stdout) as {
    ok: boolean;
    operation: string;
    definitions: ReadonlyArray<{ definitionId: string }>;
    hasMore: boolean;
  };
  assert.equal(listBody.operation, "definition list");
  assert.ok(listBody.definitions.length > 0);
  assert.equal(listBody.hasMore, true);
  const firstDefinition = listBody.definitions[0];
  assert.ok(firstDefinition !== undefined);
  assert.equal(typeof firstDefinition.definitionId, "string");

  const nextCursor = (listBody as { nextCursor?: string }).nextCursor;
  assert.equal(typeof nextCursor, "string");
  assert.ok(nextCursor !== undefined);
  const nextList = await runCommand(
    ["definition", "list", "--limit", "1", "--cursor", nextCursor, "--json"],
    installation.env,
  );
  assert.equal(nextList.code, 0, nextList.stderr);
  const nextListBody = JSON.parse(nextList.stdout) as {
    ok: boolean;
    operation: string;
    definitions: ReadonlyArray<{ definitionId: string }>;
  };
  assert.equal(nextListBody.operation, "definition list");

  const revisions = await runCommand(
    ["definition", "revisions", definitionId, "--limit", "2", "--json"],
    installation.env,
  );
  assert.equal(revisions.code, 0, revisions.stderr);
  const revisionsBody = JSON.parse(revisions.stdout) as {
    ok: boolean;
    operation: string;
    definitionId: string;
    revisions: ReadonlyArray<{ revision: number }>;
  };
  assert.equal(revisionsBody.operation, "definition revisions");
  assert.equal(revisionsBody.definitionId, definitionId);
  assert.equal(revisionsBody.revisions.length, 2);

  const exported = await runCommand(
    ["definition", "export", definitionId, "--json"],
    installation.env,
  );
  assert.equal(exported.code, 0, exported.stderr);
  const exportBody = JSON.parse(exported.stdout) as {
    ok: boolean;
    operation: string;
    definition: { definitionId: string; revision: number };
  };
  assert.equal(exportBody.operation, "definition export");
  assert.equal(exportBody.definition.definitionId, definitionId);
  assert.equal(exportBody.definition.revision, 2);
});

test("definition readiness paginates diagnostics and stale cursors reject after host changes", async (t) => {
  const configuration = cloneConfiguration();
  const installation = await createInstallation(configuration);
  let daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const missingExecutable = join(installation.root, "fixtures", "missing-tool");
  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: missingExecutable,
        arguments: ["hello"],
        workingDirectory: "@workspace/work",
      },
      resourceLimits: {
        triggerInputBytes: 512,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 2048,
      },
    }),
  );
  assert.equal(created.status, "disabled");

  await stopDaemon(daemon);
  Object.assign(
    configuration as { resources: HostConfiguration["resources"] },
    {
      resources: {
        triggerInputBytes: 256,
        attemptOutputBytes: 512,
        resultArtifactBytes: 1024,
      },
    },
  );
  const hostDocument = join(installation.root, "host.json");
  await writeFile(hostDocument, JSON.stringify(configuration), "utf8");
  const hostDrift = await runCommand(
    ["config", "apply", hostDocument, "--json"],
    installation.env,
  );
  assert.equal(hostDrift.code, 0, hostDrift.stderr);
  daemon = startDaemon(installation);
  await waitForSocket(installation.socketPath, daemon);

  const firstPage = await requestQueueDefinitionReadiness(
    installation.env,
    created.definitionId,
    undefined,
    2,
  );
  assert.equal(firstPage.ready, false);
  assert.equal(firstPage.status, "disabled");
  assert.equal(firstPage.findings.length, 2);
  assert.equal(firstPage.hasMore, true);
  assert.equal(typeof firstPage.nextCursor, "string");
  assert.match(firstPage.nextAction, /definition readiness/u);

  const cliReadiness = await runCommand(
    [
      "definition",
      "readiness",
      created.definitionId,
      String(firstPage.revision),
      "--limit",
      "2",
      "--json",
    ],
    installation.env,
  );
  assert.equal(cliReadiness.code, 0, cliReadiness.stderr);
  const cliReadinessBody = JSON.parse(cliReadiness.stdout) as {
    ok: boolean;
    operation: string;
    hasMore: boolean;
    nextCursor?: string;
  };
  assert.equal(cliReadinessBody.ok, true);
  assert.equal(cliReadinessBody.operation, "definition readiness");
  assert.equal(cliReadinessBody.hasMore, true);
  assert.equal(typeof cliReadinessBody.nextCursor, "string");

  await writeExecutable(missingExecutable);
  await assert.rejects(
    requestQueueDefinitionReadiness(
      installation.env,
      created.definitionId,
      firstPage.revision,
      2,
      firstPage.nextCursor,
    ),
    (error: unknown) => {
      if (
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "PROTOCOL_CURSOR_STALE"
      ) {
        return true;
      }
      return false;
    },
  );

  const findings: string[] = [];
  let page = await requestQueueDefinitionReadiness(
    installation.env,
    created.definitionId,
    firstPage.revision,
    2,
  );
  for (;;) {
    findings.push(...page.findings.map((finding) => finding.code));
    if (!page.hasMore || page.nextCursor === undefined) break;
    page = await requestQueueDefinitionReadiness(
      installation.env,
      created.definitionId,
      firstPage.revision,
      2,
      page.nextCursor,
    );
  }
  assert.deepEqual(findings.sort(), [
    "DEFINITION_LIMIT_EXCEEDS_HOST",
    "DEFINITION_LIMIT_EXCEEDS_HOST",
    "DEFINITION_LIMIT_EXCEEDS_HOST",
    "DEFINITION_PATH_ROOT_MISSING",
  ]);
  const durable = await requestQueueDefinitionInspect(
    installation.env,
    created.definitionId,
  );
  assert.equal(durable.status, "disabled");
  assert.equal(durable.currentRevision, 1);
});

test("Definition applies never raise loaded Host configuration ceilings", async (t) => {
  const configuration = cloneConfiguration();
  Object.assign(
    configuration as { resources: HostConfiguration["resources"] },
    {
      resources: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
    },
  );
  const installation = await createInstallation(configuration);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  await assert.rejects(
    requestQueueDefinitionApply(
      installation.env,
      definitionDocument({
        resourceLimits: {
          triggerInputBytes: 1025,
          attemptOutputBytes: 2048,
          resultArtifactBytes: 4096,
        },
      }),
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_NOT_READY" &&
      error.diagnostic.readiness?.findings.some(
        (finding) => finding.code === "DEFINITION_LIMIT_EXCEEDS_HOST",
      ) === true,
  );
  assert.deepEqual(inspectDefinitionCounts(installation.databasePath), {
    definitions: 0,
    revisions: 0,
    events: 0,
  });

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  await assert.rejects(
    requestQueueDefinitionApply(
      installation.env,
      definitionDocument({
        definitionId: created.definitionId,
        baseRevision: 1,
        resourceLimits: {
          triggerInputBytes: 1024,
          attemptOutputBytes: 2049,
          resultArtifactBytes: 4096,
        },
      }),
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_NOT_READY",
  );
  assert.deepEqual(
    inspectDefinitionPersistence(
      installation.databasePath,
      created.definitionId,
    ),
    {
      definitions: 1,
      revisions: 1,
      events: 1,
      currentRevision: 1,
      status: "disabled",
      definitionEventRevisions: [1],
      definitionEventCodes: ["DEFINITION_APPLIED"],
      jobs: 0,
    },
  );
});

test("readiness rejects missing working directories and keeps pages within 64 KiB", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const missingWorkingDirectory = join(
    installation.root,
    "missing-working-directory",
  );
  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: "/bin/sh",
        arguments: [],
        workingDirectory: missingWorkingDirectory,
      },
    }),
  );
  const readiness = await requestQueueDefinitionReadiness(
    installation.env,
    created.definitionId,
  );
  assert.equal(readiness.ready, false);
  assert.deepEqual(
    readiness.findings.map((finding) => finding.code),
    ["DEFINITION_WORKING_DIRECTORY_MISSING"],
  );
  await assert.rejects(
    requestQueueDefinitionEnable(installation.env, created.definitionId),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_NOT_READY",
  );

  const oversizedPath = `/${"a".repeat(70_000)}`;
  const oversized = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: oversizedPath,
        arguments: [],
        workingDirectory: "/tmp",
      },
    }),
  );
  const bounded = await requestQueueDefinitionReadiness(
    installation.env,
    oversized.definitionId,
  );
  assert.equal(bounded.ready, false);
  assert.deepEqual(
    bounded.findings.map((finding) => finding.code),
    ["DEFINITION_PATH_EVIDENCE_TOO_LARGE"],
  );
  assert.ok(Buffer.byteLength(JSON.stringify(bounded), "utf8") <= 64 * 1024);
  await assert.rejects(
    requestQueueDefinitionEnable(installation.env, oversized.definitionId),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "DEFINITION_NOT_READY" &&
      error.diagnostic.readiness !== undefined &&
      Buffer.byteLength(JSON.stringify(error.diagnostic.readiness), "utf8") <=
        64 * 1024,
  );
});

test("definition enable requires readiness and preserves disabled durable state", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const missingExecutable = join(
    installation.root,
    "fixtures",
    "still-missing",
  );
  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: missingExecutable,
        arguments: ["hello"],
        workingDirectory: "/tmp",
      },
    }),
  );
  assert.equal(created.status, "disabled");

  const enabled = await runCommand(
    ["definition", "enable", created.definitionId, "--json"],
    installation.env,
  );
  assert.equal(enabled.code, 2);
  const error = JSON.parse(enabled.stderr) as {
    ok: boolean;
    error: {
      code: string;
      readiness: {
        ready: boolean;
        status: string;
        revision: number;
        findings: ReadonlyArray<{ code: string }>;
      };
    };
  };
  assert.equal(error.ok, false);
  assert.equal(error.error.code, "DEFINITION_NOT_READY");
  assert.equal(error.error.readiness.ready, false);
  assert.equal(error.error.readiness.status, "disabled");
  assert.equal(error.error.readiness.revision, 1);
  assert.deepEqual(
    error.error.readiness.findings.map((finding) => finding.code),
    ["DEFINITION_EXECUTABLE_MISSING"],
  );
  assert.deepEqual(
    inspectDefinitionPersistence(
      installation.databasePath,
      created.definitionId,
    ),
    {
      definitions: 1,
      revisions: 1,
      events: 1,
      currentRevision: 1,
      status: "disabled",
      definitionEventRevisions: [1],
      definitionEventCodes: ["DEFINITION_APPLIED"],
      jobs: 0,
    },
  );
});

test("enabled Definition updates roll back atomically when the candidate revision is unready", async (t) => {
  const configuration = cloneConfiguration();
  Object.assign(
    configuration as { resources: HostConfiguration["resources"] },
    {
      resources: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 2048,
      },
    },
  );
  const installation = await createInstallation(configuration);
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const executable = join(installation.root, "fixtures", "ready-tool");
  await writeExecutable(executable);
  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable,
        arguments: ["hello"],
        workingDirectory: "/tmp",
      },
      resourceLimits: {
        triggerInputBytes: 512,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
    }),
  );
  const enabled = await requestQueueDefinitionEnable(
    installation.env,
    created.definitionId,
  );
  assert.equal(enabled.changed, true);
  assert.equal(enabled.status, "enabled");
  assert.deepEqual(
    inspectDefinitionPersistence(
      installation.databasePath,
      created.definitionId,
    ),
    {
      definitions: 1,
      revisions: 1,
      events: 2,
      currentRevision: 1,
      status: "enabled",
      definitionEventRevisions: [1, 1],
      definitionEventCodes: ["DEFINITION_APPLIED", "DEFINITION_ENABLED"],
      jobs: 0,
    },
  );

  await assert.rejects(
    requestQueueDefinitionApply(
      installation.env,
      definitionDocument({
        definitionId: created.definitionId,
        baseRevision: 1,
        command: {
          executable,
          arguments: ["hello"],
          workingDirectory: "/tmp",
        },
        resourceLimits: {
          triggerInputBytes: 512,
          attemptOutputBytes: 2048,
          resultArtifactBytes: 1024,
        },
      }),
    ),
    (error: unknown) => {
      if (
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "DEFINITION_NOT_READY"
      ) {
        return true;
      }
      return false;
    },
  );
  assert.deepEqual(
    inspectDefinitionPersistence(
      installation.databasePath,
      created.definitionId,
    ),
    {
      definitions: 1,
      revisions: 1,
      events: 2,
      currentRevision: 1,
      status: "enabled",
      definitionEventRevisions: [1, 1],
      definitionEventCodes: ["DEFINITION_APPLIED", "DEFINITION_ENABLED"],
      jobs: 0,
    },
  );
  const latest = await requestQueueDefinitionExport(
    installation.env,
    created.definitionId,
  );
  assert.equal(latest.revision, 1);
  assert.equal(latest.definition.resourceLimits.attemptOutputBytes, 1024);
});

test("path-root parent components and symlink targets remain valid, and later drift is reported through readiness", async (t) => {
  const configuration = cloneConfiguration();
  (configuration.pathRoots as Record<string, string>).workspace = join(
    process.cwd(),
    "placeholder",
  );
  const installation = await createInstallation(configuration);
  const realRoot = join(installation.root, "real-root");
  const nestedRoot = join(realRoot, "nested");
  const workdir = join(realRoot, "workdir");
  const executable = join(realRoot, "escaped-bin", "tool");
  await mkdir(nestedRoot, { recursive: true, mode: 0o700 });
  await mkdir(workdir, { recursive: true, mode: 0o700 });
  await writeExecutable(executable);
  await rm(join(installation.root, "portable-root"), { force: true });
  await symlink(nestedRoot, join(installation.root, "portable-root"));
  (configuration.pathRoots as Record<string, string>).workspace = join(
    installation.root,
    "portable-root",
  );
  const document = join(installation.root, "host.json");
  await writeFile(document, JSON.stringify(configuration), "utf8");
  const reapplied = await runCommand(
    ["config", "apply", document, "--json"],
    installation.env,
  );
  assert.equal(reapplied.code, 0, reapplied.stderr);

  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: "@workspace/../escaped-bin/tool",
        arguments: ["hello"],
        workingDirectory: "@workspace/../workdir",
      },
    }),
  );
  const enableResult = await runCommand(
    ["definition", "enable", created.definitionId, "--json"],
    installation.env,
  );
  assert.equal(enableResult.code, 0, enableResult.stderr);
  const enableBody = JSON.parse(enableResult.stdout) as {
    ok: boolean;
    operation: string;
    result: { changed: boolean; status: string };
  };
  assert.equal(enableBody.ok, true);
  assert.equal(enableBody.operation, "definition enable");
  assert.equal(enableBody.result.changed, true);
  assert.equal(enableBody.result.status, "enabled");

  await rm(executable);
  const readiness = await requestQueueDefinitionReadiness(
    installation.env,
    created.definitionId,
  );
  assert.equal(readiness.ready, false);
  assert.equal(readiness.status, "enabled");
  assert.deepEqual(
    readiness.findings.map((finding) => finding.code),
    ["DEFINITION_EXECUTABLE_MISSING"],
  );
  const inspected = await requestQueueDefinitionInspect(
    installation.env,
    created.definitionId,
  );
  assert.equal(inspected.status, "enabled");
  assert.equal(inspected.currentRevision, 1);
});

test("manual Trigger is concurrent-idempotent and snapshots input plus Definition revision through protocol and CLI", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: {
          task: { type: "string" },
          options: {
            type: "object",
            properties: {
              first: { type: "integer" },
              second: { type: "integer" },
            },
            required: ["first", "second"],
            additionalProperties: false,
          },
        },
        required: ["task", "options"],
        additionalProperties: false,
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);

  const concurrent = await Promise.all(
    Array.from({ length: 24 }, (_, index) =>
      requestQueueTrigger(
        installation.env,
        created.definitionId,
        "concurrent-manual-trigger",
        index % 2 === 0
          ? { options: { second: 2, first: 1 }, task: "build" }
          : { task: "build", options: { first: 1, second: 2 } },
      ),
    ),
  );
  assert.equal(new Set(concurrent.map((job) => job.jobId)).size, 1);
  const original = concurrent[0];
  assert.ok(original !== undefined);
  assert.equal(original.state, "queued");
  assert.equal(original.definitionRevision, 1);
  assert.equal(
    original.triggerInputBytes,
    Buffer.byteLength(
      '{"options":{"first":1,"second":2},"task":"build"}',
      "utf8",
    ),
  );
  assert.match(original.triggerInputSha256, /^[0-9a-f]{64}$/u);
  assert.match(original.definitionSnapshotSha256, /^[0-9a-f]{64}$/u);

  const updated = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      definitionId: created.definitionId,
      baseRevision: 1,
      command: {
        executable: "echo",
        arguments: ["revision-2"],
        workingDirectory: "/tmp",
      },
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
      },
    }),
  );
  assert.equal(updated.revision, 2);
  const replay = await requestQueueTrigger(
    installation.env,
    created.definitionId,
    "concurrent-manual-trigger",
    { task: "build", options: { second: 2, first: 1 } },
  );
  assert.equal(replay.jobId, original.jobId);
  assert.equal(replay.definitionRevision, original.definitionRevision);
  assert.equal(replay.triggerInputSha256, original.triggerInputSha256);
  assert.equal(
    replay.definitionSnapshotSha256,
    original.definitionSnapshotSha256,
  );

  for (const malformedKey of ["\ud800", "\ud801"]) {
    await assert.rejects(
      requestQueueTrigger(
        installation.env,
        created.definitionId,
        malformedKey,
        { task: "build", options: { first: 1, second: 2 } },
      ),
      (error: unknown) =>
        isQueueDiagnosticError(error) &&
        error.diagnostic.code === "TRIGGER_IDEMPOTENCY_KEY_INVALID",
    );
  }

  const conflictRequest = {
    protocolVersion: 1,
    operation: "trigger",
    definitionId: "",
    idempotencyKey: "concurrent-manual-trigger",
    input: { task: "build", options: { first: 1, second: 2 } },
  };
  const conflictOverhead = Buffer.byteLength(
    JSON.stringify(conflictRequest),
    "utf8",
  );
  const largeConflictingDefinitionId = "x".repeat(
    PROTOCOL_FRAME_BYTES - conflictOverhead,
  );
  const conflictFrame = Buffer.from(
    `${JSON.stringify({
      ...conflictRequest,
      definitionId: largeConflictingDefinitionId,
    })}\n`,
  );
  assert.equal(conflictFrame.length, PROTOCOL_FRAME_BYTES + 1);
  const conflictResponse = await exchangeProtocolFrame(
    installation.socketPath,
    conflictFrame,
  );
  assert.ok(conflictResponse.length <= PROTOCOL_FRAME_BYTES + 1);
  assert.equal(
    (
      JSON.parse(conflictResponse.toString("utf8")) as {
        readonly error: { readonly code: string };
      }
    ).error.code,
    "IDEMPOTENCY_CONFLICT",
  );

  const current = await requestQueueTrigger(
    installation.env,
    created.definitionId,
    "new-manual-trigger",
    { current: true },
  );
  assert.equal(current.definitionRevision, 2);
  assert.notEqual(
    current.definitionSnapshotSha256,
    original.definitionSnapshotSha256,
  );
  await assert.rejects(
    requestQueueTrigger(
      installation.env,
      created.definitionId,
      "concurrent-manual-trigger",
      { task: "different", options: { first: 1, second: 2 } },
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "IDEMPOTENCY_CONFLICT" &&
      error.diagnostic.evidence.originalJobId === original.jobId,
  );

  const inputPath = join(installation.root, "trigger-input.json");
  await writeFile(inputPath, '{"cli":true,"ordered":{"z":2,"a":1}}', "utf8");
  const label = '(unnamed)\n"quoted"\u202e';
  const cliJson = await runCommand(
    [
      "trigger",
      created.definitionId,
      inputPath,
      "--idempotency-key",
      "cli-manual-trigger",
      "--label",
      label,
      "--json",
    ],
    installation.env,
  );
  assert.equal(cliJson.code, 0, cliJson.stderr);
  const cliBody = JSON.parse(cliJson.stdout) as {
    readonly ok: boolean;
    readonly operation: string;
    readonly job: {
      readonly jobId: string;
      readonly state: string;
      readonly label: string;
    };
  };
  assert.equal(cliBody.ok, true);
  assert.equal(cliBody.operation, "trigger");
  assert.equal(cliBody.job.state, "queued");
  assert.equal(cliBody.job.label, label);
  assert.equal(
    (await requestQueueJobInspect(installation.env, cliBody.job.jobId)).job
      .label,
    label,
  );
  const cliHuman = await runCommand(
    [
      "trigger",
      created.definitionId,
      inputPath,
      "--idempotency-key",
      "cli-manual-trigger",
      "--label",
      label,
    ],
    installation.env,
  );
  assert.equal(cliHuman.code, 0, cliHuman.stderr);
  assert.match(cliHuman.stdout, new RegExp(cliBody.job.jobId, "u"));
  assert.match(cliHuman.stdout, / (queued|running|succeeded|failed) /u);
  assert.match(cliHuman.stdout, /Label: "\(unnamed\)\\n\\"quoted\\"\\u202e"/u);
  const inspectedHuman = await runCommand(
    ["job", "inspect", cliBody.job.jobId],
    installation.env,
  );
  assert.equal(inspectedHuman.code, 0, inspectedHuman.stderr);
  assert.match(
    inspectedHuman.stdout,
    /  Label: "\(unnamed\)\\n\\"quoted\\"\\u202e"/u,
  );
  const globalFlagLabelJobIds: string[] = [];
  for (const [index, globalFlagLabel] of ["--json", "--help"].entries()) {
    const globalFlagLabelResult = await runCommand(
      [
        "trigger",
        created.definitionId,
        inputPath,
        "--idempotency-key",
        `cli-global-flag-label-${index}`,
        "--label",
        globalFlagLabel,
        "--json",
      ],
      installation.env,
    );
    assert.equal(globalFlagLabelResult.code, 0, globalFlagLabelResult.stderr);
    const globalFlagLabelBody = JSON.parse(globalFlagLabelResult.stdout) as {
      readonly job: { readonly jobId: string; readonly label: string };
    };
    assert.equal(globalFlagLabelBody.job.label, globalFlagLabel);
    globalFlagLabelJobIds.push(globalFlagLabelBody.job.jobId);
  }
  await assert.rejects(
    requestQueueTrigger(
      installation.env,
      created.definitionId,
      "cli-manual-trigger",
      { cli: true, ordered: { a: 1, z: 2 } },
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "IDEMPOTENCY_CONFLICT" &&
      error.diagnostic.evidence.originalJobId === cliBody.job.jobId,
  );

  const invalidLabelCounts = (): {
    readonly jobs: number;
    readonly events: number;
  } => {
    // The daemon may be claiming the just-triggered Job; wait out its write.
    const database = new DatabaseSync(installation.databasePath, {
      readOnly: true,
      timeout: 5_000,
    });
    try {
      return {
        jobs: (
          database.prepare("SELECT count(*) AS count FROM jobs").get() as {
            readonly count: number;
          }
        ).count,
        events: (
          database
            .prepare(
              "SELECT count(*) AS count FROM queue_events WHERE event_code = 'JOB_QUEUED'",
            )
            .get() as { readonly count: number }
        ).count,
      };
    } finally {
      database.close();
    }
  };
  const countsBeforeInvalidLabels = invalidLabelCounts();
  for (const [index, invalidLabel] of [
    null,
    "",
    " \t\n",
    "\u0085",
    "\uFEFF",
    "contains\0null",
    "\ud800",
    "é".repeat(129),
  ].entries()) {
    const response = JSON.parse(
      (
        await exchangeProtocolFrame(
          installation.socketPath,
          Buffer.from(
            `${JSON.stringify({
              protocolVersion: 1,
              operation: "trigger",
              definitionId: created.definitionId,
              idempotencyKey: `invalid-label-${index}`,
              input: {},
              label: invalidLabel,
            })}\n`,
          ),
        )
      ).toString("utf8"),
    ) as {
      readonly ok: boolean;
      readonly error: {
        readonly code: string;
        readonly evidence: { readonly path: string };
      };
    };
    assert.equal(response.ok, false);
    assert.equal(response.error.code, "TRIGGER_LABEL_INVALID");
    assert.equal(response.error.evidence.path, "/label");
  }
  assert.deepEqual(invalidLabelCounts(), countsBeforeInvalidLabels);

  const duplicateInputPath = join(installation.root, "duplicate-trigger.json");
  await writeFile(duplicateInputPath, '{"value":1,"value":2}', "utf8");
  const duplicateInput = await runCommand(
    [
      "trigger",
      created.definitionId,
      duplicateInputPath,
      "--idempotency-key",
      "duplicate-input-trigger",
      "--json",
    ],
    installation.env,
  );
  assert.equal(duplicateInput.code, 2);
  assert.equal(
    (
      JSON.parse(duplicateInput.stderr) as {
        readonly error: { readonly code: string };
      }
    ).error.code,
    "TRIGGER_INPUT_MALFORMED",
  );

  const largeDefinition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "string",
        description: "s".repeat(900_000),
      },
      resourceLimits: {
        triggerInputBytes: 1_000_000,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    largeDefinition.definitionId,
  );
  const largeJob = await requestQueueTrigger(
    installation.env,
    largeDefinition.definitionId,
    "large-compact-response",
    "i".repeat(900_000),
  );
  assert.equal(largeJob.triggerInputBytes, 900_002);
  assert.ok(Buffer.byteLength(JSON.stringify(largeJob), "utf8") < 2048);

  await Promise.all(
    [
      original.jobId,
      current.jobId,
      cliBody.job.jobId,
      ...globalFlagLabelJobIds,
      largeJob.jobId,
    ].map((jobId) => waitForJobTerminal(installation.env, jobId)),
  );

  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const count = (table: string): number =>
      (
        database.prepare(`SELECT count(*) AS count FROM ${table}`).get() as {
          readonly count: number;
        }
      ).count;
    assert.equal(count("jobs"), 6);
    assert.equal(count("trigger_idempotency_bindings"), 6);
    assert.equal(
      (
        database
          .prepare(
            "SELECT count(*) AS count FROM queue_events WHERE event_code = 'JOB_QUEUED'",
          )
          .get() as { readonly count: number }
      ).count,
      6,
    );
  } finally {
    database.close();
  }
});

test("Trigger schema failures paginate every path and reject stale or mismatched cursors without effects", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const required = Array.from({ length: 225 }, (_, index) => `field-${index}`);
  const properties = Object.fromEntries(
    required.map((field) => [field, { type: "string" }]),
  );
  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties,
        required,
        additionalProperties: false,
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);

  const readValidationError = async (
    input: unknown,
    cursor?: string,
    label?: string,
  ) => {
    try {
      await requestQueueTrigger(
        installation.env,
        created.definitionId,
        "invalid-paginated-trigger",
        input,
        7,
        cursor,
        label,
      );
      assert.fail("invalid Trigger unexpectedly created a Job");
    } catch (error) {
      assert.ok(isQueueDiagnosticError(error));
      return error.diagnostic;
    }
  };

  const capped = await (async () => {
    try {
      await requestQueueTrigger(
        installation.env,
        created.definitionId,
        "invalid-capped-trigger",
        {},
        999,
      );
      assert.fail("invalid Trigger unexpectedly created a Job");
    } catch (error) {
      assert.ok(isQueueDiagnosticError(error));
      return error.diagnostic;
    }
  })();
  assert.equal(capped.code, "TRIGGER_INPUT_INVALID");
  assert.ok((capped.validation?.findings.length ?? 0) <= 200);
  assert.ok((capped.validation?.findings.length ?? 0) > 7);
  assert.equal(capped.validation?.hasMore, true);
  assert.match(capped.validation?.nextAction ?? "", /limit=200/u);

  const first = await readValidationError({});
  assert.equal(first.code, "TRIGGER_INPUT_INVALID");
  assert.ok(first.validation !== undefined);
  assert.equal(first.validation.findings.length, 7);
  assert.equal(first.validation.hasMore, true);
  assert.ok(first.validation.nextCursor !== undefined);
  assert.ok(
    Buffer.byteLength(JSON.stringify(first.validation), "utf8") <= 64 * 1024,
  );
  const firstCursor = first.validation.nextCursor;

  const cliInputPath = join(installation.root, "invalid-trigger.json");
  await writeFile(cliInputPath, "{}", "utf8");
  const cliError = await runCommand(
    [
      "trigger",
      created.definitionId,
      cliInputPath,
      "--idempotency-key",
      "invalid-paginated-trigger",
      "--limit",
      "7",
      "--json",
    ],
    installation.env,
  );
  assert.equal(cliError.code, 2);
  const cliErrorBody = JSON.parse(cliError.stderr) as {
    readonly error: {
      readonly code: string;
      readonly validation: { readonly findings: readonly unknown[] };
    };
  };
  assert.equal(cliErrorBody.error.code, "TRIGGER_INPUT_INVALID");
  assert.equal(cliErrorBody.error.validation.findings.length, 7);
  const cliContinuation = await runCommand(
    [
      "trigger",
      created.definitionId,
      cliInputPath,
      "--idempotency-key",
      "invalid-paginated-trigger",
      "--limit",
      "7",
      "--cursor",
      firstCursor,
      "--json",
    ],
    installation.env,
  );
  assert.equal(cliContinuation.code, 2);
  const cliContinuationBody = JSON.parse(cliContinuation.stderr) as {
    readonly error: {
      readonly code: string;
      readonly validation: { readonly findings: readonly unknown[] };
    };
  };
  assert.equal(cliContinuationBody.error.code, "TRIGGER_INPUT_INVALID");
  assert.equal(cliContinuationBody.error.validation.findings.length, 7);

  const observedPaths: string[] = [];
  let diagnostic = first;
  for (;;) {
    const validation = diagnostic.validation;
    assert.ok(validation !== undefined);
    observedPaths.push(
      ...validation.findings.map((finding) => String(finding.evidence.path)),
    );
    if (!validation.hasMore || validation.nextCursor === undefined) break;
    diagnostic = await readValidationError({}, validation.nextCursor);
    assert.equal(diagnostic.code, "TRIGGER_INPUT_INVALID");
  }
  assert.deepEqual(
    [...observedPaths].sort(),
    required.map((field) => `/${field}`).sort(),
  );

  const mismatch = await readValidationError({ changed: true }, firstCursor);
  assert.equal(mismatch.code, "PROTOCOL_CURSOR_MISMATCH");

  const labeledFirst = await readValidationError({}, undefined, "first Label");
  assert.ok(labeledFirst.validation?.nextCursor !== undefined);
  const labelMismatch = await readValidationError(
    {},
    labeledFirst.validation.nextCursor,
    "second Label",
  );
  assert.equal(labelMismatch.code, "PROTOCOL_CURSOR_MISMATCH");
  const labeledContinuation = await readValidationError(
    {},
    labeledFirst.validation.nextCursor,
    "first Label",
  );
  assert.equal(labeledContinuation.code, "TRIGGER_INPUT_INVALID");

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      definitionId: created.definitionId,
      baseRevision: 1,
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
      },
    }),
  );
  const stale = await readValidationError({}, firstCursor);
  assert.equal(stale.code, "PROTOCOL_CURSOR_STALE");

  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    for (const table of ["jobs", "trigger_idempotency_bindings"] as const) {
      const row = database
        .prepare(`SELECT count(*) AS count FROM ${table}`)
        .get() as { readonly count: number };
      assert.equal(row.count, 0);
    }
  } finally {
    database.close();
  }
});

test("ordinary protocol reads a near-limit fragmented request while an independent status remains responsive", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date("2026-08-08T12:00:00.000Z"));
  const controller = new AbortController();
  let readyResolve!: () => void;
  const ready = new Promise<void>((resolve) => (readyResolve = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: readyResolve,
  });
  let fragmentedSocket: ReturnType<typeof connect> | undefined;
  t.after(async () => {
    fragmentedSocket?.destroy();
    controller.abort();
    await daemon;
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await ready;
  await waitForInProcessSocket(installation.socketPath);

  const frame = protocolFrameWithBodyBytes(
    {
      protocolVersion: 1,
      requestId: "near-limit-status",
      operation: "status",
    },
    PROTOCOL_FRAME_BYTES - 1_024,
  );
  const unfragmented = await exchangeProtocolFrame(
    installation.socketPath,
    frame,
  );
  const fragments = splitFrame(frame, 512);
  fragmentedSocket = connect(installation.socketPath);
  const fragmentedResponse = new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = [];
    let receivedBytes = 0;
    fragmentedSocket?.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
      receivedBytes += chunk.length;
    });
    fragmentedSocket?.once("error", reject);
    fragmentedSocket?.once("close", () =>
      resolve(Buffer.concat(chunks, receivedBytes)),
    );
  });
  if (fragmentedSocket.connecting) {
    await new Promise<void>((resolve, reject) => {
      fragmentedSocket?.once("connect", resolve);
      fragmentedSocket?.once("error", reject);
    });
  }

  for (const fragment of fragments.slice(0, -1)) {
    await writeSocketFragment(fragmentedSocket, fragment);
  }
  let fragmentedSettled = false;
  void fragmentedResponse.then(
    () => {
      fragmentedSettled = true;
    },
    () => {
      fragmentedSettled = true;
    },
  );

  const independentStatus = await requestQueueStatus(installation.env);
  assert.equal(independentStatus.queue.state, "ready");
  assert.equal(
    fragmentedSettled,
    false,
    "fragmented request completed before its final fragment and write-side EOF",
  );

  const finalFragment = fragments.at(-1);
  assert.ok(finalFragment);
  fragmentedSocket.end(finalFragment);
  const fragmented = await fragmentedResponse;
  assert.deepEqual(
    JSON.parse(fragmented.toString("utf8")),
    JSON.parse(unfragmented.toString("utf8")),
  );
});

test("ordinary protocol dispatch waits for the client write-side EOF", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  let pending: ReturnType<typeof connect> | undefined;
  t.after(async () => {
    pending?.destroy();
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  pending = connect(installation.socketPath);
  if (pending.connecting) {
    await new Promise<void>((resolve, reject) => {
      pending.once("connect", () => resolve());
      pending.once("error", reject);
    });
  }
  let receivedResponse = false;
  pending.on("data", () => (receivedResponse = true));
  await new Promise<void>((resolve, reject) => {
    pending.write(
      `${JSON.stringify({ protocolVersion: 1, operation: "status" })}\n`,
      (error) => (error ? reject(error) : resolve()),
    );
  });

  const completedStatus = await runCommand(
    ["status", "--json"],
    installation.env,
  );

  assert.equal(completedStatus.code, 0, completedStatus.stderr);
  assert.equal(receivedResponse, false);
  await stopDaemon(daemon);
});

test("ordinary protocol connection rejects an extra request before status dispatch", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const first = JSON.stringify({
    protocolVersion: 1,
    requestId: "first",
    operation: "status",
  });
  const second = JSON.stringify({
    protocolVersion: 1,
    requestId: "second",
    operation: "status",
  });

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.from(`${first}\n${second}\n`),
  );

  assert.equal(raw.subarray(0, -1).includes(0x0a), false);
  const response = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    requestId?: string;
    error: { code: string; nextAction: string };
    result?: unknown;
  };
  assert.equal(response.ok, false);
  assert.equal(response.requestId, "first");
  assert.equal(response.error.code, "PROTOCOL_EXTRA_REQUEST");
  assert.equal(response.result, undefined);
  assert.match(response.error.nextAction, /new connection/);
});

test("protocol rejects unsupported majors and echoes the request identity", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.from(
      `${JSON.stringify({ protocolVersion: 9, requestId: "major-check", operation: "status" })}\n`,
    ),
  );

  const response = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    protocolVersion: number;
    requestId?: string;
    error: {
      code: string;
      evidence: { receivedMajor: number; supportedMajor: number };
      nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.protocolVersion, 1);
  assert.equal(response.requestId, "major-check");
  assert.equal(response.error.code, "PROTOCOL_VERSION_UNSUPPORTED");
  assert.deepEqual(response.error.evidence, {
    receivedMajor: 9,
    supportedMajor: 1,
  });
  assert.match(response.error.nextAction, /protocolVersion.*1/);
});

test("protocol rejects a frame over 2 MiB with one bounded response", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const oversized = Buffer.alloc(2 * 1024 * 1024 + 1, 0x20);

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.concat([oversized, Buffer.from("\n")]),
  );

  assert.ok(raw.length < 2 * 1024 * 1024);
  assert.equal(raw.subarray(0, -1).includes(0x0a), false);
  const response = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    error: {
      code: string;
      evidence: { maximumBytes: number };
      nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.error.code, "PROTOCOL_FRAME_TOO_LARGE");
  assert.equal(response.error.evidence.maximumBytes, 2 * 1024 * 1024);
  assert.match(response.error.nextAction, /2 MiB/);

  const request = Buffer.from(
    JSON.stringify({ protocolVersion: 1, operation: "status" }),
  );
  const maximumFrame = Buffer.concat([
    Buffer.alloc(2 * 1024 * 1024 - request.length, 0x20),
    request,
    Buffer.from("\n"),
  ]);
  const maximumResponse = JSON.parse(
    (
      await exchangeProtocolFrame(installation.socketPath, maximumFrame)
    ).toString("utf8"),
  ) as { ok: boolean };
  assert.equal(maximumResponse.ok, true);

  const operationPrefix = Buffer.from('{"protocolVersion":1,"operation":"');
  const operationSuffix = Buffer.from('"}');
  const maximumUnsupportedOperation = Buffer.concat([
    operationPrefix,
    Buffer.alloc(
      2 * 1024 * 1024 - operationPrefix.length - operationSuffix.length,
      0x78,
    ),
    operationSuffix,
    Buffer.from("\n"),
  ]);
  const boundedDiagnostic = await exchangeProtocolFrame(
    installation.socketPath,
    maximumUnsupportedOperation,
  );
  assert.ok(boundedDiagnostic.length <= 2 * 1024 * 1024 + 1);
  const diagnostic = JSON.parse(boundedDiagnostic.toString("utf8")) as {
    ok: boolean;
    error: { code: string };
  };
  assert.equal(diagnostic.ok, false);
  assert.equal(diagnostic.error.code, "PROTOCOL_REQUEST_INVALID");
});

test("unavailable status remains read-only and does not create Queue roots", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omqueue-status-test-"));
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
  t.after(async () => {
    await rm(root, { recursive: true, force: true });
  });

  const result = await runCommand(["status", "--json"], {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  });

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: { code: string; nextAction: string };
  };
  assert.equal(response.error.code, "QUEUE_DAEMON_UNAVAILABLE");
  assert.ok(response.error.nextAction.length > 0);
  await Promise.all(
    [configHome, stateHome, runtimeHome].map((rootPath) =>
      assert.rejects(lstat(join(rootPath, "omqueue")), { code: "ENOENT" }),
    ),
  );
});

test("daemon rejects invalid Host configuration without retaining ownership", async (t) => {
  const installation = await createInstallation();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const configFile = join(
    installation.root,
    "config",
    "omqueue",
    "config.json",
  );
  await writeFile(configFile, '{"configVersion":1,}', "utf8");

  const result = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: { code: string; nextAction: string };
  };
  assert.equal(response.error.code, "HOST_CONFIG_MALFORMED");
  assert.ok(response.error.nextAction.length > 0);
  await assert.rejects(lstat(installation.socketPath), { code: "ENOENT" });
  await assert.rejects(lstat(installation.ownershipPath), { code: "ENOENT" });
});

test("daemon refuses to replace malformed unverified installation ownership", async (t) => {
  const installation = await createInstallation();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const lockPath = installation.ownershipPath;
  await mkdir(dirname(lockPath), { recursive: true, mode: 0o700 });
  await chmod(dirname(lockPath), 0o700);
  await mkdir(lockPath, { mode: 0o700 });
  await chmod(lockPath, 0o700);
  const ownerPath = join(lockPath, "owner.json");
  await writeFile(ownerPath, "{}\n", { mode: 0o600 });
  await chmod(ownerPath, 0o600);
  const before = await lstat(ownerPath);

  const result = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: { code: string; evidence: { ownershipPath: string } };
  };
  assert.equal(response.error.code, "DAEMON_OWNERSHIP_UNVERIFIED");
  assert.equal(response.error.evidence.ownershipPath, lockPath);
  const after = await lstat(ownerPath);
  assert.equal(after.isFile(), true);
  assert.equal(after.ino, before.ino);
  await assert.rejects(lstat(installation.socketPath), { code: "ENOENT" });
});

test("daemon refuses to remove an unverified socket", async (t) => {
  const installation = await createInstallation();
  const stopSocket = await createUnrecordedSocket(installation.socketPath);
  t.after(async () => {
    await stopSocket();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const before = await lstat(installation.socketPath);

  const result = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: {
      code: string;
      evidence: { socketPath: string; ownershipEvidence: string };
      nextAction: string;
    };
  };
  assert.equal(response.error.code, "SOCKET_OWNERSHIP_UNVERIFIED");
  assert.deepEqual(response.error.evidence, {
    socketPath: installation.socketPath,
    ownershipEvidence: "no recorded prior owner",
  });
  assert.match(response.error.nextAction, /Verify that no Queue daemon owns/);
  const after = await lstat(installation.socketPath);
  assert.equal(after.isSocket(), true);
  assert.equal(after.ino, before.ino);
});

test("daemon recovers a stale socket only after proving the recorded owner dead", async (t) => {
  const installation = await createInstallation();
  const crashed = startDaemon(installation);
  await waitForSocket(installation.socketPath, crashed);
  await killDaemon(crashed);
  assert.equal((await lstat(installation.socketPath)).isSocket(), true);

  const recovered = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(recovered);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, recovered);

  const status = await runCommand(["status", "--json"], installation.env);
  assert.equal(status.code, 0, status.stderr);
  const body = JSON.parse(status.stdout) as {
    status: { daemon: { pid: number } };
  };
  assert.equal(body.status.daemon.pid, recovered.child.pid);
  assert.notEqual(body.status.daemon.pid, crashed.child.pid);
});

test("second foreground daemon reports the live owner's identity and recovery action", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const second = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(second.code, 2);
  const response = JSON.parse(second.stderr) as {
    ok: boolean;
    error: {
      code: string;
      evidence: {
        ownerId: string;
        pid: number;
        startedAt: string;
        processStartEvidence: string;
        liveness: string;
        ownershipPath: string;
      };
      nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.error.code, "DAEMON_ALREADY_RUNNING");
  assert.equal(response.error.evidence.pid, daemon.child.pid);
  assert.ok(response.error.evidence.ownerId.length > 0);
  assert.match(response.error.evidence.startedAt, /^\d{4}-\d{2}-\d{2}T/);
  assert.ok(response.error.evidence.processStartEvidence.length > 0);
  assert.match(response.error.evidence.liveness, /matches recorded/);
  assert.equal(
    response.error.evidence.ownershipPath,
    installation.ownershipPath,
  );
  assert.equal(
    response.error.nextAction,
    `Stop daemon PID ${daemon.child.pid} with 'kill -TERM ${daemon.child.pid}', wait for it to exit, then rerun 'omqueue daemon run'.`,
  );
  assert.equal(daemon.child.exitCode, null);

  const differentRuntime = await runCommand(["daemon", "run", "--json"], {
    ...installation.env,
    XDG_RUNTIME_DIR: "",
  });
  assert.equal(differentRuntime.code, 2);
  const differentRuntimeResponse = JSON.parse(differentRuntime.stderr) as {
    error: {
      code: string;
      evidence: { pid: number; ownershipPath: string };
    };
  };
  assert.equal(differentRuntimeResponse.error.code, "DAEMON_ALREADY_RUNNING");
  assert.equal(differentRuntimeResponse.error.evidence.pid, daemon.child.pid);
  assert.equal(
    differentRuntimeResponse.error.evidence.ownershipPath,
    installation.ownershipPath,
  );

  const configFile = join(
    installation.root,
    "config",
    "omqueue",
    "config.json",
  );
  await writeFile(configFile, '{"configVersion":1,}\n', "utf8");
  const changedDiskConfiguration = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );
  assert.equal(changedDiskConfiguration.code, 2);
  const changedDiskResponse = JSON.parse(changedDiskConfiguration.stderr) as {
    error: { code: string; evidence: { pid: number } };
  };
  assert.equal(changedDiskResponse.error.code, "DAEMON_ALREADY_RUNNING");
  assert.equal(changedDiskResponse.error.evidence.pid, daemon.child.pid);

  const status = await runCommand(["status", "--json"], installation.env);
  assert.equal(status.code, 0, status.stderr);
});

test("real CLI reports the foreground daemon status with private socket evidence", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const socketStat = await lstat(installation.socketPath);
  assert.equal(socketStat.mode & 0o7777, 0o600);
  const ownershipPath = installation.ownershipPath;
  assert.equal((await lstat(ownershipPath)).mode & 0o7777, 0o700);
  assert.equal(
    (await lstat(join(ownershipPath, "owner.json"))).mode & 0o7777,
    0o600,
  );
  const result = await runCommand(["status", "--json"], installation.env);

  assert.equal(result.code, 0, result.stderr);
  const response = JSON.parse(result.stdout) as {
    ok: boolean;
    operation: string;
    status: QueueStatus;
  };
  assert.equal(response.ok, true);
  assert.equal(response.operation, "status");
  assert.equal(response.status.queue.state, "ready");
  assert.equal(response.status.protocol.major, 1);
  assert.equal(response.status.daemon.version, "0.0.0");
  assert.equal(response.status.daemon.pid, daemon.child.pid);
  assert.match(response.status.daemon.startedAt, /^\d{4}-\d{2}-\d{2}T/);
  assert.ok(response.status.daemon.ownerId.length > 0);
  assert.ok(response.status.daemon.processStartEvidence.length > 0);
  assert.equal(response.status.hostConfiguration.version, 1);
  assert.match(
    response.status.hostConfiguration.loadedAt,
    /^\d{4}-\d{2}-\d{2}T/,
  );
  assert.equal(
    response.status.hostConfiguration.file,
    join(installation.root, "config", "omqueue", "config.json"),
  );
  assert.deepEqual(response.status.socket, {
    path: installation.socketPath,
    mode: "0600",
  });

  const human = await runCommand(["status"], {
    ...installation.env,
    PAGER: "omqueue-test-pager-must-not-run",
  });
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /^Overall: healthy observedAt=/u);
  assert.match(human.stdout, /Queue state: ready/u);
  assert.match(human.stdout, /Recovery: health=healthy phase=complete/u);
  assert.match(human.stdout, /Protocol major: 1/u);
  assert.match(human.stdout, /Scheduler: health=healthy heartbeatAt=/u);
  assert.match(human.stdout, /Storage: health=healthy databaseSizeBytes=\d+/u);
  assert.match(
    human.stdout,
    /Queue depth: health=healthy queued=0 running=0 retry_wait=0 succeeded=0 failed=0 cancel_requested=0 cancelled=0 unknown=0/u,
  );
  assert.match(
    human.stdout,
    /Capacity: health=healthy configured=2 activeAttempts=0 executionHolds=0 used=0 available=2/u,
  );
  assert.match(daemon.output.stdout, /^Queue daemon ready:\nOverall: healthy/u);

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.from(
      `${JSON.stringify({ protocolVersion: 1, requestId: "status-proof", operation: "status" })}\n`,
    ),
  );
  const protocol = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    protocolVersion: number;
    requestId: string;
    result: typeof response.status;
  };
  assert.equal(protocol.ok, true);
  assert.equal(protocol.protocolVersion, 1);
  assert.equal(protocol.requestId, "status-proof");
  assert.equal(protocol.result.overall.health, response.status.overall.health);
  assert.deepEqual(protocol.result.queue, response.status.queue);
  assert.deepEqual(protocol.result.daemon, response.status.daemon);
  assert.deepEqual(protocol.result.socket, response.status.socket);
  assert.deepEqual(
    protocol.result.queueDepth.byState,
    response.status.queueDepth.byState,
  );
  assert.equal(protocol.result.capacity.used, response.status.capacity.used);
  assert.ok(
    Date.parse(protocol.result.overall.observedAt) >=
      Date.parse(response.status.overall.observedAt),
  );
});

test("Schedule edit CLI changes timing on the same identity without changing opaque work or status", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  const triggerInput = {
    message: "literal input",
    nested: [null, { text: "  unchanged\n" }],
  };
  const schedule = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput,
    label: "Original name",
    at: "2099-01-01T09:00:00Z",
    timeZone: "UTC",
    latePolicy: "fire_once",
  });
  const edit = await runCommand(
    [
      "schedule",
      "edit",
      schedule.scheduleId,
      "--at",
      "2099-01-02T09:30:00-03:00",
      "--json",
    ],
    installation.env,
  );
  assert.equal(edit.code, 0, edit.stderr);
  const body = JSON.parse(edit.stdout) as {
    operation: string;
    result: {
      scheduleId: string;
      revision: number;
      status: string;
      created: boolean;
    };
  };
  assert.equal(body.operation, "schedule edit");
  assert.equal(body.result.scheduleId, schedule.scheduleId);
  assert.equal(body.result.revision, 2);
  assert.equal(body.result.created, false);
  assert.equal(body.result.status, "disabled");
  const current = await requestQueueScheduleInspect(
    installation.env,
    schedule.scheduleId,
  );
  assert.equal(current.at, "2099-01-02T12:30:00.000Z");
  assert.equal(current.cron, undefined);
  assert.equal(current.definitionId, definition.definitionId);
  assert.deepEqual(current.triggerInput, triggerInput);
  assert.equal(current.label, "Original name");
  assert.equal(current.timeZone, "UTC");
  assert.equal(current.latePolicy, "fire_once");
  assert.equal(
    (await requestQueueScheduleList(installation.env)).schedules.length,
    1,
  );
  assert.equal((await requestQueueJobList(installation.env)).jobs.length, 0);
  assert.equal(
    (
      await requestQueueScheduleInspect(
        installation.env,
        schedule.scheduleId,
        1,
      )
    ).at,
    "2099-01-01T09:00:00.000Z",
  );
});

test("Schedule edit CLI preserves enabled state across mode, zone, Label and no-op saves", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const schedule = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { message: "kept" },
    at: "2099-01-01T00:00:00Z",
    timeZone: "UTC",
    latePolicy: "skip",
  });
  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  for (const entry of [
    {
      options: [
        "--cron",
        "30 9 * * 1-5",
        "--tz",
        "America/Sao_Paulo",
        "--label",
        "Morning",
      ],
      revision: 2,
      cron: "30 9 * * 1,2,3,4,5",
      zone: "America/Sao_Paulo",
      label: "Morning",
    },
    {
      options: ["--tz", "UTC"],
      revision: 3,
      cron: "30 9 * * 1,2,3,4,5",
      zone: "UTC",
      label: "Morning",
    },
    {
      options: ["--label", "--json"],
      revision: 4,
      cron: "30 9 * * 1,2,3,4,5",
      zone: "UTC",
      label: "--json",
    },
    {
      options: ["--label", "--help"],
      revision: 5,
      cron: "30 9 * * 1,2,3,4,5",
      zone: "UTC",
      label: "--help",
    },
    {
      options: ["--clear-label"],
      revision: 6,
      cron: "30 9 * * 1,2,3,4,5",
      zone: "UTC",
      label: undefined,
    },
    {
      options: ["--clear-label"],
      revision: 6,
      cron: "30 9 * * 1,2,3,4,5",
      zone: "UTC",
      label: undefined,
    },
    {
      options: ["--at", "2099-01-02T12:00:00Z"],
      revision: 7,
      cron: undefined,
      zone: "UTC",
      label: undefined,
    },
  ]) {
    const result = await runCommand(
      ["schedule", "edit", schedule.scheduleId, ...entry.options, "--json"],
      installation.env,
    );
    assert.equal(result.code, 0, result.stderr);
    assert.equal(JSON.parse(result.stdout).result.revision, entry.revision);
    const current = await requestQueueScheduleInspect(
      installation.env,
      schedule.scheduleId,
    );
    assert.equal(current.status, "enabled");
    assert.equal(current.cron, entry.cron);
    assert.equal(current.timeZone, entry.zone);
    assert.equal(current.label, entry.label);
    assert.deepEqual(current.triggerInput, { message: "kept" });
    assert.equal(current.definitionId, definition.definitionId);
    assert.equal(current.latePolicy, "skip");
    assert.equal(
      current.at,
      entry.cron === undefined ? "2099-01-02T12:00:00.000Z" : undefined,
    );
  }
  const human = await runCommand(
    ["schedule", "edit", schedule.scheduleId, "--label", "Readable name"],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  for (const evidence of [
    schedule.scheduleId,
    "2099-01-02T12:00:00.000Z",
    "UTC",
    "Readable name",
    "enabled",
    "Already accepted Jobs are unchanged",
  ]) {
    assert.ok(human.stdout.includes(evidence), evidence);
  }
});

test("Schedule edit CLI rejects malformed options and archived work without mutation", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  const schedule = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { untouched: true },
    at: "2099-01-01T00:00:00Z",
    timeZone: "UTC",
    latePolicy: "skip",
  });
  const before = await requestQueueScheduleInspect(
    installation.env,
    schedule.scheduleId,
  );
  for (const options of [
    [],
    ["--at"],
    ["--wat", "value"],
    ["--at", "not-a-date"],
    ["--at", "2099-01-01T00:00:01Z"],
    ["--cron", "@daily"],
    ["--tz", "Not/A_Zone"],
    ["--label", " "],
    ["--label", "é".repeat(129)],
    ["--at", "2099-01-01T00:00:00Z", "--cron", "* * * * *"],
    ["--label", "x", "--clear-label"],
    ["--clear-label", "--clear-label"],
    ["--tz", "UTC", "--tz", "UTC"],
    ["--label", "x", "--label", "y"],
    ["--at", "2099-01-01T00:00:00Z", "--at", "2099-01-02T00:00:00Z"],
    ["--cron", "0 9 * * *", "--cron", "0 10 * * *"],
    ["--label", "x", "--json", "--json"],
  ]) {
    const rejected = await runCommand(
      ["schedule", "edit", schedule.scheduleId, ...options],
      installation.env,
    );
    assert.equal(rejected.code, 2, JSON.stringify(options));
    assert.match(rejected.stderr, /CLI_USAGE_INVALID|SCHEDULE_APPLY_INVALID/u);
    assert.deepEqual(
      await requestQueueScheduleInspect(installation.env, schedule.scheduleId),
      before,
    );
  }
  await requestQueueScheduleArchive(installation.env, schedule.scheduleId);
  const archived = await requestQueueScheduleInspect(
    installation.env,
    schedule.scheduleId,
  );
  const rejected = await runCommand(
    [
      "schedule",
      "edit",
      schedule.scheduleId,
      "--label",
      "must not change",
      "--json",
    ],
    installation.env,
  );
  assert.equal(rejected.code, 2, rejected.stderr);
  assert.equal(JSON.parse(rejected.stderr).error.code, "SCHEDULE_ARCHIVED");
  assert.deepEqual(
    await requestQueueScheduleInspect(installation.env, schedule.scheduleId),
    archived,
  );
});

test("Schedule edit CLI preserves concurrent edits and Queue-authoritative completion races", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date("2098-01-01T00:00:00Z"));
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
  const proxyRuntime = join(installation.root, "proxy");
  const proxySocket = join(proxyRuntime, "omqueue", "queue.sock");
  await mkdir(dirname(proxySocket), { recursive: true, mode: 0o700 });
  let afterInspection: (() => Promise<void>) | undefined;
  const proxyErrors: unknown[] = [];
  // Delay delivery of a real inspection to put a competing Queue transition
  // deterministically between the CLI's read and its ordinary apply request.
  const proxy = createServer({ allowHalfOpen: true }, (socket) => {
    const chunks: Buffer[] = [];
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.once("end", () => {
      void (async () => {
        const input = Buffer.concat(chunks);
        const response = await exchangeProtocolFrame(
          installation.socketPath,
          input,
        );
        if (
          JSON.parse(input.toString("utf8")).operation === "schedule inspect" &&
          afterInspection !== undefined
        ) {
          const transition = afterInspection;
          afterInspection = undefined;
          await transition();
        }
        socket.end(response);
      })().catch((error: unknown) => {
        proxyErrors.push(error);
        socket.destroy();
      });
    });
  });
  await new Promise<void>((resolve) => proxy.listen(proxySocket, resolve));
  await chmod(proxySocket, 0o600);
  t.after(async () => {
    await new Promise<void>((resolve) => proxy.close(() => resolve()));
    controller.abort();
    await daemon;
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument(),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const document = {
    definitionId: definition.definitionId,
    triggerInput: { message: "immutable input" },
    at: "2099-01-01T00:00:00Z",
    timeZone: "UTC",
    latePolicy: "skip" as const,
  };
  const schedule = await requestQueueScheduleApply(installation.env, document);
  afterInspection = async () => {
    await requestQueueScheduleApply(installation.env, {
      ...document,
      scheduleId: schedule.scheduleId,
      baseRevision: 1,
      label: "Other editor",
    });
  };
  const clientEnv = { ...installation.env, XDG_RUNTIME_DIR: proxyRuntime };
  const stale = await runCommand(
    ["schedule", "edit", schedule.scheduleId, "--label", "My edit", "--json"],
    clientEnv,
  );
  assert.equal(stale.code, 2, stale.stderr);
  const diagnostic = JSON.parse(stale.stderr).error;
  assert.equal(diagnostic.code, "SCHEDULE_UPDATE_REJECTED");
  assert.match(diagnostic.nextAction, /reload|Reload/u);
  assert.equal(diagnostic.evidence.baseRevision, 1);
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, schedule.scheduleId))
      .label,
    "Other editor",
  );
  assert.equal(
    (await requestQueueScheduleRevisions(installation.env, schedule.scheduleId))
      .revisions.length,
    2,
  );

  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  await requestQueueDefinitionDisable(
    installation.env,
    definition.definitionId,
  );
  afterInspection = async () => {
    clock.set("2099-01-01T00:00:00Z");
    for (let attempt = 0; attempt < 200; attempt += 1) {
      if (
        (
          await requestQueueScheduleInspect(
            installation.env,
            schedule.scheduleId,
          )
        ).status === "completed"
      )
        return;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.fail("Schedule did not complete at its controlled due instant.");
  };
  const completed = await runCommand(
    [
      "schedule",
      "edit",
      schedule.scheduleId,
      "--at",
      "2099-01-02T00:00:00Z",
      "--json",
    ],
    clientEnv,
  );
  assert.equal(completed.code, 2, completed.stderr);
  assert.equal(JSON.parse(completed.stderr).error.code, "SCHEDULE_COMPLETED");
  const final = await requestQueueScheduleInspect(
    installation.env,
    schedule.scheduleId,
  );
  assert.equal(final.status, "completed");
  assert.equal(final.at, document.at.replace("Z", ".000Z"));
  assert.equal(final.currentRevision, 2);
  assert.deepEqual(proxyErrors, []);
});

test("Schedule protocol and CLI administer inert immutable revisions with human and JSON parity", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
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
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  const schedulePath = join(installation.root, "schedule.json");
  await writeFile(
    schedulePath,
    JSON.stringify({
      definitionId: definition.definitionId,
      triggerInput: { count: 1 },
      timeZone: "UTC",
      at: "2026-08-01T09:30:00-03:00",
    }),
    "utf8",
  );
  const create = await runCommand(
    ["schedule", "apply", schedulePath, "--json"],
    installation.env,
  );
  assert.equal(create.code, 0, create.stderr);
  const created = JSON.parse(create.stdout) as {
    readonly operation: string;
    readonly result: {
      readonly scheduleId: string;
      readonly revision: number;
      readonly status: string;
    };
  };
  assert.equal(created.operation, "schedule apply");
  assert.equal(created.result.revision, 1);
  assert.equal(created.result.status, "disabled");
  const scheduleId = created.result.scheduleId;

  const inspected = await requestQueueScheduleInspect(
    installation.env,
    scheduleId,
  );
  assert.equal(inspected.at, "2026-08-01T12:30:00.000Z");
  assert.equal(inspected.latePolicy, "skip");
  const inspectedCli = await runCommand(
    ["schedule", "inspect", scheduleId, "--json"],
    installation.env,
  );
  assert.equal(inspectedCli.code, 0, inspectedCli.stderr);
  assert.deepEqual(
    (JSON.parse(inspectedCli.stdout) as { schedule: unknown }).schedule,
    inspected,
  );

  await writeFile(
    schedulePath,
    JSON.stringify({
      scheduleId,
      baseRevision: 1,
      definitionId: definition.definitionId,
      triggerInput: { count: 1 },
      timeZone: "UTC",
      cron: "*/30 * * * 7",
      latePolicy: "fire_once",
    }),
    "utf8",
  );
  const update = await runCommand(
    ["schedule", "apply", schedulePath],
    installation.env,
  );
  assert.equal(update.code, 0, update.stderr);
  assert.match(
    update.stdout,
    new RegExp(
      `Schedule ${scheduleId} at revision 2 updated status=disabled\\.`,
    ),
  );

  const converged = await requestQueueScheduleApply(installation.env, {
    scheduleId,
    baseRevision: 1,
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "0,30 * * * 0",
    latePolicy: "fire_once",
  });
  assert.equal(converged.changed, false);
  assert.equal(converged.revision, 2);

  const revisions = await requestQueueScheduleRevisions(
    installation.env,
    scheduleId,
    1,
  );
  assert.deepEqual(
    revisions.revisions.map(({ revision }) => revision),
    [1],
  );
  assert.equal(revisions.hasMore, true);
  const secondPage = await requestQueueScheduleRevisions(
    installation.env,
    scheduleId,
    1,
    revisions.nextCursor,
  );
  assert.deepEqual(
    secondPage.revisions.map(({ revision }) => revision),
    [2],
  );
  assert.equal(secondPage.hasMore, false);
  const revisionsCli = await runCommand(
    ["schedule", "revisions", scheduleId, "--limit", "1", "--json"],
    installation.env,
  );
  assert.equal(revisionsCli.code, 0, revisionsCli.stderr);
  assert.deepEqual(
    (
      JSON.parse(revisionsCli.stdout) as {
        revisions: readonly { revision: number }[];
      }
    ).revisions.map(({ revision }) => revision),
    [1],
  );
  const mismatchedCursorFrame = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.from(
      `${JSON.stringify({
        protocolVersion: 1,
        requestId: "schedule-cursor-mismatch",
        operation: "schedule revisions",
        scheduleId,
        limit: 2,
        cursor: revisions.nextCursor,
      })}\n`,
      "utf8",
    ),
  );
  const mismatchedCursor = JSON.parse(
    mismatchedCursorFrame.toString("utf8"),
  ) as {
    readonly requestId: string;
    readonly error: { readonly code: string };
  };
  assert.equal(mismatchedCursor.requestId, "schedule-cursor-mismatch");
  assert.equal(mismatchedCursor.error.code, "PROTOCOL_CURSOR_MISMATCH");

  const exported = await requestQueueScheduleExport(
    installation.env,
    scheduleId,
  );
  assert.equal(exported.schedule.cron, "0,30 * * * 0");
  assert.equal(exported.schedule.latePolicy, "fire_once");
  const exportedCli = await runCommand(
    ["schedule", "export", scheduleId],
    installation.env,
  );
  assert.equal(exportedCli.code, 0, exportedCli.stderr);
  assert.deepEqual(JSON.parse(exportedCli.stdout), exported.schedule);

  const enabled = await runCommand(
    ["schedule", "enable", scheduleId, "--json"],
    installation.env,
  );
  assert.equal(enabled.code, 0, enabled.stderr);
  const enabledBody = JSON.parse(enabled.stdout) as {
    readonly result: { readonly status: string; readonly changed: boolean };
  };
  assert.deepEqual(enabledBody.result, {
    scheduleId,
    revision: 2,
    status: "enabled",
    changed: true,
  });

  const listed = await requestQueueScheduleList(installation.env, 50);
  assert.deepEqual(
    listed.schedules.map(({ scheduleId: id }) => id),
    [scheduleId],
  );
  const listedSchedule = listed.schedules[0];
  assert.ok(listedSchedule !== undefined);
  assert.deepEqual(Object.keys(listedSchedule).sort(), [
    "completion",
    "createdAt",
    "cron",
    "currentRevision",
    "definitionId",
    "latePolicy",
    "scheduleId",
    "status",
    "timeZone",
    "updatedAt",
  ]);
  assert.equal(listedSchedule.currentRevision, 2);
  assert.equal(listedSchedule.status, "enabled");
  assert.equal(listedSchedule.createdAt, inspected.createdAt);
  assert.ok(
    Date.parse(listedSchedule.updatedAt) >= Date.parse(inspected.createdAt),
  );
  assert.equal(listedSchedule.completion, null);
  assert.equal(listedSchedule.definitionId, definition.definitionId);
  assert.equal(listedSchedule.timeZone, "UTC");
  assert.equal(listedSchedule.latePolicy, "fire_once");
  assert.equal(listedSchedule.cron, "0,30 * * * 0");
  assert.equal(Object.hasOwn(listedSchedule, "label"), false);
  assert.equal(Object.hasOwn(listedSchedule, "triggerInput"), false);
  assert.equal(Object.hasOwn(listedSchedule, "at"), false);
  const listedCli = await runCommand(
    ["schedule", "list", "--limit", "50"],
    installation.env,
  );
  assert.equal(listedCli.code, 0, listedCli.stderr);
  assert.match(
    listedCli.stdout,
    new RegExp(`Schedule ${scheduleId} @ revision 2`),
  );
  assert.match(listedCli.stdout, /label=\(unnamed\)/u);
  assert.match(
    listedCli.stdout,
    new RegExp(`definition=${definition.definitionId}`),
  );
  assert.match(listedCli.stdout, /cron="0,30 \* \* \* 0"/u);
  assert.match(listedCli.stdout, /timeZone=UTC latePolicy=fire_once/u);
  const listedJson = await runCommand(
    ["schedule", "list", "--limit", "50", "--json"],
    installation.env,
  );
  assert.equal(listedJson.code, 0, listedJson.stderr);
  assert.deepEqual(
    (
      JSON.parse(listedJson.stdout) as {
        readonly schedules: readonly unknown[];
      }
    ).schedules,
    listed.schedules,
  );

  const disabled = await runCommand(
    ["schedule", "disable", scheduleId, "--json"],
    installation.env,
  );
  assert.equal(disabled.code, 0, disabled.stderr);
  assert.equal(
    (JSON.parse(disabled.stdout) as { result: { status: string } }).result
      .status,
    "disabled",
  );
  const reenabled = await runCommand(
    ["schedule", "enable", scheduleId],
    installation.env,
  );
  assert.equal(reenabled.code, 0, reenabled.stderr);
  assert.match(reenabled.stdout, /status=enabled revision=2 changed=true/u);

  const archived = await runCommand(
    ["schedule", "archive", scheduleId],
    installation.env,
  );
  assert.equal(archived.code, 0, archived.stderr);
  assert.match(archived.stdout, /status=archived revision=2 changed=true/u);
  assert.equal(
    (await requestQueueScheduleList(installation.env)).schedules.length,
    0,
  );
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, scheduleId)).status,
    "archived",
  );
  const restored = await runCommand(
    ["schedule", "restore", scheduleId, "--json"],
    installation.env,
  );
  assert.equal(restored.code, 0, restored.stderr);
  assert.equal(
    (JSON.parse(restored.stdout) as { result: { status: string } }).result
      .status,
    "disabled",
  );

  const eventPage = await requestQueueEventCatchUp(installation.env, 50);
  const scheduleEvents = eventPage.events.filter(
    (event) => event.scheduleId === scheduleId,
  );
  assert.deepEqual(
    scheduleEvents.map(({ eventCode }) => eventCode),
    [
      "SCHEDULE_APPLIED",
      "SCHEDULE_APPLIED",
      "SCHEDULE_ENABLED",
      "SCHEDULE_DISABLED",
      "SCHEDULE_ENABLED",
      "SCHEDULE_ARCHIVED",
      "SCHEDULE_RESTORED",
    ],
  );
  assert.deepEqual(
    scheduleEvents.map(({ scheduleRevision }) => scheduleRevision),
    [1, 2, 2, 2, 2, 2, 2],
  );

  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const count = (table: string): number =>
      (
        database.prepare(`SELECT count(*) AS count FROM ${table}`).get() as {
          readonly count: number;
        }
      ).count;
    assert.equal(count("jobs"), 0);
    assert.equal(count("attempts"), 0);
  } finally {
    database.close();
  }
});

test("Schedule list CLI uses one aggregate request per page and accepts additive same-major fields", async (t) => {
  const installation = await createInstallation();
  await mkdir(dirname(installation.socketPath), {
    recursive: true,
    mode: 0o700,
  });
  let requestCount = 0;
  const schedules = [
    {
      scheduleId: "aggregate-schedule-1",
      currentRevision: 2,
      status: "enabled",
      createdAt: "2026-08-01T00:00:00.000Z",
      updatedAt: "2026-08-02T00:00:00.000Z",
      completion: null,
      label: "Aggregate one",
      definitionId: "aggregate-definition-1",
      timeZone: "UTC",
      cron: "0 9 * * *",
      latePolicy: "skip",
      futureScheduleField: true,
    },
    {
      scheduleId: "aggregate-schedule-2",
      currentRevision: 1,
      status: "disabled",
      createdAt: "2026-08-01T00:00:00.000Z",
      updatedAt: "2026-08-01T00:00:00.000Z",
      completion: null,
      definitionId: "aggregate-definition-2",
      timeZone: "America/Sao_Paulo",
      at: "2026-08-03T12:00:00.000Z",
      latePolicy: "fire_once",
    },
  ] as const;
  const server = createServer((socket) => {
    requestCount += 1;
    socket.resume();
    socket.once("end", () => {
      socket.end(
        `${JSON.stringify({
          ok: true,
          protocolVersion: 1,
          result: {
            schedules,
            hasMore: false,
            nextAction:
              "No further 'schedule list' page is available; this result is complete.",
            futurePageField: "same-major-addition",
          },
        })}\n`,
      );
    });
  });
  t.after(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(installation.socketPath, () => {
      server.off("error", reject);
      resolve();
    });
  });

  const page = await requestQueueScheduleList(installation.env);
  assert.equal(page.schedules.length, 2);
  assert.equal(requestCount, 1);
  const beforeHuman = requestCount;
  const human = await runCommand(["schedule", "list"], installation.env);
  assert.equal(human.code, 0, human.stderr);
  assert.equal(
    requestCount,
    beforeHuman + 1,
    "Schedule list CLI must not issue per-row Schedule inspection requests",
  );
  assert.match(human.stdout, /definition=aggregate-definition-1/u);
  assert.match(human.stdout, /definition=aggregate-definition-2/u);
  const beforeJson = requestCount;
  const json = await runCommand(
    ["schedule", "list", "--json"],
    installation.env,
  );
  assert.equal(json.code, 0, json.stderr);
  assert.equal(requestCount, beforeJson + 1);
  assert.equal(
    (JSON.parse(json.stdout) as { readonly schedules: readonly unknown[] })
      .schedules.length,
    2,
  );
});

test("Schedule list status filters normalize across live protocol and CLI pages", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const controller = new AbortController();
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  t.after(async () => {
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForInProcessSocket(installation.socketPath);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: tmpdir(),
      },
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: { count: { type: "integer" } },
        required: ["count"],
        additionalProperties: false,
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  const recurring = [];
  for (let minute = 0; minute < 4; minute += 1) {
    recurring.push(
      await requestQueueScheduleApply(installation.env, {
        definitionId: definition.definitionId,
        triggerInput: { count: minute },
        timeZone: "UTC",
        cron: `${minute} 0 1 1 *`,
        latePolicy: "skip",
      }),
    );
  }
  const recurringIds = recurring.map(({ scheduleId }) => scheduleId).sort();
  const firstEnabledId = recurringIds[0];
  const changingId = recurringIds[1];
  const lastEnabledId = recurringIds[2];
  const remainingDisabledId = recurringIds[3];
  assert.ok(
    firstEnabledId !== undefined &&
      changingId !== undefined &&
      lastEnabledId !== undefined &&
      remainingDisabledId !== undefined,
  );
  await requestQueueScheduleEnable(installation.env, firstEnabledId);
  await requestQueueScheduleEnable(installation.env, lastEnabledId);

  const completed = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { count: 10 },
    timeZone: "UTC",
    at: "2026-08-01T12:30:00.000Z",
    latePolicy: "skip",
  });
  await requestQueueScheduleEnable(installation.env, completed.scheduleId);
  const archived = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { count: 11 },
    timeZone: "UTC",
    cron: "11 0 1 1 *",
    latePolicy: "skip",
  });
  const archive = await runCommand(
    ["schedule", "archive", archived.scheduleId, "--json"],
    installation.env,
  );
  assert.equal(archive.code, 0, archive.stderr);

  clock.set("2026-08-01T12:30:30.000Z");
  let completedStatus = "enabled";
  for (
    let attempt = 0;
    attempt < 100 && completedStatus !== "completed";
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 25));
    completedStatus = (
      await requestQueueScheduleInspect(installation.env, completed.scheduleId)
    ).status;
  }
  assert.equal(completedStatus, "completed");

  const noFilter = await requestQueueScheduleList(installation.env, 50);
  const discoverableIds = [...recurringIds, completed.scheduleId].sort();
  assert.deepEqual(
    noFilter.schedules.map(({ scheduleId }) => scheduleId),
    discoverableIds,
  );
  assert.equal(
    noFilter.schedules.some(
      ({ scheduleId }) => scheduleId === archived.scheduleId,
    ),
    false,
  );
  assert.equal(
    new Set(
      noFilter.schedules
        .filter(({ scheduleId }) => recurringIds.includes(scheduleId))
        .map(({ createdAt }) => createdAt),
    ).size,
    1,
    "identity ordering must remain deterministic when creation timestamps tie",
  );

  const expectedByStatus = {
    enabled: [firstEnabledId, lastEnabledId],
    disabled: [changingId, remainingDisabledId],
    completed: [completed.scheduleId],
  } as const;
  const humanScheduleIds = (stdout: string): readonly string[] =>
    stdout
      .split("\n")
      .filter((line) => line.startsWith("Schedule "))
      .map((line) => line.split(" ")[1]!);
  for (const status of ["enabled", "disabled", "completed"] as const) {
    const expectedIds = [...expectedByStatus[status]].sort();
    const human = await runCommand(
      ["schedule", "list", "--status", status],
      installation.env,
    );
    assert.equal(human.code, 0, human.stderr);
    assert.deepEqual(humanScheduleIds(human.stdout), expectedIds);

    const json = await runCommand(
      ["schedule", "list", "--status", status, "--json"],
      installation.env,
    );
    assert.equal(json.code, 0, json.stderr);
    const schedules = (
      JSON.parse(json.stdout) as {
        readonly schedules: readonly {
          readonly scheduleId: string;
          readonly status: string;
        }[];
      }
    ).schedules;
    assert.deepEqual(
      schedules.map(({ scheduleId }) => scheduleId),
      expectedIds,
    );
    assert.equal(
      schedules.every((schedule) => schedule.status === status),
      true,
    );
    for (const schedule of schedules) {
      assert.deepEqual(
        schedule,
        noFilter.schedules.find(
          ({ scheduleId }) => scheduleId === schedule.scheduleId,
        ),
      );
    }
  }

  const combinedFirst = await requestQueueScheduleList(
    installation.env,
    1,
    undefined,
    "completed,enabled,enabled",
  );
  assert.equal(combinedFirst.hasMore, true);
  assert.ok(combinedFirst.nextCursor !== undefined);
  assert.match(combinedFirst.nextAction, /"status":"enabled,completed"/u);
  const combinedSecond = await requestQueueScheduleList(
    installation.env,
    1,
    combinedFirst.nextCursor,
    "enabled,completed",
  );
  assert.equal(combinedSecond.schedules.length, 1);
  await assert.rejects(
    requestQueueScheduleList(
      installation.env,
      1,
      combinedFirst.nextCursor,
      "enabled",
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH" &&
      /complete status set/u.test(error.diagnostic.nextAction),
  );
  await assert.rejects(
    requestQueueScheduleList(
      installation.env,
      2,
      combinedFirst.nextCursor,
      "enabled,completed",
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH",
  );

  const enabledFirstPage = await requestQueueScheduleList(
    installation.env,
    1,
    undefined,
    "enabled",
  );
  assert.deepEqual(
    enabledFirstPage.schedules.map(({ scheduleId }) => scheduleId),
    [firstEnabledId],
  );
  assert.ok(enabledFirstPage.nextCursor !== undefined);
  await requestQueueScheduleEnable(installation.env, changingId);
  const enabledSecondPage = await requestQueueScheduleList(
    installation.env,
    1,
    enabledFirstPage.nextCursor,
    "enabled",
  );
  assert.deepEqual(
    enabledSecondPage.schedules.map(({ scheduleId }) => scheduleId),
    [changingId],
  );
  assert.ok(enabledSecondPage.nextCursor !== undefined);
  await requestQueueScheduleDisable(installation.env, lastEnabledId);
  const enabledThirdPage = await requestQueueScheduleList(
    installation.env,
    1,
    enabledSecondPage.nextCursor,
    "enabled",
  );
  assert.deepEqual(enabledThirdPage.schedules, []);
  assert.equal(enabledThirdPage.hasMore, false);
  await requestQueueScheduleEnable(installation.env, lastEnabledId);

  const malformedStatuses: readonly unknown[] = [
    "",
    "enabled, disabled",
    "enabled,,disabled",
    "enabled,",
    ",enabled",
    "Enabled",
    "archived",
    "unknown",
    ["enabled"],
  ];
  for (const status of malformedStatuses) {
    const raw = await exchangeProtocolFrame(
      installation.socketPath,
      Buffer.from(
        `${JSON.stringify({
          protocolVersion: 1,
          operation: "schedule list",
          status,
        })}\n`,
      ),
    );
    const response = JSON.parse(raw.toString("utf8")) as {
      readonly ok: boolean;
      readonly error: {
        readonly code: string;
        readonly evidence: { readonly path: string };
        readonly nextAction: string;
      };
    };
    assert.equal(response.ok, false);
    assert.equal(response.error.code, "PROTOCOL_REQUEST_INVALID");
    assert.equal(response.error.evidence.path, "/status");
    assert.match(response.error.nextAction, /enabled,disabled,completed/u);

    if (typeof status === "string") {
      const cli = await runCommand(
        ["schedule", "list", "--status", status, "--json"],
        installation.env,
      );
      assert.equal(cli.code, 2);
      const diagnostic = JSON.parse(cli.stderr) as {
        readonly error: { readonly code: string; readonly nextAction: string };
      };
      assert.equal(diagnostic.error.code, "PROTOCOL_REQUEST_INVALID");
      assert.match(diagnostic.error.nextAction, /enabled,disabled,completed/u);
    }
  }

  const archivedEmpty = await runCommand(
    ["schedule", "archive", remainingDisabledId, "--json"],
    installation.env,
  );
  assert.equal(archivedEmpty.code, 0, archivedEmpty.stderr);
  const emptyHuman = await runCommand(
    ["schedule", "list", "--status", "disabled"],
    installation.env,
  );
  assert.equal(emptyHuman.code, 0, emptyHuman.stderr);
  assert.deepEqual(humanScheduleIds(emptyHuman.stdout), []);
  assert.match(emptyHuman.stdout, /Has more: false/u);
  assert.match(emptyHuman.stdout, /result is complete/u);
  const emptyJson = await runCommand(
    ["schedule", "list", "--status", "disabled", "--json"],
    installation.env,
  );
  assert.equal(emptyJson.code, 0, emptyJson.stderr);
  const emptyBody = JSON.parse(emptyJson.stdout) as {
    readonly schedules: readonly unknown[];
    readonly hasMore: boolean;
    readonly nextCursor?: string;
    readonly nextAction: string;
  };
  assert.deepEqual(emptyBody.schedules, []);
  assert.equal(emptyBody.hasMore, false);
  assert.equal(Object.hasOwn(emptyBody, "nextCursor"), false);
  assert.match(emptyBody.nextAction, /result is complete/u);
});

test("Schedule list filters exact current Labels through protocol and real CLI", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  const controller = new AbortController();
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  t.after(async () => {
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForInProcessSocket(installation.socketPath);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: tmpdir(),
      },
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: { count: { type: "integer" } },
        required: ["count"],
        additionalProperties: false,
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  let scheduleCount = 0;
  const applyRecurring = async (label?: string) => {
    const count = scheduleCount;
    scheduleCount += 1;
    const payload = {
      definitionId: definition.definitionId,
      triggerInput: { count },
      timeZone: "UTC",
      cron: `${count} 0 1 1 *`,
      latePolicy: "skip" as const,
    };
    const result = await requestQueueScheduleApply(installation.env, {
      ...(label === undefined ? {} : { label }),
      ...payload,
    });
    return {
      scheduleId: result.scheduleId,
      revision: result.revision,
      payload,
    };
  };
  const reviseLabel = async (
    schedule: Awaited<ReturnType<typeof applyRecurring>>,
    label?: string,
  ) => {
    const result = await requestQueueScheduleApply(installation.env, {
      scheduleId: schedule.scheduleId,
      baseRevision: schedule.revision,
      ...(label === undefined ? {} : { label }),
      ...schedule.payload,
    });
    schedule.revision = result.revision;
    return result;
  };

  const exactDisabled = await applyRecurring("Café");
  const exactEnabled = await applyRecurring("Café");
  await requestQueueScheduleEnable(installation.env, exactEnabled.scheduleId);
  const exactArchived = await applyRecurring("Café");
  await runCommand(
    ["schedule", "archive", exactArchived.scheduleId, "--json"],
    installation.env,
  );
  const decomposed = await applyRecurring("Café");
  const differentCase = await applyRecurring("café");
  const unlabeled = await applyRecurring();
  const optionLike = await Promise.all(
    ["--json", "--help"].map((label) => applyRecurring(label)),
  );
  const paged = await Promise.all([
    applyRecurring(),
    applyRecurring(),
    applyRecurring(),
  ]);
  paged.sort((left, right) => left.scheduleId.localeCompare(right.scheduleId));
  const [firstPaged, enteringPaged, leavingPaged] = paged;
  assert.ok(
    firstPaged !== undefined &&
      enteringPaged !== undefined &&
      leavingPaged !== undefined,
  );
  await reviseLabel(firstPaged, "Paged");
  await reviseLabel(enteringPaged, "other");
  await reviseLabel(leavingPaged, "Paged");

  const completed = await requestQueueScheduleApply(installation.env, {
    label: "Café",
    definitionId: definition.definitionId,
    triggerInput: { count: 100 },
    timeZone: "UTC",
    at: "2026-08-01T12:30:00.000Z",
    latePolicy: "skip",
  });
  await requestQueueScheduleEnable(installation.env, completed.scheduleId);
  clock.set("2026-08-01T12:30:30.000Z");
  let completedStatus = "enabled";
  for (
    let attempt = 0;
    attempt < 100 && completedStatus !== "completed";
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 25));
    completedStatus = (
      await requestQueueScheduleInspect(installation.env, completed.scheduleId)
    ).status;
  }
  assert.equal(completedStatus, "completed");

  const noFilter = await requestQueueScheduleList(installation.env, 50);
  assert.deepEqual(
    noFilter.schedules.map(({ scheduleId }) => scheduleId),
    [...noFilter.schedules.map(({ scheduleId }) => scheduleId)].sort(),
  );
  assert.equal(
    noFilter.schedules.some(
      ({ scheduleId }) => scheduleId === unlabeled.scheduleId,
    ),
    true,
  );
  assert.equal(
    noFilter.schedules.some(
      ({ scheduleId }) => scheduleId === exactArchived.scheduleId,
    ),
    false,
  );
  assert.equal(
    new Set(noFilter.schedules.map(({ createdAt }) => createdAt)).size,
    1,
    "ascending identity ordering must remain deterministic when timestamps tie",
  );
  const unfilteredFirst = await requestQueueScheduleList(installation.env, 1);
  assert.ok(unfilteredFirst.nextCursor !== undefined);
  const unfilteredSecond = await requestQueueScheduleList(
    installation.env,
    1,
    unfilteredFirst.nextCursor,
  );
  assert.deepEqual(
    [
      ...unfilteredFirst.schedules.map(({ scheduleId }) => scheduleId),
      ...unfilteredSecond.schedules.map(({ scheduleId }) => scheduleId),
    ],
    noFilter.schedules.slice(0, 2).map(({ scheduleId }) => scheduleId),
  );

  const everyStatus = "completed,disabled,enabled,enabled";
  const expectedExactIds = [
    exactDisabled.scheduleId,
    exactEnabled.scheduleId,
    completed.scheduleId,
  ].sort();
  const exact = await requestQueueScheduleList(
    installation.env,
    50,
    undefined,
    everyStatus,
    "Café",
  );
  assert.deepEqual(
    exact.schedules.map(({ scheduleId }) => scheduleId),
    expectedExactIds,
  );
  assert.ok(exact.schedules.every(({ label }) => label === "Café"));
  for (const schedule of exact.schedules) {
    assert.deepEqual(
      schedule,
      noFilter.schedules.find(
        ({ scheduleId }) => scheduleId === schedule.scheduleId,
      ),
    );
  }
  assert.equal(
    exact.schedules.some(
      ({ scheduleId }) =>
        scheduleId === decomposed.scheduleId ||
        scheduleId === differentCase.scheduleId ||
        scheduleId === unlabeled.scheduleId ||
        scheduleId === exactArchived.scheduleId,
    ),
    false,
  );
  assert.deepEqual(
    (
      await requestQueueScheduleList(
        installation.env,
        50,
        undefined,
        undefined,
        "Café",
      )
    ).schedules.map(({ scheduleId }) => scheduleId),
    [decomposed.scheduleId],
  );
  assert.deepEqual(
    (
      await requestQueueScheduleList(
        installation.env,
        50,
        undefined,
        undefined,
        "café",
      )
    ).schedules.map(({ scheduleId }) => scheduleId),
    [differentCase.scheduleId],
  );
  assert.deepEqual(
    await requestQueueScheduleList(
      installation.env,
      50,
      undefined,
      undefined,
      "unmatched",
    ),
    {
      schedules: [],
      hasMore: false,
      nextAction:
        "No further 'schedule list' page is available; this result is complete.",
    },
  );

  const disabledExact = await requestQueueScheduleList(
    installation.env,
    50,
    undefined,
    "disabled",
    "Café",
  );
  assert.deepEqual(
    disabledExact.schedules.map(({ scheduleId }) => scheduleId),
    [exactDisabled.scheduleId],
  );

  const first = await requestQueueScheduleList(
    installation.env,
    1,
    undefined,
    everyStatus,
    "Café",
  );
  assert.ok(first.nextCursor !== undefined);
  assert.equal(first.nextCursor.includes("Café"), false);
  const decodedCursor = Buffer.from(first.nextCursor, "base64").toString(
    "utf8",
  );
  assert.equal(decodedCursor.includes("Café"), false);
  const cursorPayload = JSON.parse(decodedCursor) as Readonly<
    Record<string, unknown>
  > & {
    readonly statuses?: readonly string[];
    readonly labelHash?: string;
  };
  assert.deepEqual(cursorPayload.statuses, [
    "enabled",
    "disabled",
    "completed",
  ]);
  assert.equal(
    cursorPayload.labelHash,
    createHash("sha256").update("Café", "utf8").digest("hex"),
  );
  assert.equal(first.nextAction.includes("Café"), false);
  assert.match(first.nextAction, /same Schedule list query/u);
  const invalidBindingCursor = Buffer.from(
    JSON.stringify({ ...cursorPayload, labelHash: "not-a-digest" }),
  ).toString("base64");
  await assert.rejects(
    requestQueueScheduleList(
      installation.env,
      1,
      invalidBindingCursor,
      everyStatus,
      "Café",
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_INVALID" &&
      !JSON.stringify(error.diagnostic).includes("Café"),
  );
  const continued = await requestQueueScheduleList(
    installation.env,
    1,
    first.nextCursor,
    "enabled,completed,disabled",
    "Café",
  );
  assert.equal(continued.schedules.length, 1);

  for (const [status, limit, label] of [
    [everyStatus, 1, "CAFÉ"],
    ["enabled,disabled", 1, "Café"],
    [everyStatus, 2, "Café"],
  ] as const) {
    await assert.rejects(
      requestQueueScheduleList(
        installation.env,
        limit,
        first.nextCursor,
        status,
        label,
      ),
      (error: unknown) => {
        if (
          !isQueueDiagnosticError(error) ||
          error.diagnostic.code !== "PROTOCOL_CURSOR_MISMATCH"
        ) {
          return false;
        }
        const diagnostic = JSON.stringify(error.diagnostic);
        assert.equal(diagnostic.includes("Café"), false);
        assert.equal(diagnostic.includes("CAFÉ"), false);
        return true;
      },
    );
  }
  await assert.rejects(
    requestQueueScheduleList(
      installation.env,
      1,
      first.nextCursor,
      everyStatus,
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH",
  );

  const pagedFirst = await requestQueueScheduleList(
    installation.env,
    1,
    undefined,
    "disabled",
    "Paged",
  );
  assert.deepEqual(
    pagedFirst.schedules.map(({ scheduleId }) => scheduleId),
    [firstPaged.scheduleId],
  );
  assert.ok(pagedFirst.nextCursor !== undefined);
  await reviseLabel(enteringPaged, "Paged");
  await reviseLabel(leavingPaged);
  const pagedSecond = await requestQueueScheduleList(
    installation.env,
    1,
    pagedFirst.nextCursor,
    "disabled",
    "Paged",
  );
  assert.deepEqual(
    pagedSecond.schedules.map(({ scheduleId, currentRevision, label }) => [
      scheduleId,
      currentRevision,
      label,
    ]),
    [[enteringPaged.scheduleId, enteringPaged.revision, "Paged"]],
  );
  assert.equal(pagedSecond.hasMore, false);
  const removed = noFilter.schedules.find(
    ({ scheduleId }) => scheduleId === leavingPaged.scheduleId,
  );
  assert.ok(removed !== undefined);
  const currentRemoved = (
    await requestQueueScheduleList(installation.env, 50)
  ).schedules.find(({ scheduleId }) => scheduleId === leavingPaged.scheduleId);
  assert.ok(currentRemoved !== undefined);
  assert.equal(currentRemoved.currentRevision, leavingPaged.revision);
  assert.equal(Object.hasOwn(currentRemoved, "label"), false);

  const json = await runCommand(
    ["schedule", "list", "--status", everyStatus, "--label", "Café", "--json"],
    installation.env,
  );
  assert.equal(json.code, 0, json.stderr);
  const jsonSchedules = (
    JSON.parse(json.stdout) as {
      readonly schedules: readonly {
        readonly scheduleId: string;
        readonly label?: string;
      }[];
    }
  ).schedules;
  assert.deepEqual(
    jsonSchedules.map(({ scheduleId }) => scheduleId),
    expectedExactIds,
  );
  assert.deepEqual(jsonSchedules, exact.schedules);

  const human = await runCommand(
    ["schedule", "list", "--status", everyStatus, "--label", "Café"],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  const humanIds = human.stdout
    .split("\n")
    .filter((line) => line.startsWith("Schedule "))
    .map((line) => line.split(" ")[1]);
  assert.deepEqual(humanIds, expectedExactIds);
  assert.match(human.stdout, /label="Café"/u);

  for (const [index, label] of ["--json", "--help"].entries()) {
    const optionLikeJson = await runCommand(
      ["schedule", "list", "--label", label, "--json"],
      installation.env,
    );
    assert.equal(optionLikeJson.code, 0, optionLikeJson.stderr);
    const optionLikeBody = JSON.parse(optionLikeJson.stdout) as {
      readonly schedules: readonly {
        readonly scheduleId: string;
        readonly label?: string;
      }[];
    };
    assert.deepEqual(optionLikeBody.schedules, [
      {
        ...noFilter.schedules.find(
          ({ scheduleId }) => scheduleId === optionLike[index]?.scheduleId,
        )!,
        label,
      },
    ]);

    const optionLikeHuman = await runCommand(
      ["schedule", "list", "--label", label],
      installation.env,
    );
    assert.equal(optionLikeHuman.code, 0, optionLikeHuman.stderr);
    assert.match(
      optionLikeHuman.stdout,
      new RegExp(optionLike[index]?.scheduleId ?? "unreachable", "u"),
    );
  }

  const unmatchedCli = await runCommand(
    ["schedule", "list", "--label", "unmatched", "--json"],
    installation.env,
  );
  assert.equal(unmatchedCli.code, 0, unmatchedCli.stderr);
  assert.deepEqual(
    (
      JSON.parse(unmatchedCli.stdout) as {
        readonly schedules: readonly unknown[];
      }
    ).schedules,
    [],
  );
  const unmatchedHuman = await runCommand(
    ["schedule", "list", "--label", "unmatched"],
    installation.env,
  );
  assert.equal(unmatchedHuman.code, 0, unmatchedHuman.stderr);
  assert.doesNotMatch(unmatchedHuman.stdout, /^Schedule /mu);
  assert.match(unmatchedHuman.stdout, /Has more: false/u);
  assert.match(unmatchedHuman.stdout, /result is complete/u);
  for (const args of [
    ["schedule", "list", "--label", "", "--json"],
    ["schedule", "list", "--label", "x".repeat(257), "--json"],
    ["schedule", "list", "--label", "one", "--label", "two", "--json"],
  ]) {
    const invalid = await runCommand(args, installation.env);
    assert.equal(invalid.code, 2);
    const body = JSON.parse(invalid.stderr) as {
      readonly error: { readonly code: string; readonly nextAction: string };
    };
    assert.match(
      body.error.code,
      /PROTOCOL_REQUEST_INVALID|CLI_USAGE_INVALID/u,
    );
    assert.ok(body.error.nextAction.length > 0);
  }
});

test("Schedule list shortens rich pages at the protocol frame and continues from the exact last row", async (t) => {
  const installation = await createInstallation();
  let daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  await stopDaemon(daemon);

  const definitionId = `frame-definition-${"d".repeat(290_000)}`;
  const scheduleIds = Array.from(
    { length: 8 },
    (_, index) => `frame-schedule-${String(index).padStart(2, "0")}`,
  );
  const schedulePayload = {
    label: "Frame Label",
    definitionId,
    triggerInput: null,
    timeZone: "UTC",
    cron: "0 9 * * *",
    latePolicy: "skip" as const,
  };
  const database = new DatabaseSync(installation.databasePath);
  try {
    database.exec("PRAGMA foreign_keys = ON");
    database
      .prepare(
        `INSERT INTO definitions (
           definition_id, current_revision, status, created_at, updated_at,
           archived_at
         ) VALUES (?, 1, 'disabled', '2026-08-01T00:00:00.000Z',
                   '2026-08-01T00:00:00.000Z', NULL)`,
      )
      .run(definitionId);
    database
      .prepare(
        `INSERT INTO definition_revisions (
           definition_id, revision, created_at, command_executable,
           command_arguments_json, command_working_directory,
           trigger_input_schema_json, trigger_input_byte_limit,
           attempt_output_byte_limit, result_artifact_byte_limit,
           retry_policy_json, execution_timeout_ms, concurrency_key,
           definition_snapshot_hash
         ) VALUES (?, 1, '2026-08-01T00:00:00.000Z', '/bin/sh', '[]', '/tmp',
                   'true', 1024, 1024, 1024, '{"maxAttempts":1}', NULL, NULL,
                   'frame-definition-snapshot')`,
      )
      .run(definitionId);
    const insertSchedule = database.prepare(
      `INSERT INTO schedules (
         schedule_id, current_revision, status, created_at, updated_at,
         archived_at, completed_at, completion_occurrence_id,
         accounting_frontier_at
       ) VALUES (?, 1, 'disabled', '2026-08-01T00:00:00.000Z',
                 '2026-08-01T00:00:00.000Z', NULL, NULL, NULL, NULL)`,
    );
    const insertRevision = database.prepare(
      `INSERT INTO schedule_revisions (
         schedule_id, revision, created_at, label, definition_id,
         trigger_input_json, time_zone, schedule_kind, at_utc, cron,
         late_policy, schedule_snapshot_hash
       ) VALUES (?, 1, '2026-08-01T00:00:00.000Z', ?, ?, 'null', 'UTC',
                 'cron', NULL, '0 9 * * *', 'skip', ?)`,
    );
    const scheduleHash = hashScheduleApplyPayload(schedulePayload);
    for (const scheduleId of scheduleIds) {
      insertSchedule.run(scheduleId);
      insertRevision.run(
        scheduleId,
        schedulePayload.label,
        definitionId,
        scheduleHash,
      );
    }
  } finally {
    database.close();
  }

  daemon = startDaemon(installation);
  await waitForSocket(installation.socketPath, daemon);
  const traversed: string[] = [];
  let cursor: string | undefined;
  let pageCount = 0;
  do {
    const raw = await exchangeProtocolFrame(
      installation.socketPath,
      Buffer.from(
        `${JSON.stringify({
          protocolVersion: 1,
          operation: "schedule list",
          status: "disabled",
          label: schedulePayload.label,
          limit: 8,
          ...(cursor === undefined ? {} : { cursor }),
        })}\n`,
      ),
    );
    assert.ok(raw.byteLength <= PROTOCOL_FRAME_BYTES + 1);
    const response = JSON.parse(raw.toString("utf8")) as {
      readonly ok: boolean;
      readonly result: {
        readonly schedules: readonly { readonly scheduleId: string }[];
        readonly hasMore: boolean;
        readonly nextCursor?: string;
        readonly nextAction: string;
      };
    };
    assert.equal(response.ok, true);
    assert.ok(response.result.schedules.length > 0);
    if (pageCount === 0) {
      assert.ok(response.result.schedules.length < scheduleIds.length);
      assert.equal(response.result.hasMore, true);
    }
    traversed.push(
      ...response.result.schedules.map(({ scheduleId }) => scheduleId),
    );
    cursor = response.result.nextCursor;
    if (response.result.hasMore) {
      assert.ok(cursor !== undefined);
      assert.equal(response.result.nextAction.includes(cursor), true);
      assert.equal(
        response.result.nextAction.includes(schedulePayload.label),
        false,
      );
      assert.match(response.result.nextAction, /same Schedule list query/u);
      const decoded = JSON.parse(
        Buffer.from(cursor, "base64").toString("utf8"),
      ) as { readonly labelHash?: string };
      assert.equal(
        decoded.labelHash,
        createHash("sha256")
          .update(schedulePayload.label, "utf8")
          .digest("hex"),
      );
    } else {
      assert.equal(cursor, undefined);
    }
    pageCount += 1;
  } while (cursor !== undefined);

  assert.ok(pageCount > 1);
  assert.deepEqual(traversed, scheduleIds);
  assert.equal(new Set(traversed).size, scheduleIds.length);
});

test("Schedule Labels validate and round-trip through production protocol and real CLI", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: process.execPath,
        arguments: ["--version"],
        workingDirectory: tmpdir(),
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  const schedulePath = join(installation.root, "labeled-schedule.json");
  const content = {
    definitionId: definition.definitionId,
    triggerInput: { message: "scheduled" },
    timeZone: "UTC",
    cron: "0 9 * * *",
  } as const;
  await writeFile(schedulePath, JSON.stringify(content), "utf8");
  const createdCli = await runCommand(
    ["schedule", "apply", schedulePath, "--json"],
    installation.env,
  );
  assert.equal(createdCli.code, 0, createdCli.stderr);
  const scheduleId = (
    JSON.parse(createdCli.stdout) as {
      readonly result: { readonly scheduleId: string };
    }
  ).result.scheduleId;

  const legacyInspect = await requestQueueScheduleInspect(
    installation.env,
    scheduleId,
  );
  assert.equal(Object.hasOwn(legacyInspect, "label"), false);
  assert.equal(
    Object.hasOwn(
      (await requestQueueScheduleExport(installation.env, scheduleId)).schedule,
      "label",
    ),
    false,
  );
  const unnamedHuman = await runCommand(
    ["schedule", "inspect", scheduleId],
    installation.env,
  );
  assert.equal(unnamedHuman.code, 0, unnamedHuman.stderr);
  assert.match(unnamedHuman.stdout, /^Label: \(unnamed\)$/mu);
  const unnamedJson = await runCommand(
    ["schedule", "inspect", scheduleId, "--json"],
    installation.env,
  );
  assert.equal(unnamedJson.code, 0, unnamedJson.stderr);
  assert.equal(
    Object.hasOwn(
      (JSON.parse(unnamedJson.stdout) as { schedule: object }).schedule,
      "label",
    ),
    false,
  );

  const label = '(unnamed)\n"quoted"\u202e';
  await writeFile(
    schedulePath,
    JSON.stringify({
      scheduleId,
      baseRevision: 1,
      label,
      ...content,
    }),
    "utf8",
  );
  const labeledCli = await runCommand(
    ["schedule", "apply", schedulePath, "--json"],
    installation.env,
  );
  assert.equal(labeledCli.code, 0, labeledCli.stderr);
  assert.equal(
    (JSON.parse(labeledCli.stdout) as { result: { revision: number } }).result
      .revision,
    2,
  );

  const labeled = await requestQueueScheduleInspect(
    installation.env,
    scheduleId,
    2,
  );
  assert.equal(labeled.label, label);
  assert.equal(
    (await requestQueueScheduleExport(installation.env, scheduleId, 2)).schedule
      .label,
    label,
  );
  const labeledExport = await runCommand(
    ["schedule", "export", scheduleId, "2"],
    installation.env,
  );
  assert.equal(labeledExport.code, 0, labeledExport.stderr);
  assert.equal(
    (JSON.parse(labeledExport.stdout) as { readonly label: string }).label,
    label,
  );
  const labeledJson = await runCommand(
    ["schedule", "inspect", scheduleId, "2", "--json"],
    installation.env,
  );
  assert.equal(labeledJson.code, 0, labeledJson.stderr);
  assert.equal(
    (JSON.parse(labeledJson.stdout) as { schedule: { label: string } }).schedule
      .label,
    label,
  );
  const labeledHuman = await runCommand(
    ["schedule", "inspect", scheduleId, "2"],
    installation.env,
  );
  assert.equal(labeledHuman.code, 0, labeledHuman.stderr);
  assert.ok(
    labeledHuman.stdout.includes('Label: "(unnamed)\\n\\"quoted\\"\\u202e"\n'),
    labeledHuman.stdout,
  );
  const labeledList = await requestQueueScheduleList(installation.env, 50);
  assert.equal(labeledList.schedules[0]?.label, label);
  assert.equal(labeledList.schedules[0]?.definitionId, definition.definitionId);
  assert.equal(labeledList.schedules[0]?.cron, "0 9 * * *");
  assert.equal(Object.hasOwn(labeledList.schedules[0] ?? {}, "at"), false);
  const labeledListHuman = await runCommand(
    ["schedule", "list"],
    installation.env,
  );
  assert.equal(labeledListHuman.code, 0, labeledListHuman.stderr);
  assert.ok(
    labeledListHuman.stdout.includes('label="(unnamed)\\n\\"quoted\\"\\u202e"'),
    labeledListHuman.stdout,
  );
  const labeledListJson = await runCommand(
    ["schedule", "list", "--json"],
    installation.env,
  );
  assert.equal(labeledListJson.code, 0, labeledListJson.stderr);
  assert.equal(
    (
      JSON.parse(labeledListJson.stdout) as {
        readonly schedules: readonly { readonly label?: string }[];
      }
    ).schedules[0]?.label,
    label,
  );

  const converged = await requestQueueScheduleApply(installation.env, {
    scheduleId,
    baseRevision: 1,
    label,
    ...content,
  });
  assert.equal(converged.changed, false);
  assert.equal(converged.revision, 2);
  await assert.rejects(
    requestQueueScheduleApply(installation.env, {
      scheduleId,
      baseRevision: 1,
      label: "stale different label",
      ...content,
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "SCHEDULE_UPDATE_REJECTED",
  );

  const removed = await requestQueueScheduleApply(installation.env, {
    scheduleId,
    baseRevision: 2,
    ...content,
  });
  assert.equal(removed.revision, 3);
  assert.equal(
    Object.hasOwn(
      await requestQueueScheduleInspect(installation.env, scheduleId),
      "label",
    ),
    false,
  );
  assert.equal(
    Object.hasOwn(
      (await requestQueueScheduleExport(installation.env, scheduleId)).schedule,
      "label",
    ),
    false,
  );
  assert.equal(
    Object.hasOwn(
      (await requestQueueScheduleList(installation.env, 50)).schedules[0] ?? {},
      "label",
    ),
    false,
  );

  const boundary = "é".repeat(128);
  const boundaryApply = await requestQueueScheduleApply(installation.env, {
    scheduleId,
    baseRevision: 3,
    label: boundary,
    ...content,
  });
  assert.equal(boundaryApply.revision, 4);
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, scheduleId)).label,
    boundary,
  );

  const invalidLabels: readonly unknown[] = [
    "",
    " \t\n\u3000",
    "\u0085",
    "\ud800",
    "contains\0null",
    "é".repeat(129),
    null,
  ];
  for (const [index, invalidLabel] of invalidLabels.entries()) {
    const responseBytes = await exchangeProtocolFrame(
      installation.socketPath,
      Buffer.from(
        `${JSON.stringify({
          protocolVersion: 1,
          requestId: `invalid-label-${index}`,
          operation: "schedule apply",
          schedule: {
            scheduleId,
            baseRevision: 4,
            label: invalidLabel,
            ...content,
          },
        })}\n`,
        "utf8",
      ),
    );
    const response = JSON.parse(responseBytes.toString("utf8")) as {
      readonly ok: boolean;
      readonly error: {
        readonly code: string;
        readonly evidence: { readonly path: string };
        readonly nextAction: string;
      };
    };
    assert.equal(response.ok, false);
    assert.equal(response.error.code, "SCHEDULE_APPLY_INVALID");
    assert.equal(response.error.evidence.path, "/label");
    assert.ok(response.error.nextAction.length > 0);
    assert.ok(responseBytes.byteLength < 2_048);
  }

  await writeFile(
    schedulePath,
    JSON.stringify({
      scheduleId,
      baseRevision: 4,
      label: null,
      ...content,
    }),
    "utf8",
  );
  const invalidCli = await runCommand(
    ["schedule", "apply", schedulePath, "--json"],
    installation.env,
  );
  assert.equal(invalidCli.code, 2);
  const invalidCliError = JSON.parse(invalidCli.stderr) as {
    readonly error: {
      readonly code: string;
      readonly evidence: { readonly path: string };
      readonly nextAction: string;
    };
  };
  assert.equal(invalidCliError.error.code, "SCHEDULE_APPLY_INVALID");
  assert.equal(invalidCliError.error.evidence.path, "/label");
  assert.ok(invalidCliError.error.nextAction.length > 0);
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, scheduleId))
      .currentRevision,
    4,
  );

  const scheduleEvents = (
    await requestQueueEventCatchUp(installation.env, 50)
  ).events.filter((event) => event.scheduleId === scheduleId);
  assert.deepEqual(
    scheduleEvents.map(({ eventCode }) => eventCode),
    [
      "SCHEDULE_APPLIED",
      "SCHEDULE_APPLIED",
      "SCHEDULE_APPLIED",
      "SCHEDULE_APPLIED",
    ],
  );
  assert.ok(
    scheduleEvents.every((event) => !Object.hasOwn(event.details, "label")),
  );
});

test("controlled daemon Scheduler completion is observable through protocol, CLI, events, and restart", async (t) => {
  const installation = await createInstallation(controlledClockConfiguration());
  const clock = new ControlledClock(new Date("2026-08-01T12:29:00.000Z"));
  let controller = new AbortController();
  let releaseRecovery: (() => void) | undefined;
  let daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  t.after(async () => {
    releaseRecovery?.();
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForInProcessSocket(installation.socketPath);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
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
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const scheduleLabel = '  On-time "Schedule" e\u0301  ';
  const schedule = await requestQueueScheduleApply(installation.env, {
    label: scheduleLabel,
    definitionId: definition.definitionId,
    triggerInput: { count: 7 },
    timeZone: "UTC",
    at: "2026-08-01T12:30:00.000Z",
    latePolicy: "fire_once",
  });
  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);

  const missedDefinition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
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
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    missedDefinition.definitionId,
  );
  const missedSchedule = await requestQueueScheduleApply(installation.env, {
    definitionId: missedDefinition.definitionId,
    triggerInput: { count: 8 },
    timeZone: "UTC",
    at: "2026-08-01T12:30:00.000Z",
    latePolicy: "skip",
  });
  await requestQueueScheduleEnable(installation.env, missedSchedule.scheduleId);
  await requestQueueDefinitionDisable(
    installation.env,
    missedDefinition.definitionId,
  );

  clock.set("2026-08-01T12:30:45.000Z");
  let completed = await requestQueueScheduleInspect(
    installation.env,
    schedule.scheduleId,
  );
  for (
    let attempt = 0;
    completed.status !== "completed" && attempt < 30;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    completed = await requestQueueScheduleInspect(
      installation.env,
      schedule.scheduleId,
    );
  }
  assert.equal(completed.status, "completed");
  assert.equal(completed.completion?.occurrence.status, "fired");
  assert.equal(completed.completion?.occurrence.latenessMs, 0);
  const jobId = completed.completion?.occurrence.jobId;
  assert.ok(jobId !== null && jobId !== undefined);

  const missed = await requestQueueScheduleInspect(
    installation.env,
    missedSchedule.scheduleId,
  );
  assert.equal(missed.status, "completed");
  assert.equal(missed.completion?.occurrence.status, "missed");
  assert.equal(missed.completion?.occurrence.missReason, "definition_disabled");
  assert.equal(missed.completion?.occurrence.jobId, null);
  assert.equal(missed.completion?.occurrence.latenessMs, 0);

  const inspection = await requestQueueJobInspect(installation.env, jobId);
  assert.equal(inspection.job.label, scheduleLabel);
  assert.deepEqual(inspection.job.origin, {
    kind: "schedule",
    scheduleId: schedule.scheduleId,
    scheduleRevision: 1,
    occurrenceId: completed.completion?.occurrence.occurrenceId,
    scheduledAt: "2026-08-01T12:30:00.000Z",
    localMinute: "2026-08-01T12:30",
    timeZone: "UTC",
    latenessMs: 0,
  });
  const inspectJson = await runCommand(
    ["schedule", "inspect", schedule.scheduleId, "--json"],
    installation.env,
  );
  assert.equal(inspectJson.code, 0, inspectJson.stderr);
  assert.deepEqual(
    (JSON.parse(inspectJson.stdout) as { readonly schedule: unknown }).schedule,
    completed,
  );
  const inspectHuman = await runCommand(
    ["schedule", "inspect", schedule.scheduleId],
    installation.env,
  );
  assert.equal(inspectHuman.code, 0, inspectHuman.stderr);
  assert.match(inspectHuman.stdout, /status=completed/u);
  assert.match(
    inspectHuman.stdout,
    new RegExp(`Occurrence: ${completed.completion?.occurrence.occurrenceId}`),
  );
  assert.match(inspectHuman.stdout, new RegExp(`job=${jobId}`));
  const missedInspectJson = await runCommand(
    ["schedule", "inspect", missedSchedule.scheduleId, "--json"],
    installation.env,
  );
  assert.equal(missedInspectJson.code, 0, missedInspectJson.stderr);
  assert.deepEqual(
    (JSON.parse(missedInspectJson.stdout) as { readonly schedule: unknown })
      .schedule,
    missed,
  );
  const missedInspectHuman = await runCommand(
    ["schedule", "inspect", missedSchedule.scheduleId],
    installation.env,
  );
  assert.equal(missedInspectHuman.code, 0, missedInspectHuman.stderr);
  assert.match(missedInspectHuman.stdout, /status=completed/u);
  assert.match(missedInspectHuman.stdout, /missed/u);
  assert.match(missedInspectHuman.stdout, /reason=definition_disabled/u);
  assert.doesNotMatch(missedInspectHuman.stdout, / job=/u);

  const listed = await requestQueueScheduleList(installation.env, 50);
  const completedListRow = listed.schedules.find(
    ({ scheduleId }) => scheduleId === schedule.scheduleId,
  );
  assert.deepEqual(completedListRow?.completion, completed.completion);
  assert.equal(completedListRow?.label, scheduleLabel);
  assert.equal(completedListRow?.definitionId, definition.definitionId);
  assert.equal(completedListRow?.at, "2026-08-01T12:30:00.000Z");
  assert.equal(Object.hasOwn(completedListRow ?? {}, "cron"), false);
  assert.equal(completedListRow?.timeZone, "UTC");
  assert.equal(completedListRow?.latePolicy, "fire_once");
  const missedListRow = listed.schedules.find(
    ({ scheduleId }) => scheduleId === missedSchedule.scheduleId,
  );
  assert.equal(missedListRow?.status, "completed");
  assert.equal(Object.hasOwn(missedListRow ?? {}, "label"), false);
  assert.equal(missedListRow?.definitionId, missedDefinition.definitionId);
  const listJson = await runCommand(
    ["schedule", "list", "--json"],
    installation.env,
  );
  assert.equal(listJson.code, 0, listJson.stderr);
  assert.deepEqual(
    (
      JSON.parse(listJson.stdout) as {
        readonly schedules: readonly {
          readonly scheduleId: string;
          readonly completion: unknown;
        }[];
      }
    ).schedules.find(({ scheduleId }) => scheduleId === schedule.scheduleId)
      ?.completion,
    completed.completion,
  );
  const listHuman = await runCommand(["schedule", "list"], installation.env);
  assert.equal(listHuman.code, 0, listHuman.stderr);
  assert.match(
    listHuman.stdout,
    new RegExp(
      `status=completed occurrence=${completed.completion?.occurrence.occurrenceId} job=${jobId}`,
    ),
  );
  assert.match(
    listHuman.stdout,
    /label="  On-time \\"Schedule\\" é  ".*at=2026-08-01T12:30:00\.000Z timeZone=UTC latePolicy=fire_once/u,
  );
  const jobHuman = await runCommand(
    ["job", "inspect", jobId],
    installation.env,
  );
  assert.equal(jobHuman.code, 0, jobHuman.stderr);
  assert.match(jobHuman.stdout, /  Label: "  On-time \\"Schedule\\" é  "/u);
  assert.match(
    jobHuman.stdout,
    new RegExp(
      `Origin: Schedule ${schedule.scheduleId}\\n` +
        `    Revision: 1\\n` +
        `    Occurrence:`,
    ),
  );

  const events = await requestQueueEventCatchUp(installation.env, 50);
  const occurrenceEvents = events.events.filter(
    (event) =>
      event.occurrenceId === completed.completion?.occurrence.occurrenceId,
  );
  assert.deepEqual(
    occurrenceEvents.map(({ eventCode }) => eventCode),
    ["SCHEDULE_OCCURRENCE_FIRED", "JOB_QUEUED"],
  );
  assert.ok(
    occurrenceEvents.every(
      (event) =>
        event.scheduleId === schedule.scheduleId &&
        event.scheduleRevision === 1 &&
        event.jobId === jobId &&
        !Object.hasOwn(event.details, "label"),
    ),
  );
  const missedOccurrenceEvents = events.events.filter(
    (event) =>
      event.occurrenceId === missed.completion?.occurrence.occurrenceId,
  );
  assert.deepEqual(
    missedOccurrenceEvents.map(({ eventCode }) => eventCode),
    ["SCHEDULE_OCCURRENCE_MISSED"],
  );
  assert.equal(
    missedOccurrenceEvents[0]?.scheduleId,
    missedSchedule.scheduleId,
  );
  assert.equal(missedOccurrenceEvents[0]?.jobId, undefined);
  assert.equal(
    missedOccurrenceEvents[0]?.details.missReason,
    "definition_disabled",
  );

  const recoveryBarrierSchedule = await requestQueueScheduleApply(
    installation.env,
    {
      definitionId: definition.definitionId,
      triggerInput: { count: 9 },
      timeZone: "UTC",
      at: "2026-08-01T12:32:00.000Z",
      latePolicy: "fire_once",
    },
  );
  await requestQueueScheduleEnable(
    installation.env,
    recoveryBarrierSchedule.scheduleId,
  );

  controller.abort();
  await daemon;
  controller = new AbortController();
  clock.set("2026-08-01T12:32:30.000Z");
  let markRecoveryEntered!: () => void;
  const recoveryEntered = new Promise<void>((resolve) => {
    markRecoveryEntered = resolve;
  });
  const recoveryBlocked = new Promise<void>((resolve) => {
    releaseRecovery = resolve;
  });
  daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    recoverAttempts: async () => {
      markRecoveryEntered();
      await recoveryBlocked;
    },
    stopSignal: controller.signal,
  });
  await waitForInProcessSocket(installation.socketPath);
  await recoveryEntered;
  const whileRecovering = await requestQueueScheduleInspect(
    installation.env,
    recoveryBarrierSchedule.scheduleId,
  );
  assert.equal(whileRecovering.status, "enabled");
  assert.equal(whileRecovering.completion, null);
  releaseRecovery?.();
  releaseRecovery = undefined;
  let afterRecovery = await requestQueueScheduleInspect(
    installation.env,
    recoveryBarrierSchedule.scheduleId,
  );
  for (
    let attempt = 0;
    afterRecovery.status !== "completed" && attempt < 30;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    afterRecovery = await requestQueueScheduleInspect(
      installation.env,
      recoveryBarrierSchedule.scheduleId,
    );
  }
  assert.equal(afterRecovery.status, "completed");
  assert.equal(afterRecovery.completion?.occurrence.status, "fired");
  assert.equal(afterRecovery.completion?.occurrence.latenessMs, 0);
  const recoveryJobId = afterRecovery.completion?.occurrence.jobId;
  assert.ok(recoveryJobId !== null && recoveryJobId !== undefined);
  const recoveryJob = await requestQueueJobInspect(
    installation.env,
    recoveryJobId,
  );
  assert.equal(Object.hasOwn(recoveryJob.job, "label"), false);
  const recoveryJobHuman = await runCommand(
    ["job", "inspect", recoveryJobId],
    installation.env,
  );
  assert.equal(recoveryJobHuman.code, 0, recoveryJobHuman.stderr);
  assert.match(recoveryJobHuman.stdout, /  Label: \(unnamed\)/u);

  const afterRestart = await requestQueueScheduleInspect(
    installation.env,
    schedule.scheduleId,
  );
  assert.equal(
    afterRestart.completion?.occurrence.occurrenceId,
    completed.completion?.occurrence.occurrenceId,
  );
  assert.equal(
    (await requestQueueJobInspect(installation.env, jobId)).job.label,
    scheduleLabel,
  );
  const missedAfterRestart = await requestQueueScheduleInspect(
    installation.env,
    missedSchedule.scheduleId,
  );
  assert.equal(
    missedAfterRestart.completion?.occurrence.occurrenceId,
    missed.completion?.occurrence.occurrenceId,
  );
  assert.equal(
    missedAfterRestart.completion?.occurrence.missReason,
    "definition_disabled",
  );
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const count = (table: string): number =>
      (
        database.prepare(`SELECT count(*) AS count FROM ${table}`).get() as {
          readonly count: number;
        }
      ).count;
    assert.equal(count("schedule_occurrences"), 3);
    assert.equal(count("jobs"), 2);
  } finally {
    database.close();
  }
  for (const scheduledJobId of [
    jobId,
    afterRecovery.completion?.occurrence.jobId,
  ]) {
    if (scheduledJobId === null || scheduledJobId === undefined) continue;
    let state = (await requestQueueJobInspect(installation.env, scheduledJobId))
      .job.state;
    for (
      let attempt = 0;
      state === "queued" || state === "running";
      attempt += 1
    ) {
      assert.ok(attempt < 50, `Job ${scheduledJobId} did not become terminal`);
      await new Promise((resolve) => setTimeout(resolve, 100));
      state = (await requestQueueJobInspect(installation.env, scheduledJobId))
        .job.state;
    }
  }
  await new Promise((resolve) => setTimeout(resolve, 100));
});

test("startup catch-up finds sparse annual and IANA DST Occurrences before readiness", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date("2026-01-02T00:00:30.000Z"));
  let controller = new AbortController();
  let releaseRecovery: (() => void) | undefined;
  let daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  t.after(async () => {
    releaseRecovery?.();
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForInProcessSocket(installation.socketPath);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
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
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const annual = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "UTC",
    cron: "0 0 1 1 *",
    latePolicy: "skip",
  });
  const spring = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { count: 2 },
    timeZone: "America/New_York",
    cron: "30 2 8 3 *",
    latePolicy: "skip",
  });
  const autumn = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { count: 3 },
    timeZone: "America/New_York",
    cron: "30 1 1 11 *",
    latePolicy: "skip",
  });
  for (const schedule of [annual, spring, autumn]) {
    await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  }

  controller.abort();
  await daemon;
  controller = new AbortController();
  clock.set("2027-01-02T00:00:30.000Z");
  let markRecoveryEntered!: () => void;
  const recoveryEntered = new Promise<void>((resolve) => {
    markRecoveryEntered = resolve;
  });
  const recoveryBlocked = new Promise<void>((resolve) => {
    releaseRecovery = resolve;
  });
  daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    recoverAttempts: async () => {
      markRecoveryEntered();
      await recoveryBlocked;
    },
    stopSignal: controller.signal,
  });
  await waitForInProcessSocket(installation.socketPath);
  await recoveryEntered;

  const recovering = await requestQueueStatus(installation.env);
  assert.equal(recovering.queue.state, "recovering");
  assert.equal(recovering.recovery.phase, "reconciling_attempts");
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, annual.scheduleId))
      .completion,
    null,
  );
  assert.equal(
    (await requestQueueEventCatchUp(installation.env, 200)).events.filter(
      (event) => event.eventCode.startsWith("SCHEDULE_OCCURRENCE_"),
    ).length,
    0,
  );
  await assert.rejects(
    requestQueueTrigger(
      installation.env,
      definition.definitionId,
      "catch-up-recovery-barrier",
      { count: 4 },
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_RECOVERING",
  );

  releaseRecovery?.();
  releaseRecovery = undefined;
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if ((await requestQueueStatus(installation.env)).queue.state === "ready") {
      break;
    }
    assert.ok(
      attempt < 99,
      "Queue did not become ready after Schedule catch-up",
    );
    await new Promise((resolve) => setTimeout(resolve, 10));
  }

  const occurrenceEvents = (
    await requestQueueEventCatchUp(installation.env, 200)
  ).events.filter((event) => event.eventCode === "SCHEDULE_OCCURRENCE_MISSED");
  assert.deepEqual(
    occurrenceEvents.map((event) => ({
      scheduleId: event.scheduleId,
      scheduledAt: event.details.scheduledAt,
      localMinute: event.details.localMinute,
      timeZone: event.details.timeZone,
      accountedAt: event.details.accountedAt,
      latenessMs: event.details.latenessMs,
      missReason: event.details.missReason,
    })),
    [
      {
        scheduleId: autumn.scheduleId,
        scheduledAt: "2026-11-01T05:30:00.000Z",
        localMinute: "2026-11-01T01:30",
        timeZone: "America/New_York",
        accountedAt: "2027-01-02T00:00:30.000Z",
        latenessMs: 5_337_030_000,
        missReason: "late_policy_skip",
      },
      {
        scheduleId: annual.scheduleId,
        scheduledAt: "2027-01-01T00:00:00.000Z",
        localMinute: "2027-01-01T00:00",
        timeZone: "UTC",
        accountedAt: "2027-01-02T00:00:30.000Z",
        latenessMs: 86_430_000,
        missReason: "late_policy_skip",
      },
    ],
  );
  assert.ok(
    occurrenceEvents.every(
      (event) =>
        event.scheduleId !== spring.scheduleId && event.jobId === undefined,
    ),
  );
  assert.equal(
    (await requestQueueStatus(installation.env)).queue.state,
    "ready",
  );
});

test("production protocol exposes overlap-skipped evidence while an unrelated Schedule fires", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date("2026-08-01T16:00:30.000Z"));
  const controller = new AbortController();
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  t.after(async () => {
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForInProcessSocket(installation.socketPath);

  const blockingDefinition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: process.execPath,
        arguments: ["-e", "setTimeout(() => process.exit(0), 5000)"],
        workingDirectory: tmpdir(),
      },
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    blockingDefinition.definitionId,
  );
  const blockedSchedule = await requestQueueScheduleApply(installation.env, {
    definitionId: blockingDefinition.definitionId,
    triggerInput: {},
    timeZone: "UTC",
    cron: "* * * * *",
  });
  await requestQueueScheduleEnable(
    installation.env,
    blockedSchedule.scheduleId,
  );

  const unrelatedDefinition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: tmpdir(),
      },
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    unrelatedDefinition.definitionId,
  );
  const unrelatedSchedule = await requestQueueScheduleApply(installation.env, {
    definitionId: unrelatedDefinition.definitionId,
    triggerInput: {},
    timeZone: "UTC",
    cron: "1 16 * * *",
  });
  await requestQueueScheduleEnable(
    installation.env,
    unrelatedSchedule.scheduleId,
  );

  let events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  for (
    let attempt = 0;
    !events.some(
      (event) =>
        event.scheduleId === blockedSchedule.scheduleId &&
        event.eventCode === "SCHEDULE_OCCURRENCE_FIRED",
    ) && attempt < 30;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  }
  const first = events.find(
    (event) =>
      event.scheduleId === blockedSchedule.scheduleId &&
      event.eventCode === "SCHEDULE_OCCURRENCE_FIRED",
  );
  assert.ok(first?.jobId !== undefined);
  let blocker = await requestQueueJobInspect(installation.env, first.jobId);
  for (
    let attempt = 0;
    blocker.job.state === "queued" && attempt < 30;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 25));
    blocker = await requestQueueJobInspect(installation.env, first.jobId);
  }
  assert.equal(blocker.job.state, "running");

  const revisedBlockedSchedule = await requestQueueScheduleApply(
    installation.env,
    {
      scheduleId: blockedSchedule.scheduleId,
      baseRevision: 1,
      definitionId: blockingDefinition.definitionId,
      triggerInput: {},
      timeZone: "UTC",
      at: "2026-08-01T16:01:00.000Z",
    },
  );
  assert.equal(revisedBlockedSchedule.revision, 2);

  clock.set("2026-08-01T16:01:30.000Z");
  for (
    let attempt = 0;
    (!events.some(
      (event) =>
        event.scheduleId === blockedSchedule.scheduleId &&
        event.eventCode === "SCHEDULE_OCCURRENCE_OVERLAP_SKIPPED",
    ) ||
      !events.some(
        (event) =>
          event.scheduleId === unrelatedSchedule.scheduleId &&
          event.eventCode === "SCHEDULE_OCCURRENCE_FIRED",
      )) &&
    attempt < 40;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  }
  const skipped = events.find(
    (event) =>
      event.scheduleId === blockedSchedule.scheduleId &&
      event.eventCode === "SCHEDULE_OCCURRENCE_OVERLAP_SKIPPED",
  );
  assert.deepEqual(skipped?.details.overlapBlocker, {
    jobId: first.jobId,
    state: "running",
    executionHold: null,
  });
  assert.equal(skipped?.jobId, undefined);
  const completed = await requestQueueScheduleInspect(
    installation.env,
    blockedSchedule.scheduleId,
  );
  assert.equal(completed.status, "completed");
  assert.equal(completed.completion?.occurrence.status, "overlap_skipped");
  assert.deepEqual(completed.completion?.occurrence.overlapBlocker, {
    jobId: first.jobId,
    state: "running",
    executionHold: null,
  });
  const human = await runCommand(
    ["schedule", "inspect", blockedSchedule.scheduleId],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /overlap_skipped/u);
  assert.ok(human.stdout.includes(`blockerJob=${first.jobId}`));
  assert.match(human.stdout, /blockerState=running/u);
  assert.ok(
    events.some(
      (event) =>
        event.scheduleId === unrelatedSchedule.scheduleId &&
        event.eventCode === "SCHEDULE_OCCURRENCE_FIRED" &&
        event.jobId !== undefined,
    ),
  );

  for (
    let attempt = 0;
    blocker.job.state === "running" && attempt < 70;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    blocker = await requestQueueJobInspect(installation.env, first.jobId);
  }
  assert.equal(blocker.job.state, "succeeded");
});

test("recurring DST Occurrences remain observable, unique across restart, and on calendar cadence", async (t) => {
  const installation = await createInstallation(controlledClockConfiguration());
  const clock = new ControlledClock(new Date("2026-11-01T05:29:00.000Z"));
  let controller = new AbortController();
  let daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  t.after(async () => {
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForInProcessSocket(installation.socketPath);

  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(3)"],
        workingDirectory: tmpdir(),
      },
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: { count: { type: "integer" } },
        required: ["count"],
        additionalProperties: false,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const schedule = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { count: 1 },
    timeZone: "America/New_York",
    cron: "30 1 * * *",
  });
  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);

  const occurrenceEvents = async () =>
    (await requestQueueEventCatchUp(installation.env, 200)).events.filter(
      (event) =>
        event.scheduleId === schedule.scheduleId &&
        event.eventCode === "SCHEDULE_OCCURRENCE_FIRED",
    );
  const waitForOccurrenceCount = async (expected: number) => {
    let events = await occurrenceEvents();
    for (
      let attempt = 0;
      events.length !== expected && attempt < 30;
      attempt += 1
    ) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      events = await occurrenceEvents();
    }
    assert.equal(events.length, expected);
    return events;
  };

  clock.set("2026-11-01T05:30:45.000Z");
  const firstEvents = await waitForOccurrenceCount(1);
  const firstEvent = firstEvents[0];
  assert.ok(firstEvent !== undefined);
  assert.equal(firstEvent.details.localMinute, "2026-11-01T01:30");
  assert.equal(firstEvent.details.timeZone, "America/New_York");
  assert.equal(firstEvent.details.scheduledAt, "2026-11-01T05:30:00.000Z");
  assert.equal(firstEvent.scheduleRevision, 1);
  assert.ok(firstEvent.jobId !== undefined);
  const firstJob = await requestQueueJobInspect(
    installation.env,
    firstEvent.jobId,
  );
  assert.deepEqual(firstJob.job.origin, {
    kind: "schedule",
    scheduleId: schedule.scheduleId,
    scheduleRevision: 1,
    occurrenceId: firstEvent.occurrenceId,
    scheduledAt: "2026-11-01T05:30:00.000Z",
    localMinute: "2026-11-01T01:30",
    timeZone: "America/New_York",
    latenessMs: 0,
  });
  const firstJobCli = await runCommand(
    ["job", "inspect", firstEvent.jobId],
    installation.env,
  );
  assert.equal(firstJobCli.code, 0, firstJobCli.stderr);
  assert.match(firstJobCli.stdout, /Local minute: 2026-11-01T01:30/u);
  assert.match(firstJobCli.stdout, /Time zone: America\/New_York/u);
  let firstJobState = firstJob.job.state;
  for (
    let attempt = 0;
    firstJobState === "queued" || firstJobState === "running";
    attempt += 1
  ) {
    assert.ok(attempt < 50, `Job ${firstEvent.jobId} did not fail`);
    await new Promise((resolve) => setTimeout(resolve, 100));
    firstJobState = (
      await requestQueueJobInspect(installation.env, firstEvent.jobId)
    ).job.state;
  }
  assert.equal(firstJobState, "failed");
  const recurringInspect = await requestQueueScheduleInspect(
    installation.env,
    schedule.scheduleId,
  );
  assert.equal(recurringInspect.status, "enabled");
  assert.equal(recurringInspect.completion, null);

  controller.abort();
  await daemon;
  controller = new AbortController();
  clock.set("2026-11-01T06:30:30.000Z");
  daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  await waitForInProcessSocket(installation.socketPath);
  await new Promise((resolve) => setTimeout(resolve, 1_100));
  assert.equal((await occurrenceEvents()).length, 1);

  clock.set("2026-11-02T06:30:30.000Z");
  const cadenceEvents = await waitForOccurrenceCount(2);
  assert.equal(cadenceEvents[1]?.details.localMinute, "2026-11-02T01:30");
  assert.equal(
    cadenceEvents[1]?.details.scheduledAt,
    "2026-11-02T06:30:00.000Z",
  );
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(
      (
        database
          .prepare(
            "SELECT count(*) AS count FROM schedule_occurrences WHERE schedule_id = ?",
          )
          .get(schedule.scheduleId) as { readonly count: number }
      ).count,
      2,
    );
  } finally {
    database.close();
  }
  for (const event of cadenceEvents) {
    assert.ok(event.jobId !== undefined);
    let state = (await requestQueueJobInspect(installation.env, event.jobId))
      .job.state;
    for (
      let attempt = 0;
      state === "queued" || state === "running";
      attempt += 1
    ) {
      assert.ok(attempt < 50, `Job ${event.jobId} did not become terminal`);
      await new Promise((resolve) => setTimeout(resolve, 100));
      state = (await requestQueueJobInspect(installation.env, event.jobId)).job
        .state;
    }
  }
  await new Promise((resolve) => setTimeout(resolve, 100));
});

test("startup catch-up stays behind recovery and fire_once exposes one late Job without a burst", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock(new Date("2026-08-01T12:00:30.000Z"));
  let controller = new AbortController();
  let daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
  });
  let releaseRecovery: (() => void) | undefined;
  t.after(async () => {
    releaseRecovery?.();
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForInProcessSocket(installation.socketPath);
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: tmpdir(),
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const historicalLabel = "Historical catch-up Label";
  const schedule = await requestQueueScheduleApply(installation.env, {
    label: historicalLabel,
    definitionId: definition.definitionId,
    triggerInput: {},
    timeZone: "UTC",
    cron: "1-3 12 * * *",
    latePolicy: "fire_once",
  });
  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  const label = '(unnamed)\n"late"\u202e';
  const revised = await requestQueueScheduleApply(installation.env, {
    scheduleId: schedule.scheduleId,
    baseRevision: 1,
    label,
    definitionId: definition.definitionId,
    triggerInput: {},
    timeZone: "UTC",
    cron: "1-3 12 * * *",
    latePolicy: "fire_once",
  });
  assert.equal(revised.revision, 2);
  assert.equal(
    (
      await requestQueueScheduleInspect(
        installation.env,
        schedule.scheduleId,
        1,
      )
    ).label,
    historicalLabel,
  );
  controller.abort();
  await daemon;

  clock.set("2026-08-01T12:04:30.000Z");
  controller = new AbortController();
  let recoveryEntered!: () => void;
  const entered = new Promise<void>((resolve) => (recoveryEntered = resolve));
  const blocked = new Promise<void>((resolve) => (releaseRecovery = resolve));
  daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    recoverAttempts: async () => {
      recoveryEntered();
      await blocked;
    },
    stopSignal: controller.signal,
  });
  await waitForInProcessSocket(installation.socketPath);
  await entered;
  const whileRecovering = (
    await requestQueueEventCatchUp(installation.env, 200)
  ).events.filter((event) => event.scheduleId === schedule.scheduleId);
  assert.equal(
    whileRecovering.some((event) =>
      event.eventCode.startsWith("SCHEDULE_OCCURRENCE_"),
    ),
    false,
  );

  releaseRecovery?.();
  releaseRecovery = undefined;
  let events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  for (
    let attempt = 0;
    events.filter(
      (event) =>
        event.scheduleId === schedule.scheduleId &&
        event.eventCode.startsWith("SCHEDULE_OCCURRENCE_"),
    ).length !== 3 && attempt < 30;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  }
  const scheduleEvents = events.filter(
    (event) => event.scheduleId === schedule.scheduleId,
  );
  const occurrenceEvents = scheduleEvents.filter((event) =>
    event.eventCode.startsWith("SCHEDULE_OCCURRENCE_"),
  );
  assert.deepEqual(
    occurrenceEvents.map((event) => [
      event.eventCode,
      event.details.localMinute,
      event.details.latenessMs,
    ]),
    [
      ["SCHEDULE_OCCURRENCE_MISSED", "2026-08-01T12:01", 210_000],
      ["SCHEDULE_OCCURRENCE_MISSED", "2026-08-01T12:02", 150_000],
      ["SCHEDULE_OCCURRENCE_FIRED", "2026-08-01T12:03", 90_000],
    ],
  );
  const queuedEvents = scheduleEvents.filter(
    (event) => event.eventCode === "JOB_QUEUED",
  );
  assert.equal(queuedEvents.length, 1);
  assert.ok(queuedEvents[0]?.jobId !== undefined);
  assert.equal(queuedEvents[0]?.scheduleRevision, 2);
  assert.ok(
    scheduleEvents.every((event) => !Object.hasOwn(event.details, "label")),
  );
  let lateJob = await requestQueueJobInspect(
    installation.env,
    queuedEvents[0].jobId,
  );
  assert.equal(lateJob.job.label, label);
  assert.equal(lateJob.job.origin.kind, "schedule");
  if (lateJob.job.origin.kind === "schedule") {
    assert.equal(lateJob.job.origin.latenessMs, 90_000);
    assert.equal(lateJob.job.origin.localMinute, "2026-08-01T12:03");
  }
  for (
    let attempt = 0;
    (lateJob.job.state === "queued" || lateJob.job.state === "running") &&
    attempt < 50;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    lateJob = await requestQueueJobInspect(
      installation.env,
      queuedEvents[0].jobId,
    );
  }
  assert.equal(lateJob.job.state, "succeeded");
  assert.equal(lateJob.job.label, label);
  const inspectJson = await runCommand(
    ["job", "inspect", lateJob.job.jobId, "--json"],
    installation.env,
  );
  assert.equal(inspectJson.code, 0, inspectJson.stderr);
  assert.equal(
    (
      JSON.parse(inspectJson.stdout) as {
        readonly job: { readonly job: { readonly label: string } };
      }
    ).job.job.label,
    label,
  );
  const inspectHuman = await runCommand(
    ["job", "inspect", lateJob.job.jobId],
    installation.env,
  );
  assert.equal(inspectHuman.code, 0, inspectHuman.stderr);
  assert.match(
    inspectHuman.stdout,
    /  Label: "\(unnamed\)\\n\\"late\\"\\u202e"/u,
  );

  const removed = await requestQueueScheduleApply(installation.env, {
    scheduleId: schedule.scheduleId,
    baseRevision: 2,
    definitionId: definition.definitionId,
    triggerInput: {},
    timeZone: "UTC",
    cron: "1-3 12 * * *",
    latePolicy: "fire_once",
  });
  assert.equal(removed.revision, 3);
  assert.equal(
    Object.hasOwn(
      await requestQueueScheduleInspect(installation.env, schedule.scheduleId),
      "label",
    ),
    false,
  );
  assert.equal(
    (
      await requestQueueScheduleInspect(
        installation.env,
        schedule.scheduleId,
        2,
      )
    ).label,
    label,
  );
  assert.equal(
    (await requestQueueJobInspect(installation.env, lateJob.job.jobId)).job
      .label,
    label,
  );

  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(
      (
        database
          .prepare("SELECT count(*) AS count FROM jobs WHERE schedule_id = ?")
          .get(schedule.scheduleId) as { readonly count: number }
      ).count,
      1,
    );
  } finally {
    database.close();
  }
});

test("Definition protection Diagnostic pages enforce count and byte bounds", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);
  const schedule = await requestQueueScheduleApply(installation.env, {
    definitionId: created.definitionId,
    triggerInput: {},
    timeZone: "UTC",
    cron: "0 * * * *",
  });
  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);

  const rejectCandidate = async (
    candidate: ReturnType<typeof definitionDocument>,
    limit?: number,
    cursor?: string,
  ) => {
    try {
      await requestQueueDefinitionApply(
        installation.env,
        candidate,
        limit,
        cursor,
      );
      assert.fail("incompatible Definition apply unexpectedly succeeded");
    } catch (error) {
      assert.ok(isQueueDiagnosticError(error));
      assert.equal(error.diagnostic.code, "SCHEDULE_INPUT_INCOMPATIBLE");
      assert.ok(error.diagnostic.protection !== undefined);
      return error.diagnostic.protection;
    }
  };

  const shortRequired = Array.from(
    { length: 250 },
    (_, index) => `required-${index.toString().padStart(3, "0")}`,
  );
  const countCandidate = definitionDocument({
    definitionId: created.definitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      required: shortRequired,
    },
  });
  const capped = await rejectCandidate(countCandidate, 999);
  assert.equal(capped.findings.length, 200);
  assert.equal(capped.summary[0]?.count, 250);
  assert.equal(capped.hasMore, true);

  const longRequired = Array.from(
    { length: 150 },
    (_, index) =>
      `required-${index.toString().padStart(3, "0")}-${"x".repeat(9_000)}`,
  );
  const byteCandidate = definitionDocument({
    definitionId: created.definitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      required: longRequired,
    },
  });
  const defaultPage = await rejectCandidate(byteCandidate);
  assert.ok(defaultPage.findings.length <= 50);
  assert.ok(
    Buffer.byteLength(JSON.stringify(defaultPage), "utf8") <= 64 * 1024,
  );
  assert.equal(defaultPage.hasMore, true);

  const expandedPages = [await rejectCandidate(byteCandidate, 200)];
  while (expandedPages.at(-1)?.nextCursor !== undefined) {
    expandedPages.push(
      await rejectCandidate(
        byteCandidate,
        200,
        expandedPages.at(-1)?.nextCursor,
      ),
    );
  }
  assert.ok(
    expandedPages.every(
      (page) =>
        page.findings.length <= 200 &&
        Buffer.byteLength(JSON.stringify(page), "utf8") <= 1024 * 1024,
    ),
  );
  const expandedFindings = expandedPages.flatMap((page) => page.findings);
  assert.equal(expandedFindings.length, longRequired.length);
  assert.equal(
    new Set(expandedFindings.map(({ evidence }) => evidence.path)).size,
    longRequired.length,
  );
});

test("Definition protection diagnostics paginate through protocol and CLI without effects", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument({
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: { message: { type: "string" } },
        required: ["message"],
        additionalProperties: false,
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);
  const scheduleIds: string[] = [];
  for (let index = 0; index < 3; index += 1) {
    const schedule = await requestQueueScheduleApply(installation.env, {
      definitionId: created.definitionId,
      triggerInput: { message: `value-${index}` },
      timeZone: "UTC",
      cron: `${index} * * * *`,
    });
    scheduleIds.push(schedule.scheduleId);
    await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  }

  const candidate = definitionDocument({
    definitionId: created.definitionId,
    baseRevision: 1,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      properties: { replacement: { type: "integer" } },
      required: ["replacement"],
      additionalProperties: false,
    },
    resourceLimits: {
      triggerInputBytes: 4,
      attemptOutputBytes: 2048,
      resultArtifactBytes: 4096,
    },
  });
  const before = inspectDefinitionPersistence(
    installation.databasePath,
    created.definitionId,
  );

  const rejectedApply = async (limit: number, cursor?: string) => {
    try {
      await requestQueueDefinitionApply(
        installation.env,
        candidate,
        limit,
        cursor,
      );
      assert.fail("incompatible Definition apply unexpectedly succeeded");
    } catch (error) {
      assert.ok(isQueueDiagnosticError(error));
      return error.diagnostic;
    }
  };
  const first = await rejectedApply(2);
  assert.equal(first.code, "SCHEDULE_INPUT_INCOMPATIBLE");
  assert.equal(first.protection?.findings.length, 2);
  assert.equal(first.protection?.hasMore, true);
  assert.equal(typeof first.protection?.nextCursor, "string");
  assert.deepEqual(
    first.protection?.summary.map(({ code, count }) => [code, count]),
    [
      ["SCHEDULE_TRIGGER_INPUT_SCHEMA_VIOLATION", 6],
      ["SCHEDULE_TRIGGER_INPUT_TOO_LARGE", 3],
    ],
  );
  assert.ok(
    first.protection?.findings.every(
      ({ evidence }) =>
        typeof evidence.scheduleId === "string" &&
        evidence.scheduleRevision === 1 &&
        evidence.definitionId === created.definitionId &&
        evidence.candidateRevision === 2,
    ),
  );
  assert.ok(
    first.protection?.findings.every(
      (finding) =>
        finding.nextAction.length > 0 &&
        !JSON.stringify(finding).includes("value-"),
    ),
  );
  assert.ok(
    first.protection?.findings
      .filter(({ code }) => code === "SCHEDULE_TRIGGER_INPUT_SCHEMA_VIOLATION")
      .every(
        ({ evidence }) =>
          (typeof evidence.path === "string" ||
            typeof evidence.inputPathCanonicalJsonSha256 === "string") &&
          (typeof evidence.schemaPath === "string" ||
            typeof evidence.schemaPathCanonicalJsonSha256 === "string") &&
          typeof evidence.keyword === "string",
      ),
  );
  assert.deepEqual(
    inspectDefinitionPersistence(
      installation.databasePath,
      created.definitionId,
    ),
    before,
  );

  const applyCursor = first.protection?.nextCursor;
  assert.ok(applyCursor !== undefined);
  const applyPages = [first];
  let continuation: string | undefined = applyCursor;
  while (continuation !== undefined) {
    const page = await rejectedApply(2, continuation);
    assert.equal(page.code, "SCHEDULE_INPUT_INCOMPATIBLE");
    applyPages.push(page);
    continuation = page.protection?.nextCursor;
  }
  const allApplyFindings = applyPages.flatMap(
    (page) => page.protection?.findings ?? [],
  );
  assert.equal(allApplyFindings.length, 9);
  assert.deepEqual(
    new Set(allApplyFindings.map(({ evidence }) => evidence.scheduleId)),
    new Set(scheduleIds),
  );
  assert.deepEqual(
    inspectDefinitionPersistence(
      installation.databasePath,
      created.definitionId,
    ),
    before,
  );
  assert.equal(
    (await rejectedApply(3, applyCursor)).code,
    "PROTOCOL_CURSOR_MISMATCH",
  );
  try {
    await requestQueueDefinitionApply(
      installation.env,
      { ...candidate, concurrencyKey: "changed-query" },
      2,
      applyCursor,
    );
    assert.fail("changed Definition query unexpectedly reused a cursor");
  } catch (error) {
    assert.ok(isQueueDiagnosticError(error));
    assert.equal(error.diagnostic.code, "PROTOCOL_CURSOR_MISMATCH");
  }

  await requestQueueScheduleApply(installation.env, {
    scheduleId: scheduleIds[0] as string,
    baseRevision: 1,
    definitionId: created.definitionId,
    triggerInput: { message: "changed-input" },
    timeZone: "UTC",
    cron: "0 * * * *",
  });
  const beforeStaleApply = inspectDefinitionPersistence(
    installation.databasePath,
    created.definitionId,
  );
  assert.equal(
    (await rejectedApply(2, applyCursor)).code,
    "PROTOCOL_CURSOR_STALE",
  );
  assert.deepEqual(
    inspectDefinitionPersistence(
      installation.databasePath,
      created.definitionId,
    ),
    beforeStaleApply,
  );

  const currentStatePage = await rejectedApply(2);
  const currentStateCursor = currentStatePage.protection?.nextCursor;
  assert.ok(currentStateCursor !== undefined);
  await requestQueueDefinitionDisable(installation.env, created.definitionId);
  assert.equal(
    (await rejectedApply(2, currentStateCursor)).code,
    "PROTOCOL_CURSOR_STALE",
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);

  const candidatePath = join(installation.root, "candidate-definition.json");
  await writeFile(candidatePath, JSON.stringify(candidate), "utf8");
  const cli = await runCommand(
    ["definition", "apply", candidatePath, "--limit", "2", "--json"],
    installation.env,
  );
  assert.equal(cli.code, 2);
  const cliError = JSON.parse(cli.stderr) as {
    readonly error: {
      readonly code: string;
      readonly protection: { readonly hasMore: boolean };
    };
  };
  assert.equal(cliError.error.code, "SCHEDULE_INPUT_INCOMPATIBLE");
  assert.equal(cliError.error.protection.hasMore, true);

  const humanCli = await runCommand(
    ["definition", "apply", candidatePath, "--limit", "2"],
    installation.env,
  );
  assert.equal(humanCli.code, 2);
  assert.match(humanCli.stderr, /SCHEDULE_INPUT_INCOMPATIBLE/u);
  assert.match(
    humanCli.stderr,
    /Definition protection: operation=definition apply/u,
  );
  assert.match(humanCli.stderr, /SCHEDULE_TRIGGER_INPUT_/u);
  assert.match(humanCli.stderr, /Next cursor:/u);

  const rejectedArchive = async (limit: number, cursor?: string) => {
    try {
      await requestQueueDefinitionArchive(
        installation.env,
        created.definitionId,
        limit,
        cursor,
      );
      assert.fail("referenced Definition archive unexpectedly succeeded");
    } catch (error) {
      assert.ok(isQueueDiagnosticError(error));
      return error.diagnostic;
    }
  };
  const archiveCli = await runCommand(
    ["definition", "archive", created.definitionId, "--limit", "1", "--json"],
    installation.env,
  );
  assert.equal(archiveCli.code, 2);
  const archiveCliError = JSON.parse(archiveCli.stderr) as {
    readonly error: { readonly code: string };
  };
  assert.equal(archiveCliError.error.code, "DEFINITION_IN_USE");

  const archiveFirst = await rejectedArchive(1);
  assert.equal(archiveFirst.code, "DEFINITION_IN_USE");
  assert.equal(archiveFirst.protection?.summary[0]?.count, 3);
  assert.equal(archiveFirst.protection?.findings.length, 1);
  assert.equal(archiveFirst.protection?.hasMore, true);
  const archiveCursor = archiveFirst.protection?.nextCursor;
  assert.ok(archiveCursor !== undefined);
  const archivePages = [archiveFirst];
  let archiveContinuation: string | undefined = archiveCursor;
  while (archiveContinuation !== undefined) {
    const page = await rejectedArchive(1, archiveContinuation);
    archivePages.push(page);
    archiveContinuation = page.protection?.nextCursor;
  }
  assert.deepEqual(
    new Set(
      archivePages.flatMap((page) =>
        (page.protection?.findings ?? []).map(
          ({ evidence }) => evidence.scheduleId,
        ),
      ),
    ),
    new Set(scheduleIds),
  );
  assert.equal(
    (await rejectedArchive(2, archiveCursor)).code,
    "PROTOCOL_CURSOR_MISMATCH",
  );

  await requestQueueScheduleDisable(installation.env, scheduleIds[1] as string);
  assert.equal(
    (await rejectedArchive(1, archiveCursor)).code,
    "PROTOCOL_CURSOR_STALE",
  );
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        created.definitionId,
      )
    ).status,
    "enabled",
  );

  await requestQueueScheduleDisable(installation.env, scheduleIds[0] as string);
  await requestQueueScheduleDisable(installation.env, scheduleIds[2] as string);
  const archived = await requestQueueDefinitionArchive(
    installation.env,
    created.definitionId,
  );
  assert.equal(archived.changed, true);
});
