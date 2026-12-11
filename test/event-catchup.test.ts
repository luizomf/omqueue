import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobInspect,
  requestQueueTrigger,
} from "../src/protocol.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly databasePath: string;
}

class ControlledClock {
  #instant: Date;

  constructor(instant: string) {
    this.#instant = new Date(instant);
  }

  now(): Date {
    return new Date(this.#instant);
  }

  set(instant: string): void {
    this.#instant = new Date(instant);
  }
}

function cloneConfiguration(): HostConfiguration {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as HostConfiguration;
}

function definitionDocument(label: string) {
  return parseDefinitionApplyPayload({
    command: {
      executable: process.execPath,
      arguments: [label],
      workingDirectory: tmpdir(),
    },
    triggerInputSchema: true,
    resourceLimits: {
      triggerInputBytes: 1024,
      attemptOutputBytes: 2048,
      resultArtifactBytes: 4096,
    },
    retryPolicy: { maxAttempts: 1 },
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

async function createInstallation(
  eventMs: number,
  eventCount: number,
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-event-test-"));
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
  const configuration = cloneConfiguration();
  Object.assign(configuration.retention as Record<string, number>, {
    eventMs,
    eventCount,
  });
  const document = join(root, "host.json");
  await writeFile(document, JSON.stringify(configuration), "utf8");
  const applied = await runCommand(
    ["config", "apply", document, "--json"],
    env,
  );
  assert.equal(applied.code, 0, applied.stderr);
  return {
    root,
    env,
    databasePath: join(stateHome, "omqueue", "queue.sqlite3"),
  };
}

async function startControlledDaemon(
  installation: Installation,
  clock: ControlledClock,
): Promise<() => Promise<void>> {
  let readyResolve!: () => void;
  const ready = new Promise<void>((resolve) => {
    readyResolve = resolve;
  });
  const running = runForegroundDaemon({
    env: installation.env,
    clock,
    onReady: () => readyResolve(),
  });
  let timeout: NodeJS.Timeout | undefined;
  try {
    await Promise.race([
      ready,
      new Promise<never>((_, reject) => {
        timeout = setTimeout(
          () => reject(new Error("controlled daemon did not start")),
          5_000,
        );
      }),
    ]);
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
  }
  return async () => {
    process.emit("SIGTERM", "SIGTERM");
    await running;
  };
}

function durableCounts(databasePath: string): {
  readonly definitions: number;
  readonly jobs: number;
  readonly bindings: number;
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
      jobs: count("jobs"),
      bindings: count("trigger_idempotency_bindings"),
      events: count("queue_events"),
    };
  } finally {
    database.close();
  }
}

test("event catch-up freezes a deterministic high-water mark while concurrent inserts continue", async (t) => {
  const installation = await createInstallation(30 * 24 * 60 * 60 * 1_000, 100);
  const clock = new ControlledClock("2026-01-01T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("three"),
  );

  const first = await requestQueueEventCatchUp(installation.env, 2);
  assert.deepEqual(
    first.events.map((event) => event.sequence),
    [1, 2],
  );
  assert.equal(first.availableFromSequence, 1);
  assert.equal(first.availableThroughSequence, 3);
  assert.equal(first.hasMore, true);

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("concurrent"),
  );

  const second = await requestQueueEventCatchUp(
    installation.env,
    2,
    first.nextCursor,
  );
  assert.deepEqual(
    second.events.map((event) => event.sequence),
    [3],
  );
  assert.equal(second.hasMore, false);
  assert.equal(second.availableThroughSequence, 4);

  const resumed = await requestQueueEventCatchUp(
    installation.env,
    2,
    second.nextCursor,
  );
  assert.deepEqual(
    resumed.events.map((event) => event.sequence),
    [4],
  );
  assert.equal(resumed.hasMore, false);

  await assert.rejects(
    requestQueueEventCatchUp(installation.env, 1, first.nextCursor),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH",
  );

  const cliMismatch = await runCommand(
    [
      "event",
      "catch-up",
      "--limit",
      "1",
      "--cursor",
      first.nextCursor,
      "--json",
    ],
    installation.env,
  );
  assert.equal(cliMismatch.code, 2);
  assert.equal(
    (JSON.parse(cliMismatch.stderr) as { error: { code: string } }).error.code,
    "PROTOCOL_CURSOR_MISMATCH",
  );

  const human = await runCommand(
    ["event", "catch-up", "--limit", "2", "--cursor", second.nextCursor],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /Event 4 DEFINITION_APPLIED/u);
  assert.match(human.stdout, /Available sequences: 1\.\.4/u);
  assert.match(human.stdout, /Has more: false/u);
  assert.match(human.stdout, /Next cursor:/u);
});

test("event count retention expires old cursors without pruning structured Job history", async (t) => {
  const installation = await createInstallation(30 * 24 * 60 * 60 * 1_000, 2);
  const clock = new ControlledClock("2026-02-01T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  let triggeredJobId: string | undefined;
  t.after(async () => {
    if (triggeredJobId !== undefined) {
      const deadline = Date.now() + 5_000;
      for (;;) {
        const inspection = await requestQueueJobInspect(
          installation.env,
          triggeredJobId,
        );
        if (
          inspection.job.state === "succeeded" ||
          inspection.job.state === "failed"
        ) {
          break;
        }
        assert.ok(
          Date.now() < deadline,
          "triggered Job did not become terminal",
        );
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    }
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const emptyCli = await runCommand(
    ["event", "catch-up", "--json"],
    installation.env,
  );
  assert.equal(emptyCli.code, 0, emptyCli.stderr);
  const emptyCursor = (JSON.parse(emptyCli.stdout) as { nextCursor: string })
    .nextCursor;

  const created = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  await requestQueueDefinitionEnable(installation.env, created.definitionId);
  triggeredJobId = (
    await requestQueueTrigger(
      installation.env,
      created.definitionId,
      "retained-structured-job",
      null,
    )
  ).jobId;
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("three"),
  );

  const expired = await runCommand(
    ["event", "catch-up", "--cursor", emptyCursor, "--json"],
    installation.env,
  );
  assert.equal(expired.code, 2);
  const diagnostic = (
    JSON.parse(expired.stderr) as {
      error: {
        code: string;
        evidence: Record<string, string | number>;
        nextAction: string;
      };
    }
  ).error;
  assert.equal(diagnostic.code, "EVENT_CURSOR_EXPIRED");
  assert.deepEqual(diagnostic.evidence, {
    requestedAfterSequence: 0,
    availableFromSequence: 4,
    availableThroughSequence: 5,
    firstLostSequence: 1,
    lastLostSequence: 3,
    lostFromExclusive: "2026-02-01T00:00:00.000Z",
    lostThroughExclusive: "2026-02-01T00:00:00.000Z",
  });
  assert.match(
    diagnostic.nextAction,
    /resynchronize current durable Queue state/u,
  );
  assert.match(diagnostic.nextAction, /without --cursor/u);
  assert.deepEqual(durableCounts(installation.databasePath), {
    definitions: 3,
    jobs: 1,
    bindings: 1,
    events: 2,
  });
});

test("controlled-clock age retention uses the loaded bound and reports the lost interval", async (t) => {
  const installation = await createInstallation(1_000, 100);
  const clock = new ControlledClock("2026-03-01T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const empty = await requestQueueEventCatchUp(installation.env);
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("old"),
  );
  clock.set("2026-03-01T00:00:00.500Z");
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("retained"),
  );
  clock.set("2026-03-01T00:00:01.000Z");

  const retained = await requestQueueEventCatchUp(installation.env);
  assert.deepEqual(
    retained.events.map((event) => ({
      sequence: event.sequence,
      createdAt: event.createdAt,
    })),
    [{ sequence: 2, createdAt: "2026-03-01T00:00:00.500Z" }],
  );
  assert.equal(retained.availableFromSequence, 2);
  assert.equal(retained.availableThroughSequence, 2);

  await assert.rejects(
    requestQueueEventCatchUp(installation.env, undefined, empty.nextCursor),
    (error: unknown) => {
      if (!isQueueDiagnosticError(error)) return false;
      assert.equal(error.diagnostic.code, "EVENT_CURSOR_EXPIRED");
      assert.deepEqual(error.diagnostic.evidence, {
        requestedAfterSequence: 0,
        availableFromSequence: 2,
        availableThroughSequence: 2,
        firstLostSequence: 1,
        lastLostSequence: 1,
        lostFromExclusive: "2026-03-01T00:00:00.000Z",
        lostThroughExclusive: "2026-03-01T00:00:00.500Z",
      });
      return true;
    },
  );
  assert.deepEqual(durableCounts(installation.databasePath), {
    definitions: 2,
    jobs: 0,
    bindings: 0,
    events: 1,
  });
});

test("age retention rejects a cursor when a backward clock correction creates an internal sequence gap", async (t) => {
  const installation = await createInstallation(1_000, 100);
  const clock = new ControlledClock("2026-04-01T00:00:00.250Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("first"),
  );
  clock.set("2026-04-01T00:00:00.000Z");
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("clock-regressed"),
  );
  clock.set("2026-04-01T00:00:00.500Z");
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("third"),
  );

  const first = await requestQueueEventCatchUp(installation.env, 1);
  assert.deepEqual(
    first.events.map((event) => event.sequence),
    [1],
  );
  assert.equal(first.hasMore, true);

  clock.set("2026-04-01T00:00:01.000Z");
  await assert.rejects(
    requestQueueEventCatchUp(installation.env, 1, first.nextCursor),
    (error: unknown) => {
      if (!isQueueDiagnosticError(error)) return false;
      assert.equal(error.diagnostic.code, "EVENT_CURSOR_EXPIRED");
      assert.deepEqual(error.diagnostic.evidence, {
        requestedAfterSequence: 1,
        availableFromSequence: 1,
        availableThroughSequence: 3,
        firstLostSequence: 2,
        lastLostSequence: 2,
        lostFromExclusive: "2026-04-01T00:00:00.250Z",
        lostThroughExclusive: "2026-04-01T00:00:00.500Z",
      });
      return true;
    },
  );
});

test("first catch-up applies a lower loaded event-count bound after restart", async (t) => {
  const installation = await createInstallation(30 * 24 * 60 * 60 * 1_000, 5);
  const clock = new ControlledClock("2026-05-01T00:00:00.000Z");
  let stop: (() => Promise<void>) | undefined = await startControlledDaemon(
    installation,
    clock,
  );
  t.after(async () => {
    await stop?.();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  for (let index = 1; index <= 5; index += 1) {
    await requestQueueDefinitionApply(
      installation.env,
      definitionDocument(`definition-${index}`),
    );
  }
  await stop();
  stop = undefined;

  const loweredConfiguration = cloneConfiguration();
  Object.assign(loweredConfiguration.retention as Record<string, number>, {
    eventCount: 3,
  });
  const document = join(installation.root, "lowered-host.json");
  await writeFile(document, JSON.stringify(loweredConfiguration), "utf8");
  const applied = await runCommand(
    ["config", "apply", document, "--json"],
    installation.env,
  );
  assert.equal(applied.code, 0, applied.stderr);

  stop = await startControlledDaemon(installation, clock);
  const retained = await requestQueueEventCatchUp(installation.env);
  assert.deepEqual(
    retained.events.map((event) => event.sequence),
    [3, 4, 5],
  );
  assert.deepEqual(durableCounts(installation.databasePath), {
    definitions: 5,
    jobs: 0,
    bindings: 0,
    events: 3,
  });
});

test("count retention deletes only the oldest excess after age retention creates an internal gap", async (t) => {
  const installation = await createInstallation(1_000, 3);
  const clock = new ControlledClock("2026-05-01T00:00:00.250Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("first"),
  );
  clock.set("2026-05-01T00:00:00.000Z");
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("clock-regressed"),
  );
  clock.set("2026-05-01T00:00:00.500Z");
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("third"),
  );

  clock.set("2026-05-01T00:00:01.000Z");
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("internal-gap-trigger"),
  );
  const withInternalGap = await requestQueueEventCatchUp(installation.env);
  assert.deepEqual(
    withInternalGap.events.map((event) => event.sequence),
    [1, 3, 4],
  );
  assert.equal(withInternalGap.availableFromSequence, 1);
  assert.equal(withInternalGap.availableThroughSequence, 4);

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("count-pruning-trigger"),
  );
  const retained = await requestQueueEventCatchUp(installation.env);
  assert.deepEqual(
    retained.events.map((event) => event.sequence),
    [3, 4, 5],
  );
  assert.equal(retained.availableFromSequence, 3);
  assert.equal(retained.availableThroughSequence, 5);
  assert.deepEqual(durableCounts(installation.databasePath), {
    definitions: 5,
    jobs: 0,
    bindings: 0,
    events: 3,
  });
});
