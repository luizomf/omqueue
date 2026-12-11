import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rename,
  rm,
  symlink,
  unlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import {
  attemptRuntimeDirectory,
  attemptTemporaryDirectory,
  removeAttemptTemporaryDirectory,
  ensureAttemptRuntimeDirectory,
  type TerminalAttemptPacket,
} from "../src/attempt-protocol.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { openQueueState, type QueueClock } from "../src/definition-store.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
} from "../src/host-config.js";
import {
  ensureOutputArtifactDirectory,
  outputArtifactPath,
  removeOutputArtifactBytes,
} from "../src/output.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueJobInspect,
  requestQueueOutputRead,
  requestQueueTrigger,
} from "../src/protocol.js";
import {
  prepareResultArtifactPath,
  removeResultArtifactBytes,
  validateResultPublication,
} from "../src/result.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

class ControlledClock implements QueueClock {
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

function cloneConfiguration() {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as typeof DEFAULT_HOST_CONFIGURATION;
}

async function waitUntil(
  description: string,
  condition: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await lstat(path);
    return true;
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") {
      return false;
    }
    throw error;
  }
}

async function createInstallation(artifactMs: number) {
  const root = await mkdtemp(join(tmpdir(), "omq-retention-"));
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
    USER: "retention-user",
    LOGNAME: "retention-user",
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  const configuration = cloneConfiguration();
  Object.assign(configuration.retention as { artifactMs: number }, {
    artifactMs,
  });
  (configuration.pathRoots as Record<string, string>).workspace = root;
  await applyHostConfiguration(Buffer.from(JSON.stringify(configuration)), env);
  return {
    root,
    env,
    stateRoot: join(stateHome, "omqueue"),
    databasePath: join(stateHome, "omqueue", "queue.sqlite3"),
  };
}

async function startControlledDaemon(
  installation: Awaited<ReturnType<typeof createInstallation>>,
  clock: ControlledClock,
  artifactCollectionIntervalMs: number,
): Promise<() => Promise<void>> {
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const running = runForegroundDaemon({
    env: installation.env,
    clock,
    artifactCollectionIntervalMs,
    stopSignal: controller.signal,
    onReady: () => ready(),
  });
  await readyPromise;
  return async () => {
    controller.abort();
    await running;
  };
}

async function runCli(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<{
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}> {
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

async function createEnabledDefinition(
  installation: Awaited<ReturnType<typeof createInstallation>>,
  fixturePath: string,
): Promise<string> {
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [fixturePath],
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
  return definition.definitionId;
}

async function waitForTerminal(env: NodeJS.ProcessEnv, jobId: string) {
  let inspection:
    Awaited<ReturnType<typeof requestQueueJobInspect>> | undefined;
  await waitUntil(`Job ${jobId} to become terminal`, async () => {
    const current = await requestQueueJobInspect(env, jobId);
    if (current.job.state !== "succeeded" && current.job.state !== "failed") {
      return false;
    }
    inspection = current;
    return true;
  });
  assert.ok(inspection !== undefined);
  return inspection;
}

test("startup and hourly collection expose expiry through production protocol and CLI while preserving history", async (t) => {
  const installation = await createInstallation(1_000);
  const clock = new ControlledClock("2000-01-01T00:00:00.000Z");
  let stop = await startControlledDaemon(installation, clock, 20);
  t.after(async () => {
    await stop().catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const fixturePath = join(installation.root, "retention-fixture.mjs");
  await writeFile(
    fixturePath,
    `
      import { rename, writeFile } from "node:fs/promises";
      process.stdout.write("retained stdout");
      process.stderr.write("retained stderr");
      await writeFile(process.env.OMQUEUE_RESULT_PATH + ".atomic", Buffer.from([0, 1, 2, 255]));
      await rename(process.env.OMQUEUE_RESULT_PATH + ".atomic", process.env.OMQUEUE_RESULT_PATH);
    `,
    { mode: 0o755 },
  );
  await chmod(fixturePath, 0o755);
  const definitionId = await createEnabledDefinition(installation, fixturePath);
  const firstJob = await requestQueueTrigger(
    installation.env,
    definitionId,
    "retention-hourly",
    { retained: true },
  );
  const firstTerminal = await waitForTerminal(installation.env, firstJob.jobId);
  const firstAttempt = firstTerminal.attempts[0];
  assert.ok(firstAttempt !== undefined);
  assert.equal(firstAttempt.output.stdout.availability, "available");
  assert.match(firstAttempt.output.stdout.sha256 ?? "", /^[0-9a-f]{64}$/u);
  assert.equal(firstAttempt.result?.availability, "available");
  const firstExpiry = firstAttempt.output.stdout.expiresAt;
  assert.ok(firstExpiry !== null);

  clock.set(new Date(Date.parse(firstExpiry) - 1).toISOString());
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.equal(
    (await requestQueueJobInspect(installation.env, firstJob.jobId)).attempts[0]
      ?.output.stdout.availability,
    "available",
  );
  clock.set(firstExpiry);
  await waitUntil("hourly artifact collection", async () => {
    const inspection = await requestQueueJobInspect(
      installation.env,
      firstJob.jobId,
    );
    return (
      inspection.attempts[0]?.output.stdout.availability === "expired" &&
      inspection.attempts[0]?.output.stderr.availability === "expired" &&
      inspection.attempts[0]?.result?.availability === "expired"
    );
  });

  await assert.rejects(
    requestQueueOutputRead(
      installation.env,
      firstAttempt.output.stdout.artifactId,
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "OUTPUT_ARTIFACT_EXPIRED" &&
      error.diagnostic.evidence.sha256 === firstAttempt.output.stdout.sha256 &&
      !JSON.stringify(error.diagnostic).includes(installation.stateRoot),
  );
  const human = await runCli(
    ["job", "inspect", firstJob.jobId],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /Availability: expired/u);
  assert.match(human.stdout, /fresh Output is required/u);
  const json = await runCli(
    ["job", "inspect", firstJob.jobId, "--json"],
    installation.env,
  );
  assert.equal(json.code, 0, json.stderr);
  const jsonBody = JSON.parse(json.stdout) as {
    readonly job: {
      readonly attempts: readonly {
        readonly output: { readonly stdout: { readonly availability: string } };
        readonly result: { readonly availability: string } | null;
      }[];
    };
  };
  assert.equal(jsonBody.job.attempts[0]?.output.stdout.availability, "expired");
  assert.equal(jsonBody.job.attempts[0]?.result?.availability, "expired");
  assert.equal(json.stdout.includes(installation.stateRoot), false);
  const replay = await requestQueueTrigger(
    installation.env,
    definitionId,
    "retention-hourly",
    { retained: true },
  );
  assert.equal(replay.jobId, firstJob.jobId);

  clock.set("2000-01-01T00:00:00.000Z");
  const secondJob = await requestQueueTrigger(
    installation.env,
    definitionId,
    "retention-startup",
    null,
  );
  const secondTerminal = await waitForTerminal(
    installation.env,
    secondJob.jobId,
  );
  const secondExpiry = secondTerminal.attempts[0]?.output.stdout.expiresAt;
  assert.ok(secondExpiry !== null && secondExpiry !== undefined);
  await stop();
  stop = async () => undefined;
  clock.set(secondExpiry);
  stop = await startControlledDaemon(installation, clock, 60 * 60 * 1_000);
  const afterRestart = await requestQueueJobInspect(
    installation.env,
    secondJob.jobId,
  );
  assert.equal(afterRestart.attempts[0]?.output.stdout.availability, "expired");
  assert.equal(afterRestart.attempts[0]?.result?.availability, "expired");

  const interruptedJob = await requestQueueTrigger(
    installation.env,
    definitionId,
    "retention-interrupted",
    null,
  );
  const interruptedTerminal = await waitForTerminal(
    installation.env,
    interruptedJob.jobId,
  );
  const interruptedAttempt = interruptedTerminal.attempts[0];
  assert.ok(interruptedAttempt !== undefined);
  const interruptedExpiry = interruptedAttempt.output.stdout.expiresAt;
  assert.ok(interruptedExpiry !== null);
  await stop();
  stop = async () => undefined;

  const interruptedDatabase = new DatabaseSync(installation.databasePath);
  try {
    interruptedDatabase
      .prepare(
        `UPDATE attempt_artifacts
            SET collection_started_at = ?
          WHERE artifact_id = ?`,
      )
      .run(interruptedExpiry, interruptedAttempt.output.stdout.artifactId);
  } finally {
    interruptedDatabase.close();
  }
  await removeOutputArtifactBytes(
    installation.stateRoot,
    interruptedAttempt.output.stdout.artifactId,
  );
  clock.set(interruptedExpiry);
  stop = await startControlledDaemon(installation, clock, 60 * 60 * 1_000);
  const afterInterruptedRestart = await requestQueueJobInspect(
    installation.env,
    interruptedJob.jobId,
  );
  assert.equal(
    afterInterruptedRestart.attempts[0]?.output.stdout.availability,
    "expired",
  );
  await assert.rejects(
    requestQueueOutputRead(
      installation.env,
      interruptedAttempt.output.stdout.artifactId,
    ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "OUTPUT_ARTIFACT_EXPIRED",
  );

  await stop();
  stop = async () => undefined;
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
    assert.equal(count("jobs"), 3);
    assert.equal(count("attempts"), 3);
    assert.equal(count("definitions"), 1);
    assert.equal(count("definition_revisions"), 1);
    assert.equal(count("trigger_idempotency_bindings"), 3);
    assert.equal(count("attempt_artifacts"), 9);
    assert.equal(
      (
        database
          .prepare(
            "SELECT count(*) AS count FROM attempt_artifacts WHERE expired_at IS NOT NULL",
          )
          .get() as { readonly count: number }
      ).count,
      9,
    );
  } finally {
    database.close();
  }
});

async function createDomain(
  clock: ControlledClock,
  removeArtifactBytes?: (artifact: {
    readonly artifactId: string;
    readonly kind: "stdout" | "stderr" | "result";
  }) => Promise<void>,
) {
  const root = await mkdtemp(join(tmpdir(), "omq-retention-domain-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const migration = await runQueueMigrationGate(stateRoot);
  const configuration = cloneConfiguration();
  Object.assign(configuration.retention as { artifactMs: number }, {
    artifactMs: 1_000,
  });
  const state = openQueueState(
    migration.databasePath,
    {
      hostConfiguration: configuration,
      hostConfigurationFile: join(root, "host.json"),
    },
    {
      clock,
      ...(removeArtifactBytes === undefined ? {} : { removeArtifactBytes }),
    },
  );
  return { root, stateRoot, databasePath: migration.databasePath, state };
}

function createClaimedAttempt(
  domain: Awaited<ReturnType<typeof createDomain>>,
  key: string,
) {
  const definition = domain.state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: domain.root,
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
  domain.state.enableDefinition(definition.definitionId);
  const admitted = domain.state.triggerJob(definition.definitionId, key, null);
  assert.equal(admitted.kind, "accepted");
  assert.ok(admitted.kind === "accepted");
  const claimed = domain.state.claimNextQueuedJob();
  assert.ok(claimed !== undefined);
  return { admitted, claimed };
}

test("expired per-Attempt temporary directories are removed only for terminal Attempts without an unresolved hold", async (t) => {
  const clock = new ControlledClock("2026-08-01T00:00:00.000Z");
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const runtime = await ensureAttemptRuntimeDirectory(domain.stateRoot);
  assert.equal(runtime, attemptRuntimeDirectory(domain.stateRoot));
  const outside = join(domain.root, "outside");
  await mkdir(outside, { mode: 0o700 });
  const outsideFile = join(outside, "keep.txt");
  await writeFile(outsideFile, "outside bytes", { mode: 0o600 });
  const temporaryDirectory = async (attemptId: string): Promise<string> => {
    const path = attemptTemporaryDirectory(attemptId);
    await mkdir(join(path, "nested"), { recursive: true, mode: 0o700 });
    await chmod(path, 0o700);
    await writeFile(join(path, "nested", "scratch"), "command bytes");
    await symlink(outside, join(path, "link-out"));
    return path;
  };

  const finished = createClaimedAttempt(domain, "finished-temp");
  const finishedTemp = await temporaryDirectory(finished.claimed.attemptId);
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      finished.claimed.attemptId,
      finished.claimed.ownershipFence,
      "host_reboot",
    ),
    true,
  );
  const held = createClaimedAttempt(domain, "held-temp");
  const heldTemp = await temporaryDirectory(held.claimed.attemptId);
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      held.claimed.attemptId,
      held.claimed.ownershipFence,
    ),
    true,
  );
  const unsafe = createClaimedAttempt(domain, "unsafe-temp");
  const unsafeTemp = attemptTemporaryDirectory(unsafe.claimed.attemptId);
  await symlink(outside, unsafeTemp);
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      unsafe.claimed.attemptId,
      unsafe.claimed.ownershipFence,
      "host_reboot",
    ),
    true,
  );
  const running = createClaimedAttempt(domain, "running-temp");
  const runningTemp = await temporaryDirectory(running.claimed.attemptId);
  t.after(async () => {
    // Held and running Attempts keep their directories by design; the unsafe
    // entry is a symlink the production helper refuses to touch.
    await unlink(unsafeTemp).catch(() => undefined);
    for (const { claimed } of [held, running]) {
      await removeAttemptTemporaryDirectory(
        domain.stateRoot,
        claimed.attemptId,
      );
    }
  });

  clock.set("2026-08-01T00:00:00.999Z");
  await domain.state.collectExpiredArtifacts();
  assert.equal(await pathExists(finishedTemp), true);

  clock.set("2026-08-01T00:00:01.000Z");
  const collected = await domain.state.collectExpiredArtifacts();
  assert.equal(collected.failed, 1);
  assert.equal(await pathExists(finishedTemp), false);
  assert.equal(await pathExists(heldTemp), true);
  assert.equal(await pathExists(runningTemp), true);
  assert.equal((await lstat(unsafeTemp)).isSymbolicLink(), true);
  assert.equal(await readFile(outsideFile, "utf8"), "outside bytes");

  // Terminal history is kept: the Job and its Attempt stay inspectable.
  const inspection = domain.state.inspectJob(finished.claimed.jobId);
  assert.equal(inspection.attempts.length, 1);
  assert.equal(inspection.attempts[0]?.attemptId, finished.claimed.attemptId);
});

test("active Attempts and unresolved holds are excluded, and hold release starts the retention clock", async (t) => {
  const clock = new ControlledClock("2026-08-01T00:00:00.000Z");
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const { claimed } = createClaimedAttempt(domain, "hold-retention");
  await ensureOutputArtifactDirectory(domain.stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stdout),
      "uncertain stdout",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stderr),
      "uncertain stderr",
      { mode: 0o600 },
    ),
  ]);
  const uncertainResultPublication = await prepareResultArtifactPath(
    domain.stateRoot,
    claimed.resultArtifact,
  );
  await writeFile(
    uncertainResultPublication.stagingPath,
    Buffer.from("uncertain result"),
  );
  await rename(
    uncertainResultPublication.stagingPath,
    uncertainResultPublication.path,
  );
  const uncertainResult = await validateResultPublication(
    uncertainResultPublication,
    claimed.resultArtifactByteLimit,
  );
  assert.ok(uncertainResult.valid && uncertainResult.result !== null);

  clock.set("2030-08-01T00:00:00.000Z");
  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 0,
    expired: 0,
    failed: 0,
  });
  assert.equal(
    await pathExists(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stdout),
    ),
    true,
  );
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      claimed.attemptId,
      claimed.ownershipFence,
    ),
    true,
  );
  clock.set("2031-08-01T00:00:00.000Z");
  assert.equal((await domain.state.collectExpiredArtifacts()).eligible, 0);

  const released = domain.state.releaseExecutionHold(claimed.jobId);
  assert.equal(released.changed, true);
  const boundary = "2031-08-01T00:00:01.000Z";
  clock.set("2031-08-01T00:00:00.999Z");
  assert.equal((await domain.state.collectExpiredArtifacts()).eligible, 0);
  clock.set(boundary);
  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 3,
    expired: 3,
    failed: 0,
  });
  let inspection = domain.state.inspectJob(claimed.jobId);
  assert.equal(inspection.job.state, "unknown");
  assert.equal(inspection.executionHold?.status, "released");
  assert.equal(inspection.attempts[0]?.output.stdout.availability, "expired");
  assert.equal(inspection.attempts[0]?.output.stdout.expiresAt, boundary);
  assert.equal(inspection.attempts[0]?.result, null);

  const lateAfterCollection: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2031-08-01T00:00:00.500Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: {
        artifactId: claimed.outputArtifacts.stdout,
        totalBytes: Buffer.byteLength("uncertain stdout"),
        sha256: createHash("sha256").update("uncertain stdout").digest("hex"),
      },
      stderr: {
        artifactId: claimed.outputArtifacts.stderr,
        totalBytes: Buffer.byteLength("uncertain stderr"),
        sha256: createHash("sha256").update("uncertain stderr").digest("hex"),
      },
    },
    result: uncertainResult.result,
  };
  assert.equal(
    domain.state.finalizeAttempt(lateAfterCollection),
    "late-evidence",
  );
  inspection = domain.state.inspectJob(claimed.jobId);
  assert.equal(
    inspection.executionHold?.releaseReason,
    "duplicate_effects_acknowledged",
  );
  assert.equal(
    inspection.attempts[0]?.lateEvidence?.output?.stdout.availability,
    "expired",
  );
  assert.equal(
    inspection.attempts[0]?.lateEvidence?.result?.availability,
    "expired",
  );
  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 0,
    expired: 0,
    failed: 0,
  });
  assert.equal(
    domain.state.inspectJob(claimed.jobId).attempts[0]?.lateEvidence?.result
      ?.availability,
    "expired",
  );

  clock.set("2040-08-01T00:00:00.000Z");
  const late = createClaimedAttempt(domain, "late-hold-retention");
  await Promise.all([
    writeFile(
      outputArtifactPath(domain.stateRoot, late.claimed.outputArtifacts.stdout),
      "late stdout",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(domain.stateRoot, late.claimed.outputArtifacts.stderr),
      "late stderr",
      { mode: 0o600 },
    ),
  ]);
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      late.claimed.attemptId,
      late.claimed.ownershipFence,
    ),
    true,
  );
  const latePacket: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: late.claimed.attemptId,
    jobId: late.claimed.jobId,
    ownershipFence: late.claimed.ownershipFence,
    finishedAt: "2039-01-01T00:00:00.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: {
        artifactId: late.claimed.outputArtifacts.stdout,
        totalBytes: Buffer.byteLength("late stdout"),
      },
      stderr: {
        artifactId: late.claimed.outputArtifacts.stderr,
        totalBytes: Buffer.byteLength("late stderr"),
      },
    },
    result: null,
  };
  assert.equal(domain.state.finalizeAttempt(latePacket), "late-evidence");
  const lateExpiry = "2040-08-01T00:00:01.000Z";
  const lateInspection = domain.state.inspectJob(late.claimed.jobId);
  assert.equal(
    lateInspection.executionHold?.releaseReason,
    "late_terminal_evidence",
  );
  assert.equal(
    lateInspection.attempts[0]?.lateEvidence?.output?.stdout.expiresAt,
    lateExpiry,
  );
  clock.set(lateExpiry);
  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 2,
    expired: 2,
    failed: 0,
  });
  assert.equal(
    domain.state.inspectJob(late.claimed.jobId).attempts[0]?.lateEvidence
      ?.output?.stdout.availability,
    "expired",
  );
});

test("prior-boot retention removes interrupted and oversized unattached Result publications", async (t) => {
  const clock = new ControlledClock("2026-08-01T00:00:00.000Z");
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const interrupted = createClaimedAttempt(domain, "interrupted-result");
  const interruptedPublication = await prepareResultArtifactPath(
    domain.stateRoot,
    interrupted.claimed.resultArtifact,
  );
  await writeFile(
    interruptedPublication.stagingPath,
    Buffer.from("interrupted result"),
  );
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      interrupted.claimed.attemptId,
      interrupted.claimed.ownershipFence,
      "host_reboot",
    ),
    true,
  );

  const oversized = createClaimedAttempt(domain, "oversized-result");
  const oversizedPublication = await prepareResultArtifactPath(
    domain.stateRoot,
    oversized.claimed.resultArtifact,
  );
  await writeFile(
    oversizedPublication.stagingPath,
    Buffer.alloc(oversized.claimed.resultArtifactByteLimit + 1),
  );
  await rename(oversizedPublication.stagingPath, oversizedPublication.path);
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      oversized.claimed.attemptId,
      oversized.claimed.ownershipFence,
      "host_reboot",
    ),
    true,
  );

  const empty = createClaimedAttempt(domain, "empty-result-directory");
  const emptyPublication = await prepareResultArtifactPath(
    domain.stateRoot,
    empty.claimed.resultArtifact,
  );
  await Promise.all([
    unlink(emptyPublication.path),
    unlink(emptyPublication.stagingPath),
  ]);
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      empty.claimed.attemptId,
      empty.claimed.ownershipFence,
      "host_reboot",
    ),
    true,
  );

  clock.set("2026-08-01T00:00:01.000Z");
  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 6,
    expired: 6,
    failed: 0,
  });
  assert.equal(await pathExists(interruptedPublication.path), false);
  assert.equal(await pathExists(interruptedPublication.stagingPath), false);
  assert.equal(
    await pathExists(interruptedPublication.publicationDirectory),
    false,
  );
  assert.equal(await pathExists(oversizedPublication.path), false);
  assert.equal(
    await pathExists(oversizedPublication.publicationDirectory),
    false,
  );
  assert.equal(await pathExists(emptyPublication.publicationDirectory), false);
});

test("prior-boot retention reports an unattached Result publication it cannot safely remove", async (t) => {
  const clock = new ControlledClock("2026-08-01T00:00:00.000Z");
  const domain = await createDomain(clock);
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const unexpected = createClaimedAttempt(domain, "unexpected-result-entry");
  const publication = await prepareResultArtifactPath(
    domain.stateRoot,
    unexpected.claimed.resultArtifact,
  );
  const foreignPath = join(publication.publicationDirectory, "foreign");
  await writeFile(foreignPath, "not a Result publication", { mode: 0o600 });
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      unexpected.claimed.attemptId,
      unexpected.claimed.ownershipFence,
      "host_reboot",
    ),
    true,
  );

  clock.set("2026-08-01T00:00:01.000Z");
  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 2,
    expired: 2,
    failed: 1,
  });
  assert.equal(await pathExists(foreignPath), true);
  assert.equal(await pathExists(publication.publicationDirectory), true);
});

test("schema v16 late evidence gains readable retained metadata and later collection", async (t) => {
  const clock = new ControlledClock("2026-09-01T00:00:00.000Z");
  const domain = await createDomain(clock);
  let migratedState: ReturnType<typeof openQueueState> | undefined;
  t.after(async () => {
    migratedState?.close();
    await rm(domain.root, { recursive: true, force: true });
  });

  const { claimed } = createClaimedAttempt(domain, "migrated-late-evidence");
  await ensureOutputArtifactDirectory(domain.stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stdout),
      "migrated stdout",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stderr),
      "migrated stderr",
      { mode: 0o600 },
    ),
  ]);
  const resultPublication = await prepareResultArtifactPath(
    domain.stateRoot,
    claimed.resultArtifact,
  );
  await writeFile(
    resultPublication.stagingPath,
    Buffer.from("migrated result"),
  );
  await rename(resultPublication.stagingPath, resultPublication.path);
  const published = await validateResultPublication(
    resultPublication,
    claimed.resultArtifactByteLimit,
  );
  assert.ok(published.valid && published.result !== null);
  assert.equal(
    domain.state.reconcileAttemptUnknown(
      claimed.attemptId,
      claimed.ownershipFence,
    ),
    true,
  );
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2026-08-31T23:59:59.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: {
        artifactId: claimed.outputArtifacts.stdout,
        totalBytes: Buffer.byteLength("migrated stdout"),
      },
      stderr: {
        artifactId: claimed.outputArtifacts.stderr,
        totalBytes: Buffer.byteLength("migrated stderr"),
      },
    },
    result: published.result,
  };
  assert.equal(domain.state.finalizeAttempt(packet), "late-evidence");
  domain.state.close();

  const version16 = new DatabaseSync(domain.databasePath);
  try {
    version16.exec(`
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
      DROP TRIGGER waiting_job_cancellations_history_retained;
      DROP TRIGGER waiting_job_cancellations_immutable;
      DROP TABLE waiting_job_cancellations;
      DELETE FROM omqueue_schema_migrations WHERE version = 21;
      DROP TRIGGER automatic_retries_history_retained;
      DROP TRIGGER automatic_retries_claim_immutable;
      DROP TRIGGER automatic_retries_evidence_immutable;
      DROP TRIGGER automatic_retries_attempt_valid;
      DROP INDEX automatic_retries_pending_eligibility;
      DROP INDEX automatic_retries_one_pending_per_job;
      DROP TABLE automatic_retries;
      DELETE FROM omqueue_schema_migrations WHERE version = 20;
      DROP TRIGGER attempt_execution_timeouts_resolution_immutable;
      DROP TRIGGER attempt_execution_timeouts_association_immutable;
      DROP INDEX attempt_execution_timeouts_requested;
      DROP INDEX attempt_execution_timeouts_pending;
      DROP INDEX attempt_execution_timeouts_by_job;
      DROP TABLE attempt_execution_timeouts;
      DELETE FROM omqueue_schema_migrations WHERE version = 19;
      DROP TRIGGER attempt_cancellations_outcome_immutable;
      DROP TRIGGER attempt_cancellations_association_immutable;
      DROP INDEX attempt_cancellations_pending;
      DROP INDEX attempt_cancellations_by_job;
      DROP TABLE attempt_cancellations;
      DELETE FROM omqueue_schema_migrations WHERE version = 18;
      DELETE FROM attempt_artifacts;
      DROP TRIGGER attempt_artifacts_expiration_immutable;
      DROP TRIGGER attempt_artifacts_metadata_immutable;
      DROP INDEX attempt_artifacts_by_expiry;
      DROP TABLE attempt_artifacts;
      DROP TRIGGER attempts_artifact_expiry_immutable;
      DROP INDEX attempts_by_artifact_expiry;
      ALTER TABLE attempts DROP COLUMN artifacts_expire_at;
      DELETE FROM omqueue_schema_migrations WHERE version = 17;
      PRAGMA user_version = 16;
    `);
  } finally {
    version16.close();
  }

  const migration = await runQueueMigrationGate(domain.stateRoot);
  assert.equal(migration.migratedFrom, 16);
  const configuration = cloneConfiguration();
  Object.assign(configuration.retention as { artifactMs: number }, {
    artifactMs: 1_000,
  });
  migratedState = openQueueState(
    migration.databasePath,
    {
      hostConfiguration: configuration,
      hostConfigurationFile: join(domain.root, "host.json"),
    },
    { clock },
  );
  let inspection = migratedState.inspectJob(claimed.jobId);
  assert.equal(
    inspection.attempts[0]?.lateEvidence?.output?.stdout.availability,
    "available",
  );
  assert.equal(
    inspection.attempts[0]?.lateEvidence?.result?.availability,
    "available",
  );
  const expiry = inspection.attempts[0]?.lateEvidence?.output?.stdout.expiresAt;
  assert.equal(expiry, "2026-09-01T00:00:01.000Z");
  clock.set(expiry);
  assert.deepEqual(await migratedState.collectExpiredArtifacts(), {
    eligible: 3,
    expired: 3,
    failed: 0,
  });
  inspection = migratedState.inspectJob(claimed.jobId);
  assert.equal(
    inspection.attempts[0]?.lateEvidence?.output?.stdout.availability,
    "expired",
  );
  assert.equal(
    inspection.attempts[0]?.lateEvidence?.result?.availability,
    "expired",
  );
});

test("partial cleanup failures preserve retryable metadata and do not block independent artifacts", async (t) => {
  const clock = new ControlledClock("2026-08-01T00:00:00.000Z");
  let stateRoot = "";
  let failedArtifactId: string | undefined;
  let failOnce = true;
  const domain = await createDomain(clock, async (artifact) => {
    if (artifact.artifactId === failedArtifactId && failOnce) {
      failOnce = false;
      throw new Error("deterministic artifact deletion failure");
    }
    if (artifact.kind === "result") {
      await removeResultArtifactBytes(stateRoot, artifact.artifactId);
    } else {
      await removeOutputArtifactBytes(stateRoot, artifact.artifactId);
    }
  });
  stateRoot = domain.stateRoot;
  t.after(async () => {
    domain.state.close();
    await rm(domain.root, { recursive: true, force: true });
  });
  const { admitted, claimed } = createClaimedAttempt(domain, "partial-cleanup");
  failedArtifactId = claimed.outputArtifacts.stdout;
  await ensureOutputArtifactDirectory(domain.stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stdout),
      "stdout bytes",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stderr),
      "stderr bytes",
      { mode: 0o600 },
    ),
  ]);
  const resultPublication = await prepareResultArtifactPath(
    domain.stateRoot,
    claimed.resultArtifact,
  );
  await writeFile(resultPublication.stagingPath, Buffer.from("result bytes"));
  await rename(resultPublication.stagingPath, resultPublication.path);
  const published = await validateResultPublication(
    resultPublication,
    claimed.resultArtifactByteLimit,
  );
  assert.ok(published.valid && published.result !== null);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2026-08-01T00:00:00.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: {
        artifactId: claimed.outputArtifacts.stdout,
        totalBytes: Buffer.byteLength("stdout bytes"),
      },
      stderr: {
        artifactId: claimed.outputArtifacts.stderr,
        totalBytes: Buffer.byteLength("stderr bytes"),
      },
    },
    result: published.result,
  };
  assert.equal(domain.state.finalizeAttempt(packet), "finalized");
  // Simulate a process exit after unlink but before SQLite could record expiry.
  await removeOutputArtifactBytes(
    domain.stateRoot,
    claimed.outputArtifacts.stderr,
  );
  clock.set("2026-08-01T00:00:01.000Z");
  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 3,
    expired: 2,
    failed: 1,
  });
  let inspection = domain.state.inspectJob(admitted.job.jobId);
  assert.equal(inspection.attempts[0]?.output.stdout.availability, "available");
  assert.equal(inspection.attempts[0]?.output.stderr.availability, "expired");
  assert.equal(inspection.attempts[0]?.result?.availability, "expired");
  assert.equal(
    await pathExists(
      outputArtifactPath(domain.stateRoot, claimed.outputArtifacts.stdout),
    ),
    true,
  );

  assert.deepEqual(await domain.state.collectExpiredArtifacts(), {
    eligible: 1,
    expired: 1,
    failed: 0,
  });
  inspection = domain.state.inspectJob(admitted.job.jobId);
  assert.equal(inspection.attempts[0]?.output.stdout.availability, "expired");
  const database = new DatabaseSync(domain.databasePath, { readOnly: true });
  try {
    assert.equal(
      (
        database
          .prepare("SELECT count(*) AS count FROM jobs WHERE job_id = ?")
          .get(admitted.job.jobId) as { readonly count: number }
      ).count,
      1,
    );
    assert.equal(
      (
        database
          .prepare(
            "SELECT count(*) AS count FROM trigger_idempotency_bindings WHERE job_id = ?",
          )
          .get(admitted.job.jobId) as { readonly count: number }
      ).count,
      1,
    );
    assert.equal(
      (
        database
          .prepare(
            "SELECT count(*) AS count FROM queue_events WHERE job_id = ?",
          )
          .get(admitted.job.jobId) as { readonly count: number }
      ).count,
      2,
    );
  } finally {
    database.close();
  }
});
