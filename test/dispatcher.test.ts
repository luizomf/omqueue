import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { openQueueState } from "../src/definition-store.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueExecutionHoldRelease,
  requestQueueJobInspect,
  requestQueueTrigger,
} from "../src/protocol.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";
import type { DurableJob, JobInspection } from "../src/trigger.js";

const POLL_MS = 20;
const WAIT_MS = 10_000;

interface Installation {
  readonly root: string;
  readonly clock: {
    now(): Date;
    monotonicNow(): number;
    set(instant: string): void;
    advanceMonotonic(milliseconds: number): void;
  };
  readonly stateRoot: string;
  readonly env: NodeJS.ProcessEnv;
  readonly fixturePath: string;
  readonly fixtureRoot: string;
  readonly configuration: HostConfiguration;
}

interface RunningDaemon {
  readonly stopped: Promise<void>;
  stop(): Promise<void>;
}

function configurationWithCapacity(capacity: number): HostConfiguration {
  const configuration = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (configuration.dispatcher as { capacity: number }).capacity = capacity;
  return configuration;
}

async function createInstallation(capacity: number): Promise<Installation> {
  // Keep the Unix-socket path below macOS's short sockaddr_un limit.
  const root = await mkdtemp("/tmp/omqueue-dispatch-");
  const home = join(root, "home");
  const configHome = join(root, "config");
  const stateHome = join(root, "state");
  const runtimeHome = join(root, "runtime");
  const fixtureRoot = join(root, "fixture-state");
  await Promise.all([
    mkdir(home, { mode: 0o700 }),
    mkdir(configHome, { mode: 0o755 }),
    mkdir(stateHome, { mode: 0o755 }),
    mkdir(runtimeHome, { mode: 0o700 }),
    mkdir(join(fixtureRoot, "started"), { recursive: true, mode: 0o700 }),
    mkdir(join(fixtureRoot, "release"), { recursive: true, mode: 0o700 }),
    mkdir(join(fixtureRoot, "attempt-count"), {
      recursive: true,
      mode: 0o700,
    }),
  ]);
  await chmod(runtimeHome, 0o700);
  const fixturePath = join(root, "controlled-command.mjs");
  await writeFile(
    fixturePath,
    `import { access, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
const root = process.argv[2];
const mode = process.argv[3] ?? "wait";
const jobId = process.env.OMQUEUE_JOB_ID;
if (!root || !jobId) process.exit(2);
const countPath = join(root, "attempt-count", jobId);
let count = 0;
try { count = Number(await readFile(countPath, "utf8")); } catch {}
count += 1;
await writeFile(countPath, String(count), { mode: 0o600 });
await writeFile(join(root, "started", jobId), jobId, { mode: 0o600 });
if (mode === "fail-once" && count === 1) process.exit(7);
for (;;) {
  try {
    await access(join(root, "release", jobId));
    break;
  } catch {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}
`,
    { mode: 0o600 },
  );
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  const configuration = configurationWithCapacity(capacity);
  await applyHostConfiguration(JSON.stringify(configuration), env);
  let now = new Date("2030-01-01T00:00:00.000Z");
  let monotonic = 0;
  return {
    root,
    clock: {
      now: () => now,
      monotonicNow: () => monotonic,
      set: (instant) => (now = new Date(instant)),
      advanceMonotonic: (milliseconds) => (monotonic += milliseconds),
    },
    stateRoot: join(stateHome, "omqueue"),
    env,
    fixturePath,
    fixtureRoot,
    configuration,
  };
}

async function startDaemon(installation: Installation): Promise<RunningDaemon> {
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const stopped = runForegroundDaemon({
    env: installation.env,
    clock: installation.clock,
    stopSignal: controller.signal,
    onReady: () => ready(),
  });
  await Promise.race([
    readyPromise,
    stopped.then(() => {
      throw new Error("Queue daemon stopped before becoming ready");
    }),
  ]);
  return {
    stopped,
    async stop(): Promise<void> {
      controller.abort();
      await stopped;
    },
  };
}

async function waitUntil(
  description: string,
  predicate: () => Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + WAIT_MS;
  while (!(await predicate())) {
    if (Date.now() >= deadline) {
      throw new Error(`Timed out waiting for ${description}`);
    }
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }
}

async function inspect(
  installation: Installation,
  jobId: string,
): Promise<JobInspection> {
  return requestQueueJobInspect(installation.env, jobId);
}

async function waitForState(
  installation: Installation,
  jobId: string,
  state: DurableJob["state"],
): Promise<JobInspection> {
  let inspection: JobInspection | undefined;
  await waitUntil(`${jobId} to become ${state}`, async () => {
    inspection = await inspect(installation, jobId);
    return inspection.job.state === state;
  });
  return inspection as JobInspection;
}

async function release(
  installation: Installation,
  jobId: string,
): Promise<void> {
  await writeFile(join(installation.fixtureRoot, "release", jobId), "release", {
    mode: 0o600,
  });
}

async function applyDefinition(
  installation: Installation,
  concurrencyKey?: string,
  retry?: { readonly maxAttempts: number; readonly mode: "fail-once" },
): Promise<string> {
  const applied = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [
          installation.fixturePath,
          installation.fixtureRoot,
          retry?.mode ?? "wait",
        ],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: retry?.maxAttempts ?? 1 },
      ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
    }),
  );
  await requestQueueDefinitionEnable(installation.env, applied.definitionId);
  return applied.definitionId;
}

async function submit(
  installation: Installation,
  definitionId: string,
  idempotencyKey: string,
): Promise<DurableJob> {
  return requestQueueTrigger(
    installation.env,
    definitionId,
    idempotencyKey,
    null,
    50,
  );
}

async function cleanupJobs(
  installation: Installation,
  jobs: readonly DurableJob[],
): Promise<void> {
  await Promise.all(jobs.map((job) => release(installation, job.jobId)));
  await Promise.all(
    jobs.map((job) => waitForState(installation, job.jobId, "succeeded")),
  );
}

test("Dispatcher enforces lower capacity without preemption and uses Job identity to break queuedAt ties", async (t) => {
  const installation = await createInstallation(1);
  const daemon = await startDaemon(installation);
  const jobs: DurableJob[] = [];
  t.after(async () => {
    await cleanupJobs(installation, jobs).catch(() => undefined);
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation);
  const active = await submit(installation, definitionId, "capacity-active");
  jobs.push(active);
  await waitForState(installation, active.jobId, "running");

  const queued = await Promise.all(
    ["fifo-a", "fifo-b", "fifo-c"].map((key) =>
      submit(installation, definitionId, key),
    ),
  );
  jobs.push(...queued);
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.equal(
    (await inspect(installation, active.jobId)).job.state,
    "running",
  );
  for (const job of queued) {
    assert.equal((await inspect(installation, job.jobId)).job.state, "queued");
  }

  await release(installation, active.jobId);
  await waitForState(installation, active.jobId, "succeeded");
  const expected = queued.toSorted((left, right) =>
    left.jobId.localeCompare(right.jobId),
  );
  assert.equal(new Set(queued.map((job) => job.queuedAt)).size, 1);
  for (const [index, job] of expected.entries()) {
    await waitForState(installation, job.jobId, "running");
    for (const later of expected.slice(index + 1)) {
      assert.equal(
        (await inspect(installation, later.jobId)).job.state,
        "queued",
      );
    }
    await release(installation, job.jobId);
    await waitForState(installation, job.jobId, "succeeded");
  }
});

test("Dispatcher orders eligible Jobs by queuedAt before using the identity tie-breaker", async (t) => {
  const installation = await createInstallation(1);
  const daemon = await startDaemon(installation);
  const jobs: DurableJob[] = [];
  t.after(async () => {
    await cleanupJobs(installation, jobs).catch(() => undefined);
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation);
  const active = await submit(installation, definitionId, "fifo-active");
  jobs.push(active);
  await waitForState(installation, active.jobId, "running");

  installation.clock.set("2030-01-01T00:00:01.000Z");
  const older = await submit(installation, definitionId, "fifo-older");
  installation.clock.set("2030-01-01T00:00:02.000Z");
  const newer = await submit(installation, definitionId, "fifo-newer");
  jobs.push(older, newer);

  await release(installation, active.jobId);
  await waitForState(installation, active.jobId, "succeeded");
  await waitForState(installation, older.jobId, "running");
  assert.equal((await inspect(installation, newer.jobId)).job.state, "queued");
});

test("Dispatcher keeps loaded capacity until restart and bounds concurrent submissions", async (t) => {
  const installation = await createInstallation(1);
  let daemon = await startDaemon(installation);
  const jobs: DurableJob[] = [];
  t.after(async () => {
    await cleanupJobs(installation, jobs).catch(() => undefined);
    await daemon.stop().catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation);
  await applyHostConfiguration(
    JSON.stringify(configurationWithCapacity(2)),
    installation.env,
  );
  const submitted = await Promise.all(
    ["concurrent-a", "concurrent-b", "concurrent-c"].map((key) =>
      submit(installation, definitionId, key),
    ),
  );
  jobs.push(...submitted);

  await waitUntil("one concurrent Job to use loaded capacity", async () => {
    const inspections = await Promise.all(
      submitted.map((job) => inspect(installation, job.jobId)),
    );
    return (
      inspections.filter((item) => item.job.state === "running").length === 1
    );
  });
  await new Promise((resolve) => setTimeout(resolve, 150));
  let inspections = await Promise.all(
    submitted.map((job) => inspect(installation, job.jobId)),
  );
  assert.equal(
    inspections.filter((item) => item.job.state === "running").length,
    1,
  );
  assert.equal(
    inspections.filter((item) => item.job.state === "queued").length,
    2,
  );

  await daemon.stop();
  daemon = await startDaemon(installation);
  await waitUntil(
    "two concurrent Jobs after loading higher capacity",
    async () => {
      inspections = await Promise.all(
        submitted.map((job) => inspect(installation, job.jobId)),
      );
      return (
        inspections.filter((item) => item.job.state === "running").length === 2
      );
    },
  );
  assert.equal(
    inspections.filter((item) => item.job.state === "queued").length,
    1,
  );
});

test("Dispatcher atomically fills default capacity, serializes a Concurrency key, and skips its blocked head", async (t) => {
  const installation = await createInstallation(2);
  const daemon = await startDaemon(installation);
  const jobs: DurableJob[] = [];
  t.after(async () => {
    await cleanupJobs(installation, jobs).catch(() => undefined);
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const keyedDefinition = await applyDefinition(
    installation,
    "shared-resource",
  );
  const unrelatedDefinition = await applyDefinition(installation);
  const firstKeyed = await submit(installation, keyedDefinition, "keyed-1");
  jobs.push(firstKeyed);
  await waitForState(installation, firstKeyed.jobId, "running");

  installation.clock.set("2030-01-01T00:00:01.000Z");
  const blockedKeyed = await submit(installation, keyedDefinition, "keyed-2");
  jobs.push(blockedKeyed);
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.equal(
    (await inspect(installation, blockedKeyed.jobId)).job.state,
    "queued",
  );

  installation.clock.set("2030-01-01T00:00:02.000Z");
  const unrelated = await submit(
    installation,
    unrelatedDefinition,
    "unrelated",
  );
  jobs.push(unrelated);
  await waitForState(installation, unrelated.jobId, "running");
  assert.equal(
    (await inspect(installation, blockedKeyed.jobId)).job.state,
    "queued",
  );

  await release(installation, firstKeyed.jobId);
  await waitForState(installation, firstKeyed.jobId, "succeeded");
  await waitForState(installation, blockedKeyed.jobId, "running");
  assert.equal(
    (await inspect(installation, unrelated.jobId)).job.state,
    "running",
  );
});

test("a startup-loaded capacity reduction blocks future admission without preempting active Attempts", async (t) => {
  const installation = await createInstallation(2);
  let daemon = await startDaemon(installation);
  const jobs: DurableJob[] = [];
  t.after(async () => {
    await cleanupJobs(installation, jobs).catch(() => undefined);
    await daemon.stop().catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation);
  const [first, second] = await Promise.all([
    submit(installation, definitionId, "before-capacity-change-1"),
    submit(installation, definitionId, "before-capacity-change-2"),
  ]);
  jobs.push(first, second);
  await Promise.all([
    waitForState(installation, first.jobId, "running"),
    waitForState(installation, second.jobId, "running"),
  ]);

  await daemon.stop();
  await applyHostConfiguration(
    JSON.stringify(configurationWithCapacity(1)),
    installation.env,
  );
  daemon = await startDaemon(installation);
  assert.equal((await inspect(installation, first.jobId)).job.state, "running");
  assert.equal(
    (await inspect(installation, second.jobId)).job.state,
    "running",
  );

  const queued = await submit(
    installation,
    definitionId,
    "after-capacity-reduction",
  );
  jobs.push(queued);
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.equal((await inspect(installation, queued.jobId)).job.state, "queued");

  await release(installation, first.jobId);
  await waitForState(installation, first.jobId, "succeeded");
  assert.equal((await inspect(installation, queued.jobId)).job.state, "queued");
  assert.equal(
    (await inspect(installation, second.jobId)).job.state,
    "running",
  );

  await release(installation, second.jobId);
  await waitForState(installation, second.jobId, "succeeded");
  await waitForState(installation, queued.jobId, "running");

  const waitingForIncrease = await submit(
    installation,
    definitionId,
    "after-capacity-increase",
  );
  jobs.push(waitingForIncrease);
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.equal(
    (await inspect(installation, waitingForIncrease.jobId)).job.state,
    "queued",
  );

  await daemon.stop();
  await applyHostConfiguration(
    JSON.stringify(configurationWithCapacity(2)),
    installation.env,
  );
  daemon = await startDaemon(installation);
  assert.equal(
    (await inspect(installation, queued.jobId)).job.state,
    "running",
  );
  await waitForState(installation, waitingForIncrease.jobId, "running");
});

test("an unresolved Execution hold consumes capacity and fences its captured Concurrency key through the protocol", async (t) => {
  const installation = await createInstallation(2);
  const migration = await runQueueMigrationGate(installation.stateRoot);
  const domain = openQueueState(
    migration.databasePath,
    {
      hostConfiguration: installation.configuration,
      hostConfigurationFile: join(installation.root, "host.json"),
    },
    { clock: installation.clock },
  );
  const keyed = domain.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [installation.fixturePath, installation.fixtureRoot],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
      concurrencyKey: "held-resource",
    }),
  );
  domain.enableDefinition(keyed.definitionId);
  const unrelated = domain.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [installation.fixturePath, installation.fixtureRoot],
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
  domain.enableDefinition(unrelated.definitionId);
  const uncertain = domain.triggerJob(
    keyed.definitionId,
    "execution-hold-origin",
    null,
  );
  assert.equal(uncertain.kind, "accepted");
  assert.ok(uncertain.kind === "accepted");
  const claimed = domain.claimNextQueuedJob();
  assert.ok(claimed !== undefined);
  assert.equal(
    domain.reconcileAttemptUnknown(claimed.attemptId, claimed.ownershipFence),
    true,
  );
  domain.close();

  const daemon = await startDaemon(installation);
  const jobs: DurableJob[] = [];
  t.after(async () => {
    await requestQueueExecutionHoldRelease(
      installation.env,
      uncertain.job.jobId,
    ).catch(() => undefined);
    await cleanupJobs(installation, jobs).catch(() => undefined);
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const heldInspection = await inspect(installation, uncertain.job.jobId);
  assert.equal(heldInspection.job.state, "unknown");
  assert.equal(heldInspection.executionHold?.status, "active");
  assert.equal(heldInspection.executionHold?.concurrencyKey, "held-resource");

  installation.clock.set("2030-01-01T00:00:01.000Z");
  const blocked = await submit(
    installation,
    keyed.definitionId,
    "blocked-by-hold",
  );
  installation.clock.set("2030-01-01T00:00:02.000Z");
  const admitted = await submit(
    installation,
    unrelated.definitionId,
    "admitted-beside-hold",
  );
  installation.clock.set("2030-01-01T00:00:03.000Z");
  const capacityBlocked = await submit(
    installation,
    unrelated.definitionId,
    "capacity-blocked-by-hold",
  );
  jobs.push(blocked, admitted, capacityBlocked);
  await waitForState(installation, admitted.jobId, "running");
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.equal(
    (await inspect(installation, blocked.jobId)).job.state,
    "queued",
  );
  assert.equal(
    (await inspect(installation, capacityBlocked.jobId)).job.state,
    "queued",
  );

  await requestQueueExecutionHoldRelease(installation.env, uncertain.job.jobId);
  assert.equal(
    (await inspect(installation, admitted.jobId)).job.state,
    "running",
  );
  await waitForState(installation, blocked.jobId, "running");
  assert.equal(
    (await inspect(installation, capacityBlocked.jobId)).job.state,
    "queued",
  );
});

test("Retry re-eligibility preserves FIFO while capacity and Concurrency keys skip blocked work", async (t) => {
  const installation = await createInstallation(2);
  installation.clock.set(new Date().toISOString());
  const daemon = await startDaemon(installation);
  const jobs: DurableJob[] = [];
  t.after(async () => {
    await cleanupJobs(installation, jobs).catch(() => undefined);
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const retryDefinition = await applyDefinition(
    installation,
    "retry-resource",
    { maxAttempts: 2, mode: "fail-once" },
  );
  const blockerDefinition = await applyDefinition(
    installation,
    "retry-resource",
  );
  const unrelatedDefinition = await applyDefinition(installation);

  const retryJob = await submit(
    installation,
    retryDefinition,
    "retry-fifo-origin",
  );
  jobs.push(retryJob);
  const waiting = await waitForState(
    installation,
    retryJob.jobId,
    "retry_wait",
  );
  const retryEvidence = waiting.automaticRetries[0];
  assert.ok(retryEvidence !== undefined);
  assert.equal(retryEvidence.delayMs, 5_000);
  installation.clock.set(
    new Date(Date.parse(retryEvidence.eligibleAt) + 1_000).toISOString(),
  );

  const keyBlocker = await submit(
    installation,
    blockerDefinition,
    "retry-key-blocker",
  );
  const capacityPeer = await submit(
    installation,
    unrelatedDefinition,
    "retry-capacity-peer",
  );
  jobs.push(keyBlocker, capacityPeer);
  await Promise.all([
    waitForState(installation, keyBlocker.jobId, "running"),
    waitForState(installation, capacityPeer.jobId, "running"),
  ]);

  installation.clock.advanceMonotonic(5_000);
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.equal(
    (await inspect(installation, retryJob.jobId)).job.state,
    "retry_wait",
  );

  const bypass = await submit(
    installation,
    unrelatedDefinition,
    "retry-blocked-head-bypass",
  );
  jobs.push(bypass);
  await release(installation, capacityPeer.jobId);
  await waitForState(installation, capacityPeer.jobId, "succeeded");
  await waitForState(installation, bypass.jobId, "running");
  assert.equal(
    (await inspect(installation, retryJob.jobId)).job.state,
    "retry_wait",
  );

  const newer = await submit(
    installation,
    unrelatedDefinition,
    "retry-newer-eligible-job",
  );
  jobs.push(newer);
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal((await inspect(installation, newer.jobId)).job.state, "queued");

  await release(installation, keyBlocker.jobId);
  await waitForState(installation, keyBlocker.jobId, "succeeded");
  const runningRetry = await waitForState(
    installation,
    retryJob.jobId,
    "running",
  );
  assert.equal(runningRetry.attempts.length, 2);
  assert.equal(
    runningRetry.attempts[0]?.outcome?.code,
    "COMMAND_EXITED_NONZERO",
  );
  assert.equal(runningRetry.attempts[1]?.state, "running");
  assert.equal((await inspect(installation, newer.jobId)).job.state, "queued");

  await release(installation, retryJob.jobId);
  await waitForState(installation, retryJob.jobId, "succeeded");
  await waitForState(installation, newer.jobId, "running");
  await Promise.all([
    release(installation, bypass.jobId),
    release(installation, newer.jobId),
  ]);
  await Promise.all([
    waitForState(installation, bypass.jobId, "succeeded"),
    waitForState(installation, newer.jobId, "succeeded"),
  ]);
});
