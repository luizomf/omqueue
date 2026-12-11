import assert from "node:assert/strict";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import type { ClaimedAttempt } from "../src/definition-store.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobCancel,
  requestQueueJobInspect,
  requestQueueTrigger,
} from "../src/protocol.js";
import type {
  CancellationRequestResult,
  DurableJob,
  JobInspection,
} from "../src/trigger.js";

const POLL_MS = 20;
const WAIT_MS = 15_000;

class ControlledClock {
  #utc = Date.now();
  #monotonic = 0;

  now(): Date {
    return new Date(this.#utc);
  }

  monotonicNow(): number {
    return this.#monotonic;
  }

  advance(milliseconds: number): void {
    this.#utc += milliseconds;
    this.#monotonic += milliseconds;
  }
}

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly fixturePath: string;
  readonly fixtureRoot: string;
  readonly clock: ControlledClock;
}

interface RunningDaemon {
  stop(): Promise<void>;
}

function configuration(): HostConfiguration {
  const value = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (value.dispatcher as { capacity: number }).capacity = 1;
  Object.assign(
    value.supervision as {
      cancellationGraceMs: number;
      leaseHeartbeatMs: number;
      leaseStaleAfterMs: number;
      reconciliationWindowMs: number;
    },
    {
      cancellationGraceMs: 100,
      leaseHeartbeatMs: 50,
      leaseStaleAfterMs: 200,
      reconciliationWindowMs: 300,
    },
  );
  return value;
}

async function createInstallation(): Promise<Installation> {
  const root = await mkdtemp("/tmp/omqueue-waiting-cancel-");
  const home = join(root, "home");
  const configHome = join(root, "config");
  const stateHome = join(root, "state");
  const runtimeHome = join(root, "runtime");
  const fixtureRoot = join(root, "fixture");
  await Promise.all([
    mkdir(home, { mode: 0o700 }),
    mkdir(configHome, { mode: 0o755 }),
    mkdir(stateHome, { mode: 0o755 }),
    mkdir(runtimeHome, { mode: 0o700 }),
    mkdir(join(fixtureRoot, "started"), { recursive: true, mode: 0o700 }),
    mkdir(join(fixtureRoot, "release"), { recursive: true, mode: 0o700 }),
    mkdir(join(fixtureRoot, "launches"), { recursive: true, mode: 0o700 }),
  ]);
  await chmod(runtimeHome, 0o700);
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  await applyHostConfiguration(JSON.stringify(configuration()), env);
  const fixturePath = join(root, "controlled-command.mjs");
  await writeFile(
    fixturePath,
    `import { access, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
const [root, mode] = process.argv.slice(2);
const jobId = process.env.OMQUEUE_JOB_ID;
const launchPath = join(root, "launches", jobId);
let launches = 0;
try { launches = Number(await readFile(launchPath, "utf8")); } catch {}
launches += 1;
await writeFile(launchPath, String(launches), { mode: 0o600 });
await writeFile(join(root, "started", jobId), jobId, { mode: 0o600 });
if (mode === "fail-once" && launches === 1) process.exit(7);
for (;;) {
  try { await access(join(root, "release", jobId)); break; }
  catch { await new Promise((resolve) => setTimeout(resolve, 10)); }
}
`,
    { mode: 0o600 },
  );
  return {
    root,
    env,
    fixturePath,
    fixtureRoot,
    clock: new ControlledClock(),
  };
}

async function startDaemon(
  installation: Installation,
  afterClaim?: (attempt: ClaimedAttempt) => Promise<void>,
): Promise<RunningDaemon> {
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const stopped = runForegroundDaemon({
    env: installation.env,
    clock: installation.clock,
    ...(afterClaim === undefined
      ? {}
      : { attemptRunnerOptions: { afterClaim } }),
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
    async stop(): Promise<void> {
      controller.abort();
      await stopped;
    },
  };
}

async function waitUntil(
  description: string,
  condition: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + WAIT_MS;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function applyDefinition(
  installation: Installation,
  mode: "wait" | "fail-once",
  maxAttempts = 1,
): Promise<string> {
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [installation.fixturePath, installation.fixtureRoot, mode],
        workingDirectory: installation.root,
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
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  return definition.definitionId;
}

async function submit(
  installation: Installation,
  definitionId: string,
  key: string,
  label?: string,
): Promise<DurableJob> {
  return requestQueueTrigger(
    installation.env,
    definitionId,
    key,
    null,
    undefined,
    undefined,
    label,
  );
}

async function waitForState(
  installation: Installation,
  jobId: string,
  state: DurableJob["state"],
): Promise<JobInspection> {
  let inspection: JobInspection | undefined;
  await waitUntil(`Job ${jobId} to become ${state}`, async () => {
    inspection = await requestQueueJobInspect(installation.env, jobId);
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

async function launchCount(
  installation: Installation,
  jobId: string,
): Promise<number> {
  try {
    return Number(
      await readFile(join(installation.fixtureRoot, "launches", jobId), "utf8"),
    );
  } catch {
    return 0;
  }
}

function assertOneCancellationTransition(
  results: readonly CancellationRequestResult[],
): string {
  assert.equal(results.filter((result) => result.changed).length, 1);
  assert.equal(
    new Set(results.map((result) => result.cancellation.requestId)).size,
    1,
  );
  const requestId = results[0]?.cancellation.requestId;
  assert.ok(requestId !== undefined);
  return requestId;
}

test("concurrent queued Cancellation is direct, idempotent, and restart-safe without an Attempt or launch", async (t) => {
  const installation = await createInstallation();
  let daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop().catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation, "wait");
  const blocker = await submit(installation, definitionId, "queued-blocker");
  await waitForState(installation, blocker.jobId, "running");
  const label = "Queued Cancellation";
  const queued = await submit(
    installation,
    definitionId,
    "queued-cancelled",
    label,
  );
  assert.equal(
    (await requestQueueJobInspect(installation.env, queued.jobId)).job.state,
    "queued",
  );

  const results = await Promise.all(
    Array.from({ length: 24 }, () =>
      requestQueueJobCancel(installation.env, queued.jobId),
    ),
  );
  const requestId = assertOneCancellationTransition(results);
  for (const result of results) {
    assert.equal(result.job.state, "cancelled");
    assert.equal(result.job.label, label);
    assert.equal(result.cancellation.attemptId, null);
    assert.equal(result.cancellation.status, "cancelled");
    assert.equal(result.cancellation.signalDeliveredAt, null);
    assert.equal(
      result.cancellation.resolvedAt,
      result.cancellation.requestedAt,
    );
  }

  await daemon.stop();
  daemon = await startDaemon(installation);
  installation.clock.advance(60_000);
  await new Promise((resolve) => setTimeout(resolve, 250));
  const repeated = await requestQueueJobCancel(installation.env, queued.jobId);
  assert.equal(repeated.changed, false);
  assert.equal(repeated.cancellation.requestId, requestId);
  const inspection = await requestQueueJobInspect(
    installation.env,
    queued.jobId,
  );
  assert.equal(inspection.job.state, "cancelled");
  assert.equal(inspection.job.label, label);
  assert.equal(inspection.attempts.length, 0);
  assert.equal(await launchCount(installation, queued.jobId), 0);

  const events = (
    await requestQueueEventCatchUp(installation.env, 200)
  ).events.filter((event) => event.jobId === queued.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLED").length,
    1,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLATION_REQUESTED")
      .length,
    0,
  );

  await release(installation, blocker.jobId);
  await waitForState(installation, blocker.jobId, "succeeded");
});

test("concurrent retry_wait Cancellation preserves Retry history and prevents another Attempt across restart", async (t) => {
  const installation = await createInstallation();
  let daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop().catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation, "fail-once", 2);
  const job = await submit(installation, definitionId, "retry-wait-cancelled");
  const waiting = await waitForState(installation, job.jobId, "retry_wait");
  assert.equal(waiting.attempts.length, 1);
  assert.equal(waiting.automaticRetries.length, 1);
  assert.equal(waiting.automaticRetries[0]?.claimedAt, null);

  const results = await Promise.all(
    Array.from({ length: 24 }, () =>
      requestQueueJobCancel(installation.env, job.jobId),
    ),
  );
  assertOneCancellationTransition(results);
  assert.ok(results.every((result) => result.job.state === "cancelled"));
  assert.ok(results.every((result) => result.cancellation.attemptId === null));

  installation.clock.advance(5_001);
  await new Promise((resolve) => setTimeout(resolve, 250));
  await daemon.stop();
  installation.clock.advance(60_000);
  daemon = await startDaemon(installation);
  await new Promise((resolve) => setTimeout(resolve, 250));

  const cancelled = await requestQueueJobInspect(installation.env, job.jobId);
  assert.equal(cancelled.job.state, "cancelled");
  assert.equal(cancelled.attempts.length, 1);
  assert.equal(cancelled.attempts[0]?.outcome?.code, "COMMAND_EXITED_NONZERO");
  assert.equal(cancelled.automaticRetries.length, 1);
  assert.equal(cancelled.automaticRetries[0]?.claimedAt, null);
  assert.equal(await launchCount(installation, job.jobId), 1);
  const events = (
    await requestQueueEventCatchUp(installation.env, 200)
  ).events.filter((event) => event.jobId === job.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLED").length,
    1,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_RETRY_SCHEDULED").length,
    1,
  );
});

test("Cancellation at the atomic claim boundary follows the active path before launch", async (t) => {
  const installation = await createInstallation();
  let pauseNextClaim = false;
  let enteredClaim!: (attempt: ClaimedAttempt) => void;
  const claimEntered = new Promise<ClaimedAttempt>(
    (resolve) => (enteredClaim = resolve),
  );
  let continueClaim!: () => void;
  const claimMayContinue = new Promise<void>(
    (resolve) => (continueClaim = resolve),
  );
  const daemon = await startDaemon(installation, async (attempt) => {
    if (!pauseNextClaim) return;
    pauseNextClaim = false;
    enteredClaim(attempt);
    await claimMayContinue;
  });
  t.after(async () => {
    continueClaim();
    await daemon.stop().catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation, "wait");
  const blocker = await submit(installation, definitionId, "boundary-blocker");
  await waitForState(installation, blocker.jobId, "running");
  pauseNextClaim = true;
  const candidate = await submit(
    installation,
    definitionId,
    "boundary-candidate",
  );
  await release(installation, blocker.jobId);
  await waitForState(installation, blocker.jobId, "succeeded");

  const claimed = await claimEntered;
  assert.equal(claimed.jobId, candidate.jobId);
  const beforeLaunch = await requestQueueJobInspect(
    installation.env,
    candidate.jobId,
  );
  assert.equal(beforeLaunch.job.state, "running");
  assert.equal(beforeLaunch.attempts.length, 1);
  assert.equal(await launchCount(installation, candidate.jobId), 0);

  const results = await Promise.all(
    Array.from({ length: 24 }, () =>
      requestQueueJobCancel(installation.env, candidate.jobId),
    ),
  );
  const requestId = assertOneCancellationTransition(results);
  assert.ok(results.every((result) => result.job.state === "cancel_requested"));
  assert.ok(results.every((result) => result.cancellation.attemptId !== null));
  assert.equal(await launchCount(installation, candidate.jobId), 0);

  continueClaim();
  const cancelled = await waitForState(
    installation,
    candidate.jobId,
    "cancelled",
  );
  assert.equal(cancelled.attempts.length, 1);
  assert.equal(cancelled.attempts[0]?.outcome?.code, "CANCELLATION_CONFIRMED");
  assert.equal(cancelled.cancellation?.requestId, requestId);
  assert.equal(cancelled.cancellation?.status, "cancelled");
  assert.equal(await launchCount(installation, candidate.jobId), 1);
  const events = (
    await requestQueueEventCatchUp(installation.env, 200)
  ).events.filter((event) => event.jobId === candidate.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLATION_REQUESTED")
      .length,
    1,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLED").length,
    1,
  );
});

test("a claim-winning Job follows active Cancellation durably through immediate daemon restart", async (t) => {
  const installation = await createInstallation();
  let daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop().catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const definitionId = await applyDefinition(installation, "wait");
  const blocker = await submit(installation, definitionId, "claim-blocker");
  await waitForState(installation, blocker.jobId, "running");
  const candidate = await submit(installation, definitionId, "claim-winner");
  await release(installation, blocker.jobId);
  await waitForState(installation, blocker.jobId, "succeeded");
  const running = await waitForState(installation, candidate.jobId, "running");
  assert.equal(running.attempts.length, 1);
  await waitUntil(
    "claimed candidate launch",
    async () => (await launchCount(installation, candidate.jobId)) === 1,
  );

  const results = await Promise.all(
    Array.from({ length: 16 }, () =>
      requestQueueJobCancel(installation.env, candidate.jobId),
    ),
  );
  const requestId = assertOneCancellationTransition(results);
  assert.ok(results.every((result) => result.cancellation.attemptId !== null));
  await daemon.stop();
  daemon = await startDaemon(installation);

  const cancelled = await waitForState(
    installation,
    candidate.jobId,
    "cancelled",
  );
  assert.equal(cancelled.attempts.length, 1);
  assert.equal(cancelled.attempts[0]?.outcome?.code, "CANCELLATION_CONFIRMED");
  assert.equal(cancelled.cancellation?.requestId, requestId);
  assert.equal(cancelled.cancellation?.status, "cancelled");
  assert.equal(await launchCount(installation, candidate.jobId), 1);
  const events = (
    await requestQueueEventCatchUp(installation.env, 200)
  ).events.filter((event) => event.jobId === candidate.jobId);
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLATION_REQUESTED")
      .length,
    1,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLED").length,
    1,
  );
});
