import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import {
  attemptRuntimeDirectory,
  attemptSupervisorPath,
  readAttemptSupervisorRecord,
} from "../src/attempt-protocol.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import type { QueueClock } from "../src/definition-store.js";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  captureProcessIdentity,
  inspectProcessIdentity,
  type ProcessIdentity,
} from "../src/process-identity.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobCancel,
  requestQueueJobInspect,
  requestQueueTrigger,
} from "../src/protocol.js";
import type { DurableJob, JobInspection } from "../src/trigger.js";
import { REMOVE_TREE } from "./remove-tree.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);
const WAIT_MS = 15_000;

class ControlledClock implements QueueClock {
  #utc: number;
  #monotonic = 0;

  constructor(now = Date.now()) {
    this.#utc = now;
  }

  now(): Date {
    return new Date(this.#utc);
  }

  monotonicNow(): number {
    return this.#monotonic;
  }

  advance(milliseconds: number): void {
    this.advanceUtc(milliseconds);
    this.advanceMonotonic(milliseconds);
  }

  advanceUtc(milliseconds: number): void {
    this.#utc += milliseconds;
  }

  advanceMonotonic(milliseconds: number): void {
    this.#monotonic += milliseconds;
  }
}

interface Installation {
  readonly root: string;
  readonly stateRoot: string;
  readonly env: NodeJS.ProcessEnv;
  readonly fixturePath: string;
  /** Every fixture process a test started, reaped in its teardown. */
  readonly fixtures: ProcessIdentity[];
}

interface RunningDaemon {
  readonly controller: AbortController;
  readonly completion: Promise<void>;
}

interface FixtureRecord {
  readonly pid: number;
  readonly memberPid?: number;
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
      cancellationGraceMs: 150,
      leaseHeartbeatMs: 50,
      leaseStaleAfterMs: 150,
      reconciliationWindowMs: 150,
    },
  );
  return value;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function waitUntil(
  description: string,
  condition: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + WAIT_MS;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await delay(20);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function runCli(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<{
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}> {
  const child = spawn(process.execPath, [cliPath, ...arguments_], {
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  return await new Promise((resolve, reject) => {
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

async function createInstallation(): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omq-timeout-"));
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
  const hostPath = join(root, "host.json");
  await writeFile(hostPath, JSON.stringify(configuration()), "utf8");
  const applied = await runCli(["config", "apply", hostPath], env);
  assert.equal(applied.code, 0, applied.stderr);

  const fixturePath = join(root, "timeout-fixture.mjs");
  await writeFile(
    fixturePath,
    `import { spawn } from "node:child_process";
import { access, writeFile } from "node:fs/promises";
const [mode, recordPath, releasePath, markerPath] = process.argv.slice(2);
const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
const waitFor = async (path) => { for (;;) { try { await access(path); return; } catch { await delay(10); } } };
if (mode === "member") {
  process.on("SIGTERM", () => void writeFile(markerPath, "member-term").then(() => process.exit(0)));
  setInterval(() => undefined, 1000);
} else {
  let member;
  if (mode === "descendant") {
    member = spawn(process.execPath, [process.argv[1], "member", recordPath, releasePath, markerPath + ".member"], { env: process.env, stdio: ["ignore", "inherit", "inherit"] });
    member.unref();
  }
  await writeFile(recordPath, JSON.stringify({ pid: process.pid, memberPid: member?.pid }), "utf8");
  if (mode === "cooperative" || mode === "descendant") {
    process.on("SIGTERM", () => void writeFile(markerPath, "term").then(() => process.exit(0)));
  } else if (mode === "timeout-output") {
    process.on("SIGTERM", () => process.stdout.write(Buffer.alloc(2048), () => process.exit(0)));
  } else if (mode === "natural") {
    await waitFor(releasePath);
    process.exit(0);
  } else {
    process.on("SIGTERM", () => undefined);
  }
  setInterval(() => undefined, 1000);
}
`,
    { mode: 0o700 },
  );
  await chmod(fixturePath, 0o700);
  return {
    root,
    stateRoot: join(stateHome, "omqueue"),
    env,
    fixturePath,
    fixtures: [],
  };
}

async function startDaemon(
  installation: Installation,
  clock: ControlledClock,
): Promise<RunningDaemon> {
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const completion = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: () => ready(),
  });
  await Promise.race([
    readyPromise,
    completion.then(() => {
      throw new Error("Queue daemon stopped before becoming ready");
    }),
  ]);
  return { controller, completion };
}

async function stopDaemon(daemon: RunningDaemon): Promise<void> {
  daemon.controller.abort();
  await daemon.completion;
}

async function createDefinition(
  installation: Installation,
  mode: string,
  recordPath: string,
  releasePath: string,
  markerPath: string,
  timeoutMs: number | undefined,
  maxAttempts = 1,
): Promise<string> {
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [
          installation.fixturePath,
          mode,
          recordPath,
          releasePath,
          markerPath,
        ],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts },
      ...(timeoutMs === undefined ? {} : { executionTimeoutMs: timeoutMs }),
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  return definition.definitionId;
}

async function submitFixture(
  installation: Installation,
  mode: string,
  timeoutMs: number | undefined,
  maxAttempts = 1,
): Promise<{
  readonly job: DurableJob;
  readonly record: FixtureRecord;
  readonly releasePath: string;
  readonly markerPath: string;
}> {
  const suffix = `${mode}-${crypto.randomUUID()}`;
  const recordPath = join(installation.root, `${suffix}.json`);
  const releasePath = join(installation.root, `${suffix}.release`);
  const markerPath = join(installation.root, `${suffix}.marker`);
  const definitionId = await createDefinition(
    installation,
    mode,
    recordPath,
    releasePath,
    markerPath,
    timeoutMs,
    maxAttempts,
  );
  const job = await requestQueueTrigger(
    installation.env,
    definitionId,
    suffix,
    null,
  );
  let record: FixtureRecord | undefined;
  await waitUntil(`${mode} fixture start`, async () => {
    try {
      record = JSON.parse(await readFile(recordPath, "utf8")) as FixtureRecord;
      return Number.isSafeInteger(record.pid) && record.pid > 0;
    } catch {
      return false;
    }
  });
  for (const pid of [record?.pid, record?.memberPid]) {
    if (pid === undefined) continue;
    try {
      installation.fixtures.push(await captureProcessIdentity(pid));
    } catch {
      // Already gone: nothing to reap.
    }
  }
  return { job, record: record as FixtureRecord, releasePath, markerPath };
}

async function waitForJobState(
  installation: Installation,
  jobId: string,
  state: DurableJob["state"],
): Promise<JobInspection> {
  let inspection: JobInspection | undefined;
  await waitUntil(`Job ${jobId} ${state}`, async () => {
    inspection = await requestQueueJobInspect(installation.env, jobId);
    return inspection.job.state === state;
  });
  return inspection as JobInspection;
}

async function supervisorIdentity(
  installation: Installation,
  jobId: string,
): Promise<ProcessIdentity> {
  const inspection = await requestQueueJobInspect(installation.env, jobId);
  const attemptId = inspection.attempts[0]?.attemptId;
  assert.ok(attemptId !== undefined);
  let identity: ProcessIdentity | undefined;
  await waitUntil("Attempt supervisor identity", async () => {
    const record = await readAttemptSupervisorRecord(
      attemptSupervisorPath(
        attemptRuntimeDirectory(installation.stateRoot),
        attemptId,
      ),
    );
    if (record === undefined) return false;
    identity = {
      pid: record.supervisorPid,
      startEvidence: record.supervisorStartEvidence,
    };
    return true;
  });
  return identity as ProcessIdentity;
}

async function waitForDead(identity: ProcessIdentity): Promise<void> {
  await waitUntil(
    `process ${identity.pid} termination`,
    async () => (await inspectProcessIdentity(identity)).state === "dead",
  );
}

function killGroup(processGroupId: number): void {
  try {
    process.kill(-processGroupId, "SIGKILL");
  } catch {
    // The fixture group may already be gone.
  }
}

/**
 * SIGKILL every fixture the test started that is still alive, with its
 * process group, and wait until it is gone. Uncooperative fixtures ignore
 * SIGTERM, so a test that fails before the Queue kills them would otherwise
 * leave them running under PID 1 after the daemon stops (#215).
 */
async function reapFixtures(installation: Installation): Promise<void> {
  for (const identity of installation.fixtures) {
    const inspection = await inspectProcessIdentity(identity);
    if (inspection.state !== "alive") continue;
    killGroup(inspection.snapshot.processGroupId);
    try {
      process.kill(identity.pid, "SIGKILL");
    } catch {
      // Gone with its group.
    }
    await waitForDead(identity);
  }
}

test("elapsed monotonic Execution timeouts confirm graceful, forced, descendant, retry-eligible, protocol, CLI, and event evidence", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const daemon = await startDaemon(installation, clock);
  t.after(async () => {
    await reapFixtures(installation);
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, REMOVE_TREE);
  });

  for (const mode of ["cooperative", "uncooperative", "descendant"] as const) {
    const fixture = await submitFixture(
      installation,
      mode,
      1_000,
      mode === "cooperative" ? 2 : 1,
    );
    const runnerIdentity = await captureProcessIdentity(fixture.record.pid);
    const memberIdentity =
      fixture.record.memberPid === undefined
        ? undefined
        : await captureProcessIdentity(fixture.record.memberPid);
    const timeoutStartedAt = Date.now();
    clock.advance(1_001);
    const terminal = await waitForJobState(
      installation,
      fixture.job.jobId,
      mode === "cooperative" ? "retry_wait" : "failed",
    );
    assert.equal(terminal.attempts[0]?.state, "timed_out");
    assert.equal(terminal.attempts[0]?.outcome?.code, "EXECUTION_TIMED_OUT");
    assert.equal(terminal.executionTimeout?.status, "timed_out");
    assert.equal(
      terminal.executionTimeout?.automaticRetryEligible,
      mode === "cooperative",
    );
    assert.equal(
      terminal.automaticRetries.length,
      mode === "cooperative" ? 1 : 0,
    );
    assert.equal(
      terminal.automaticRetries[0]?.delayMs,
      mode === "cooperative" ? 5_000 : undefined,
    );
    assert.ok(terminal.executionTimeout?.signalDeliveredAt !== null);
    assert.equal(terminal.cancellation, null);
    await waitForDead(runnerIdentity);
    if (memberIdentity !== undefined) await waitForDead(memberIdentity);
    if (mode === "uncooperative") {
      assert.equal(terminal.attempts[0]?.outcome?.exitSignal, "SIGKILL");
      assert.ok(Date.now() - timeoutStartedAt >= 100);
    } else {
      assert.equal(await readFile(fixture.markerPath, "utf8"), "term");
    }
    if (mode === "descendant") {
      assert.equal(
        await readFile(`${fixture.markerPath}.member`, "utf8"),
        "member-term",
      );
    }
  }

  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) => event.eventCode === "JOB_EXECUTION_TIMEOUT_REQUESTED",
    ).length,
    3,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_TIMED_OUT").length,
    3,
  );
  const cli = await runCli(
    [
      "job",
      "inspect",
      events.find((event) => event.eventCode === "JOB_TIMED_OUT")
        ?.jobId as string,
    ],
    installation.env,
  );
  assert.equal(cli.code, 0, cli.stderr);
  assert.match(cli.stdout, /Execution timeout\n  Status: timed_out/u);
  assert.match(cli.stdout, /Outcome: EXECUTION_TIMED_OUT/u);
  const jsonCli = await runCli(
    [
      "job",
      "inspect",
      events.find((event) => event.eventCode === "JOB_TIMED_OUT")
        ?.jobId as string,
      "--json",
    ],
    installation.env,
  );
  assert.equal(jsonCli.code, 0, jsonCli.stderr);
  const jsonInspection = JSON.parse(jsonCli.stdout) as {
    readonly job: JobInspection;
  };
  assert.equal(jsonInspection.job.job.state, "retry_wait");
  assert.equal(
    jsonInspection.job.attempts[0]?.outcome?.code,
    "EXECUTION_TIMED_OUT",
  );
  assert.equal(jsonInspection.job.executionTimeout?.status, "timed_out");
});

test("live Execution timeout elapsed duration follows monotonic rather than UTC clock movement", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const daemon = await startDaemon(installation, clock);
  t.after(async () => {
    await reapFixtures(installation);
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, REMOVE_TREE);
  });

  const fixture = await submitFixture(installation, "cooperative", 1_000);
  clock.advanceUtc(24 * 60 * 60 * 1_000);
  await delay(250);
  const beforeMonotonicExpiry = await requestQueueJobInspect(
    installation.env,
    fixture.job.jobId,
  );
  assert.equal(beforeMonotonicExpiry.job.state, "running");
  assert.equal(beforeMonotonicExpiry.executionTimeout?.status, "pending");

  clock.advanceMonotonic(1_001);
  const timedOut = await waitForJobState(
    installation,
    fixture.job.jobId,
    "failed",
  );
  assert.equal(timedOut.attempts[0]?.outcome?.code, "EXECUTION_TIMED_OUT");
  assert.equal(timedOut.executionTimeout?.status, "timed_out");
});

test("omitted timeout runs without a default and deterministic Output failure supersedes elapsed timeout", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const daemon = await startDaemon(installation, clock);
  t.after(async () => {
    await reapFixtures(installation);
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, REMOVE_TREE);
  });

  const unbounded = await submitFixture(
    installation,
    "uncooperative",
    undefined,
  );
  clock.advance(24 * 60 * 60 * 1_000);
  await delay(250);
  const stillRunning = await requestQueueJobInspect(
    installation.env,
    unbounded.job.jobId,
  );
  assert.equal(stillRunning.job.state, "running");
  assert.equal(stillRunning.executionTimeout, null);
  await requestQueueJobCancel(installation.env, unbounded.job.jobId);
  await waitForJobState(installation, unbounded.job.jobId, "cancelled");

  const maximumSafeTimeout = await submitFixture(
    installation,
    "uncooperative",
    Number.MAX_SAFE_INTEGER,
  );
  const maximumSafeInspection = await requestQueueJobInspect(
    installation.env,
    maximumSafeTimeout.job.jobId,
  );
  assert.equal(maximumSafeInspection.job.state, "running");
  assert.equal(
    maximumSafeInspection.executionTimeout?.timeoutMs,
    Number.MAX_SAFE_INTEGER,
  );
  assert.equal(maximumSafeInspection.executionTimeout?.status, "pending");
  await requestQueueJobCancel(installation.env, maximumSafeTimeout.job.jobId);
  await waitForJobState(
    installation,
    maximumSafeTimeout.job.jobId,
    "cancelled",
  );

  const operatorCancelled = await submitFixture(
    installation,
    "cooperative",
    10_000,
  );
  await requestQueueJobCancel(installation.env, operatorCancelled.job.jobId);
  const cancelled = await waitForJobState(
    installation,
    operatorCancelled.job.jobId,
    "cancelled",
  );
  assert.equal(cancelled.cancellation?.status, "cancelled");
  assert.equal(cancelled.executionTimeout?.status, "not_reached");

  const output = await submitFixture(installation, "timeout-output", 1_000);
  clock.advance(1_001);
  const failed = await waitForJobState(
    installation,
    output.job.jobId,
    "failed",
  );
  assert.equal(failed.attempts[0]?.outcome?.code, "OUTPUT_LIMIT_EXCEEDED");
  assert.equal(failed.executionTimeout?.status, "superseded");
  assert.equal(failed.executionTimeout?.automaticRetryEligible, false);
});

test("daemon restart preserves the remaining Execution timeout and natural completion before control signal wins", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  let daemon = await startDaemon(installation, clock);
  t.after(async () => {
    await reapFixtures(installation);
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, REMOVE_TREE);
  });

  const restarted = await submitFixture(installation, "uncooperative", 1_000);
  clock.advance(400);
  await stopDaemon(daemon);
  daemon = await startDaemon(installation, clock);
  await delay(200);
  assert.equal(
    (await requestQueueJobInspect(installation.env, restarted.job.jobId)).job
      .state,
    "running",
  );
  clock.advance(601);
  const timedOut = await waitForJobState(
    installation,
    restarted.job.jobId,
    "failed",
  );
  assert.equal(timedOut.executionTimeout?.status, "timed_out");

  const natural = await submitFixture(installation, "natural", 1_000);
  const supervisor = await supervisorIdentity(installation, natural.job.jobId);
  process.kill(supervisor.pid, "SIGSTOP");
  clock.advance(1_001);
  await waitUntil("durable elapsed timeout intent", async () => {
    const inspection = await requestQueueJobInspect(
      installation.env,
      natural.job.jobId,
    );
    return inspection.executionTimeout?.status === "requested";
  });
  await writeFile(natural.releasePath, "release", "utf8");
  await delay(50);
  process.kill(supervisor.pid, "SIGCONT");
  const succeeded = await waitForJobState(
    installation,
    natural.job.jobId,
    "succeeded",
  );
  assert.equal(succeeded.attempts[0]?.outcome?.code, "COMMAND_SUCCEEDED");
  assert.equal(succeeded.executionTimeout?.status, "late");
  assert.equal(succeeded.executionTimeout?.signalDeliveredAt, null);
});

test("unconfirmed elapsed timeout becomes immutable unknown with an Execution hold", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  let daemon = await startDaemon(installation, clock);
  t.after(async () => {
    await reapFixtures(installation);
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, REMOVE_TREE);
  });

  const fixture = await submitFixture(installation, "uncooperative", 1_000);
  const runner = await captureProcessIdentity(fixture.record.pid);
  const runnerInspection = await inspectProcessIdentity(runner);
  assert.equal(runnerInspection.state, "alive");
  assert.ok(runnerInspection.state === "alive");
  const supervisor = await supervisorIdentity(installation, fixture.job.jobId);
  process.kill(supervisor.pid, "SIGSTOP");
  clock.advance(1_001);
  await waitUntil("persisted timeout request", async () => {
    const inspection = await requestQueueJobInspect(
      installation.env,
      fixture.job.jobId,
    );
    return inspection.executionTimeout?.status === "requested";
  });
  process.kill(supervisor.pid, "SIGKILL");
  await waitForDead(supervisor);
  await stopDaemon(daemon);

  const restart = startDaemon(installation, clock);
  setTimeout(() => clock.advance(1_000), 50).unref();
  daemon = await restart;
  const unknown = await waitForJobState(
    installation,
    fixture.job.jobId,
    "unknown",
  );
  assert.equal(unknown.attempts[0]?.outcome?.code, "EXECUTION_OUTCOME_UNKNOWN");
  assert.equal(unknown.executionTimeout?.status, "unknown");
  assert.equal(unknown.executionTimeout?.automaticRetryEligible, false);
  assert.equal(unknown.executionHold?.status, "active");
  assert.equal((await inspectProcessIdentity(runner)).state, "alive");
  await delay(250);
  const immutable = await requestQueueJobInspect(
    installation.env,
    fixture.job.jobId,
  );
  assert.equal(immutable.job.state, "unknown");
  assert.equal(immutable.executionHold?.status, "active");
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === fixture.job.jobId &&
        event.eventCode === "JOB_EXECUTION_TIMEOUT_REQUESTED",
    ).length,
    1,
  );
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === fixture.job.jobId &&
        event.eventCode === "JOB_EXECUTION_UNKNOWN",
    ).length,
    1,
  );
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === fixture.job.jobId &&
        event.eventCode === "JOB_TIMED_OUT",
    ).length,
    0,
  );
});
