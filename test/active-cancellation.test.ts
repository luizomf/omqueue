import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import {
  chmod,
  lstat,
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
import { parseDefinitionApplyPayload } from "../src/definition.js";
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

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);
const WAIT_MS = 15_000;

interface Installation {
  readonly root: string;
  readonly stateRoot: string;
  readonly env: NodeJS.ProcessEnv;
  readonly fixturePath: string;
}

interface RunningDaemon {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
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
  const root = await mkdtemp(join(tmpdir(), "omq-cancel-"));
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

  const fixturePath = join(root, "cancellation-fixture.mjs");
  await writeFile(
    fixturePath,
    `import { spawn } from "node:child_process";
import { access, rename, writeFile } from "node:fs/promises";
const [mode, recordPath, releasePath, markerPath] = process.argv.slice(2);
const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
const waitFor = async (path) => {
  for (;;) {
    try { await access(path); return; } catch { await delay(10); }
  }
};
if (mode === "member-cooperative") {
  process.on("SIGTERM", () => void writeFile(markerPath, "member-term").then(() => process.exit(0)));
  setInterval(() => undefined, 1000);
} else if (mode === "member-uncooperative") {
  process.on("SIGTERM", () => undefined);
  setInterval(() => undefined, 1000);
} else if (mode === "cooperative") {
  await writeFile(recordPath, JSON.stringify({ pid: process.pid }), "utf8");
  process.on("SIGTERM", () => void writeFile(markerPath, "term").then(() => process.exit(0)));
  setInterval(() => undefined, 1000);
} else if (mode === "uncooperative" || mode === "descendant") {
  const memberMode = mode === "descendant" ? "member-cooperative" : "member-uncooperative";
  const member = spawn(process.execPath, [process.argv[1], memberMode, recordPath, releasePath, markerPath + ".member"], {
    env: process.env,
    stdio: ["ignore", "inherit", "inherit"],
  });
  member.unref();
  await writeFile(recordPath, JSON.stringify({ pid: process.pid, memberPid: member.pid }), "utf8");
  if (mode === "descendant") {
    process.on("SIGTERM", () => void writeFile(markerPath, "parent-term").then(() => process.exit(0)));
  } else {
    process.on("SIGTERM", () => undefined);
  }
  setInterval(() => undefined, 1000);
} else if (mode === "late") {
  await writeFile(recordPath, JSON.stringify({ pid: process.pid }), "utf8");
  await waitFor(releasePath);
} else if (mode === "cancel-output") {
  await writeFile(recordPath, JSON.stringify({ pid: process.pid }), "utf8");
  process.once("SIGTERM", () => {
    process.stdout.write(Buffer.alloc(2048), () => process.exit(0));
  });
  setInterval(() => undefined, 1000);
} else if (mode === "cancel-result-invalid") {
  await writeFile(recordPath, JSON.stringify({ pid: process.pid }), "utf8");
  process.once("SIGTERM", () => void writeFile(process.env.OMQUEUE_RESULT_PATH, "invalid").then(() => process.exit(0)));
  setInterval(() => undefined, 1000);
} else if (mode === "cancel-result-oversized") {
  await writeFile(recordPath, JSON.stringify({ pid: process.pid }), "utf8");
  process.once("SIGTERM", () => void writeFile(process.env.OMQUEUE_RESULT_PATH + ".atomic", Buffer.alloc(2048)).then(() => rename(process.env.OMQUEUE_RESULT_PATH + ".atomic", process.env.OMQUEUE_RESULT_PATH)).then(() => process.exit(0)));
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
  };
}

function startDaemon(installation: Installation): RunningDaemon {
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

async function waitForDaemon(
  installation: Installation,
  daemon: RunningDaemon,
): Promise<void> {
  const socketPath = join(
    installation.env.XDG_RUNTIME_DIR as string,
    "omqueue",
    "queue.sock",
  );
  await waitUntil("Queue daemon", async () => {
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(daemon.output.stderr);
    }
    try {
      return (
        (await lstat(socketPath)).isSocket() &&
        daemon.output.stdout.includes("Queue daemon ready:")
      );
    } catch {
      return false;
    }
  });
}

async function stopDaemon(daemon: RunningDaemon): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGTERM");
  await new Promise<void>((resolve) =>
    daemon.child.once("close", () => resolve()),
  );
}

async function createDefinition(
  installation: Installation,
  mode: string,
  recordPath: string,
  releasePath: string,
  markerPath: string,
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
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  return definition.definitionId;
}

async function submitFixture(
  installation: Installation,
  mode: string,
): Promise<{
  readonly job: DurableJob;
  readonly recordPath: string;
  readonly releasePath: string;
  readonly markerPath: string;
  readonly record: FixtureRecord;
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
      const value = JSON.parse(
        await readFile(recordPath, "utf8"),
      ) as FixtureRecord;
      if (!Number.isSafeInteger(value.pid) || value.pid <= 0) return false;
      record = value;
      return true;
    } catch {
      return false;
    }
  });
  return {
    job,
    recordPath,
    releasePath,
    markerPath,
    record: record as FixtureRecord,
  };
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

test("active Cancellation confirms cooperative, forced, and descendant process-group outcomes with idempotent protocol and CLI observation", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForDaemon(installation, daemon);

  for (const mode of ["cooperative", "uncooperative", "descendant"] as const) {
    const fixture = await submitFixture(installation, mode);
    const runnerIdentity = await captureProcessIdentity(fixture.record.pid);
    const memberIdentity =
      fixture.record.memberPid === undefined
        ? undefined
        : await captureProcessIdentity(fixture.record.memberPid);

    const cancellationStartedAt = Date.now();
    const cli = await runCli(
      ["job", "cancel", fixture.job.jobId, "--json"],
      installation.env,
    );
    assert.equal(cli.code, 0, cli.stderr);
    const requested = JSON.parse(cli.stdout) as {
      readonly result: Awaited<ReturnType<typeof requestQueueJobCancel>>;
    };
    assert.equal(requested.result.changed, true);
    assert.equal(requested.result.job.state, "cancel_requested");
    assert.equal(requested.result.cancellation.status, "requested");
    const repeated = await requestQueueJobCancel(
      installation.env,
      fixture.job.jobId,
    );
    assert.equal(repeated.changed, false);
    assert.equal(
      repeated.cancellation.requestId,
      requested.result.cancellation.requestId,
    );
    const repeatedHuman = await runCli(
      ["job", "cancel", fixture.job.jobId],
      installation.env,
    );
    assert.equal(repeatedHuman.code, 0, repeatedHuman.stderr);
    assert.match(
      repeatedHuman.stdout,
      /Cancellation request: changed=false status=requested/u,
    );
    assert.match(
      repeatedHuman.stdout,
      new RegExp(`requestId=${requested.result.cancellation.requestId}`, "u"),
    );
    assert.match(repeatedHuman.stdout, /Job .* cancel_requested/u);

    const terminal = await waitForJobState(
      installation,
      fixture.job.jobId,
      "cancelled",
    );
    assert.equal(terminal.attempts[0]?.state, "cancelled");
    assert.equal(terminal.attempts[0]?.outcome?.code, "CANCELLATION_CONFIRMED");
    assert.equal(terminal.cancellation?.status, "cancelled");
    assert.ok(terminal.cancellation?.signalDeliveredAt !== null);
    if (mode === "uncooperative") {
      assert.equal(terminal.attempts[0]?.outcome?.exitSignal, "SIGKILL");
      assert.ok(Date.now() - cancellationStartedAt >= 100);
    }
    await waitForDead(runnerIdentity);
    if (memberIdentity !== undefined) await waitForDead(memberIdentity);
    if (mode === "cooperative") {
      assert.equal(await readFile(fixture.markerPath, "utf8"), "term");
    }
    if (mode === "descendant") {
      assert.equal(await readFile(fixture.markerPath, "utf8"), "parent-term");
      assert.equal(
        await readFile(`${fixture.markerPath}.member`, "utf8"),
        "member-term",
      );
    }
  }

  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLATION_REQUESTED")
      .length,
    3,
  );
  assert.equal(
    events.filter((event) => event.eventCode === "JOB_CANCELLED").length,
    3,
  );
});

test("resource and Result failures stay authoritative without rewriting a delivered Cancellation as late", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForDaemon(installation, daemon);

  const cases = [
    ["cancel-output", "OUTPUT_LIMIT_EXCEEDED"],
    ["cancel-result-invalid", "RESULT_PUBLICATION_INVALID"],
    ["cancel-result-oversized", "RESULT_LIMIT_EXCEEDED"],
  ] as const;
  for (const [mode, outcomeCode] of cases) {
    const fixture = await submitFixture(installation, mode);
    const requested = await requestQueueJobCancel(
      installation.env,
      fixture.job.jobId,
    );
    assert.equal(requested.job.state, "cancel_requested");
    const terminal = await waitForJobState(
      installation,
      fixture.job.jobId,
      "failed",
    );
    assert.equal(terminal.attempts[0]?.state, "failed");
    assert.equal(terminal.attempts[0]?.outcome?.code, outcomeCode);
    assert.equal(terminal.cancellation?.status, "superseded");
    assert.ok(terminal.cancellation?.signalDeliveredAt !== null);
    assert.ok(terminal.cancellation?.resolvedAt !== null);
  }

  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  for (const eventCode of [
    "JOB_CANCELLATION_REQUESTED",
    "JOB_CANCELLATION_SUPERSEDED",
    "JOB_FAILED",
  ]) {
    assert.equal(
      events.filter((event) => event.eventCode === eventCode).length,
      cases.length,
    );
  }
  assert.equal(
    events.filter(
      (event) =>
        event.eventCode === "JOB_CANCELLATION_LATE" ||
        event.eventCode === "JOB_CANCELLED",
    ).length,
    0,
  );
});

test("a queued Job cancels directly without creating an Attempt", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForDaemon(installation, daemon);

  const active = await submitFixture(installation, "uncooperative");
  const suffix = `queued-${crypto.randomUUID()}`;
  const queuedDefinitionId = await createDefinition(
    installation,
    "late",
    join(installation.root, `${suffix}.json`),
    join(installation.root, `${suffix}.release`),
    join(installation.root, `${suffix}.marker`),
  );
  const queued = await requestQueueTrigger(
    installation.env,
    queuedDefinitionId,
    suffix,
    null,
  );
  const cancelled = await requestQueueJobCancel(installation.env, queued.jobId);
  assert.equal(cancelled.changed, true);
  assert.equal(cancelled.job.state, "cancelled");
  assert.equal(cancelled.cancellation.attemptId, null);
  assert.equal(cancelled.cancellation.status, "cancelled");
  assert.equal(cancelled.cancellation.signalDeliveredAt, null);
  assert.equal(
    cancelled.cancellation.resolvedAt,
    cancelled.cancellation.requestedAt,
  );
  const inspection = await requestQueueJobInspect(
    installation.env,
    queued.jobId,
  );
  assert.equal(inspection.job.state, "cancelled");
  assert.equal(inspection.attempts.length, 0);
  assert.deepEqual(inspection.cancellation, cancelled.cancellation);
  const repeatedCli = await runCli(
    ["job", "cancel", queued.jobId],
    installation.env,
  );
  assert.equal(repeatedCli.code, 0, repeatedCli.stderr);
  assert.match(
    repeatedCli.stdout,
    /Cancellation request: changed=false status=cancelled .*attemptId=none/u,
  );
  assert.match(repeatedCli.stdout, /Job .* cancelled/u);

  await requestQueueJobCancel(installation.env, active.job.jobId);
  await waitForJobState(installation, active.job.jobId, "cancelled");
});

test("natural terminal evidence wins the signal-delivery race and records active Cancellation as late", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForDaemon(installation, daemon);
  const fixture = await submitFixture(installation, "late");
  const runnerIdentity = await captureProcessIdentity(fixture.record.pid);
  const supervisor = await supervisorIdentity(installation, fixture.job.jobId);

  process.kill(supervisor.pid, "SIGSTOP");
  const requested = await requestQueueJobCancel(
    installation.env,
    fixture.job.jobId,
  );
  assert.equal(requested.job.state, "cancel_requested");
  await writeFile(fixture.releasePath, "release", "utf8");
  await waitUntil("naturally exited fixture evidence", async () => {
    const inspection = await inspectProcessIdentity(runnerIdentity);
    return (
      inspection.state === "alive" && inspection.snapshot.state.startsWith("Z")
    );
  });
  process.kill(supervisor.pid, "SIGCONT");

  const terminal = await waitForJobState(
    installation,
    fixture.job.jobId,
    "succeeded",
  );
  assert.equal(terminal.attempts[0]?.outcome?.code, "COMMAND_SUCCEEDED");
  assert.equal(terminal.cancellation?.status, "late");
  assert.equal(terminal.cancellation?.signalDeliveredAt, null);
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === fixture.job.jobId &&
        event.eventCode === "JOB_CANCELLATION_LATE",
    ).length,
    1,
  );
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === fixture.job.jobId &&
        event.eventCode === "JOB_SUCCEEDED",
    ).length,
    1,
  );
});

test("unconfirmed active Cancellation becomes immutable unknown with a non-expiring Execution hold", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  let processGroupId: number | undefined;
  t.after(async () => {
    if (processGroupId !== undefined) {
      try {
        process.kill(-processGroupId, "SIGKILL");
      } catch {
        // The owned fixture group may already be gone.
      }
    }
    await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForDaemon(installation, daemon);
  const fixture = await submitFixture(installation, "uncooperative");
  const runnerIdentity = await captureProcessIdentity(fixture.record.pid);
  const runnerInspection = await inspectProcessIdentity(runnerIdentity);
  assert.equal(runnerInspection.state, "alive");
  assert.ok(runnerInspection.state === "alive");
  processGroupId = runnerInspection.snapshot.processGroupId;
  const supervisor = await supervisorIdentity(installation, fixture.job.jobId);

  process.kill(supervisor.pid, "SIGSTOP");
  const request = await requestQueueJobCancel(
    installation.env,
    fixture.job.jobId,
  );
  assert.equal(request.job.state, "cancel_requested");
  process.kill(supervisor.pid, "SIGKILL");
  await waitForDead(supervisor);

  const unknown = await waitForJobState(
    installation,
    fixture.job.jobId,
    "unknown",
  );
  assert.equal(unknown.attempts[0]?.state, "unknown");
  assert.equal(unknown.attempts[0]?.outcome?.code, "EXECUTION_OUTCOME_UNKNOWN");
  assert.equal(unknown.cancellation?.status, "unknown");
  assert.equal(unknown.executionHold?.status, "active");
  assert.equal(unknown.executionHold?.releasedAt, null);
  await delay(250);
  const immutable = await requestQueueJobInspect(
    installation.env,
    fixture.job.jobId,
  );
  assert.equal(immutable.job.state, "unknown");
  assert.equal(immutable.cancellation?.status, "unknown");
  assert.equal(immutable.executionHold?.status, "active");
  assert.equal((await inspectProcessIdentity(runnerIdentity)).state, "alive");
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === fixture.job.jobId &&
        event.eventCode === "JOB_CANCELLATION_REQUESTED",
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
        event.eventCode === "JOB_CANCELLED",
    ).length,
    0,
  );
});
