import assert from "node:assert/strict";
import { createHook } from "node:async_hooks";
import { createHash, randomUUID } from "node:crypto";
import {
  spawn,
  type ChildProcess,
  type ChildProcessWithoutNullStreams,
} from "node:child_process";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rename,
  rm,
  symlink,
  unlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { connect } from "node:net";
import { DatabaseSync } from "node:sqlite";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import {
  attemptRuntimeDirectory,
  attemptTemporaryDirectory,
  removeAttemptTemporaryDirectory,
  attemptSupervisorPath,
  ensureAttemptRuntimeDirectory,
  parseTerminalAttemptPacket,
  publishAttemptSupervisorRecord,
  publishTerminalAttemptPacket,
  readAttemptSupervisorRecord,
  readTerminalAttemptPacket,
  type TerminalAttemptPacket,
} from "../src/attempt-protocol.js";
import {
  recoverAttemptSupervisors,
  startAttemptRunner,
} from "../src/attempt-runner.js";
import { openQueueState } from "../src/definition-store.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";
import {
  ensureOutputArtifactDirectory,
  outputArtifactPath,
} from "../src/output.js";
import {
  prepareResultArtifactPath,
  validateResultPublication,
} from "../src/result.js";
import {
  captureExclusiveProcessGroup,
  captureHostBootIdentity,
  captureProcessIdentity,
  hostBootIdentityMatchesProcessStartEvidence,
  hostBootTransitionProvesProcessTermination,
  inspectProcessIdentity,
  isHostBootIdentity,
  parseDarwinBootIdentity,
  waitForExclusiveProcessGroupCompletion,
  type ProcessIdentity,
} from "../src/process-identity.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobInspect,
  requestQueueStatus,
  requestQueueTrigger,
} from "../src/protocol.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";
import type { JobInspection } from "../src/trigger.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);
const WAIT_TIMEOUT_MS = 10_000;

interface Installation {
  readonly root: string;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly socketPath: string;
  readonly env: NodeJS.ProcessEnv;
}

interface RunningDaemon {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
}

interface FixtureProcesses {
  readonly initialPid: number;
  readonly memberPid: number;
}

function cloneConfiguration() {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as typeof DEFAULT_HOST_CONFIGURATION;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

// A process can exit between an identity check and the signal; ESRCH then
// means the goal (a dead process) is already met (#211).
function killIfPresent(pid: number): void {
  try {
    process.kill(pid, "SIGKILL");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
  }
}

async function waitUntil(
  description: string,
  condition: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await delay(20);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await lstat(path);
    return true;
  } catch {
    return false;
  }
}

async function createInstallation(
  configure?: (configuration: ReturnType<typeof cloneConfiguration>) => void,
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "oac-"));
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
    USER: "attempt-fixture-user",
    LOGNAME: "attempt-fixture-login",
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  const hostDocument = join(root, "host.json");
  const configuration = cloneConfiguration();
  configure?.(configuration);
  (configuration.pathRoots as Record<string, string>).workspace = root;
  await writeFile(hostDocument, JSON.stringify(configuration), "utf8");
  const applied = spawn(
    process.execPath,
    [cliPath, "config", "apply", hostDocument],
    {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  const result = await collectProcess(applied);
  assert.equal(result.code, 0, result.stderr);
  const stateRoot = join(stateHome, "omqueue");
  return {
    root,
    stateRoot,
    databasePath: join(stateRoot, "queue.sqlite3"),
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
    env,
  };
}

async function collectProcess(child: ChildProcess): Promise<{
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}> {
  return await new Promise((resolve, reject) => {
    let stdout = "";
    let stderr = "";
    child.stdout?.setEncoding("utf8");
    child.stderr?.setEncoding("utf8");
    child.stdout?.on("data", (chunk: string) => (stdout += chunk));
    child.stderr?.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolve({ code, stdout, stderr }));
  });
}

async function runCli(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<{
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}> {
  return collectProcess(
    spawn(process.execPath, [cliPath, ...arguments_], {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    }),
  );
}

async function exchangeProtocol(
  socketPath: string,
  request: Readonly<Record<string, unknown>>,
): Promise<Record<string, unknown>> {
  return await new Promise((resolve, reject) => {
    const socket = connect(socketPath);
    const chunks: Buffer[] = [];
    socket.once("connect", () => socket.end(`${JSON.stringify(request)}\n`));
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.once("error", reject);
    socket.once("close", () => {
      try {
        resolve(
          JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<
            string,
            unknown
          >,
        );
      } catch (error) {
        reject(error);
      }
    });
  });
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

async function waitForListeningSocket(
  installation: Installation,
  daemon: RunningDaemon,
): Promise<void> {
  await waitUntil("Queue daemon listening socket", async () => {
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(`Daemon exited during startup: ${daemon.output.stderr}`);
    }
    try {
      return (await lstat(installation.socketPath)).isSocket();
    } catch {
      return false;
    }
  });
}

async function waitForSocket(
  installation: Installation,
  daemon: RunningDaemon,
): Promise<void> {
  await waitUntil("Queue daemon socket", async () => {
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(`Daemon exited during startup: ${daemon.output.stderr}`);
    }
    try {
      return (
        (await lstat(installation.socketPath)).isSocket() &&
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
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      daemon.child.kill("SIGKILL");
      reject(new Error("Daemon did not stop after SIGTERM"));
    }, 5_000);
    daemon.child.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function writeProcessFixture(path: string): Promise<void> {
  await writeFile(
    path,
    `
      import { spawn } from "node:child_process";
      import { access, appendFile, writeFile } from "node:fs/promises";

      const delay = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));
      const waitFor = async (path) => {
        for (;;) {
          try {
            await access(path);
            return;
          } catch {
            await delay(20);
          }
        }
      };

      const [mode, recordPath, initialReleasePath, memberReleasePath, exitCode] = process.argv.slice(2);
      if (mode === "member") {
        await waitFor(recordPath);
        process.exit(0);
      }
      if (mode === "single" || mode === "reconnect") {
        await appendFile(recordPath + ".launches", String(process.pid) + "\\n", "utf8");
        if (mode === "reconnect") process.stdout.write("before-restart");
        await writeFile(recordPath, JSON.stringify({ initialPid: process.pid, memberPid: process.pid }), "utf8");
        await waitFor(initialReleasePath);
        if (mode === "reconnect") process.stdout.write("-after-restart");
        process.exit(Number(exitCode));
      }

      const member = spawn(
        process.execPath,
        [process.argv[1], "member", memberReleasePath, "unused", "unused", "0"],
        {
          detached: mode === "escaped",
          env: process.env,
          stdio:
            mode === "escaped"
              ? ["ignore", "inherit", "inherit"]
              : "ignore",
        },
      );
      member.unref();
      await writeFile(
        recordPath,
        JSON.stringify({ initialPid: process.pid, memberPid: member.pid }),
        "utf8",
      );
      await waitFor(initialReleasePath);
      process.exit(Number(exitCode));
    `,
    { mode: 0o755 },
  );
  await chmod(path, 0o755);
}

async function readFixtureProcesses(path: string): Promise<FixtureProcesses> {
  let processes: FixtureProcesses | undefined;
  await waitUntil(`fixture record ${path}`, async () => {
    try {
      const parsed = JSON.parse(
        await readFile(path, "utf8"),
      ) as Partial<FixtureProcesses>;
      if (
        !Number.isSafeInteger(parsed.initialPid) ||
        (parsed.initialPid ?? 0) <= 0 ||
        !Number.isSafeInteger(parsed.memberPid) ||
        (parsed.memberPid ?? 0) <= 0
      ) {
        return false;
      }
      processes = parsed as FixtureProcesses;
      return true;
    } catch {
      return false;
    }
  });
  assert.ok(processes !== undefined);
  return processes;
}

async function waitForIdentityState(
  identity: ProcessIdentity,
  expected: "alive" | "dead",
): Promise<void> {
  await waitUntil(`process ${identity.pid} to be ${expected}`, async () => {
    const inspection = await inspectProcessIdentity(identity);
    return inspection.state === expected;
  });
}

async function waitForTerminalJob(
  env: NodeJS.ProcessEnv,
  jobId: string,
): Promise<JobInspection> {
  let terminal: JobInspection | undefined;
  await waitUntil(`Job ${jobId} to become terminal`, async () => {
    const inspection = await requestQueueJobInspect(env, jobId);
    if (
      inspection.job.state === "succeeded" ||
      inspection.job.state === "failed"
    ) {
      terminal = inspection;
      return true;
    }
    return false;
  });
  assert.ok(terminal !== undefined);
  return terminal;
}

async function createEnabledDefinition(
  installation: Installation,
  fixturePath: string,
  arguments_: readonly string[],
): Promise<string> {
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: [fixturePath, ...arguments_],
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

function attemptLeaseHeartbeat(
  databasePath: string,
  attemptId: string,
): string | null {
  const database = new DatabaseSync(databasePath, {
    readOnly: true,
    timeout: 5_000,
  });
  try {
    const row = database
      .prepare(
        "SELECT lease_heartbeat_at AS heartbeat FROM attempts WHERE attempt_id = ?",
      )
      .get(attemptId) as { readonly heartbeat: string | null } | undefined;
    assert.ok(row !== undefined);
    return row.heartbeat;
  } finally {
    database.close();
  }
}

function terminalEventsFor(
  events: Awaited<ReturnType<typeof requestQueueEventCatchUp>>["events"],
  jobId: string,
) {
  return events.filter(
    (event) =>
      event.jobId === jobId &&
      (event.eventCode === "JOB_SUCCEEDED" || event.eventCode === "JOB_FAILED"),
  );
}

async function createClaimedAttemptFixture(
  root: string,
  idempotencyKey: string,
) {
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const migration = await runQueueMigrationGate(stateRoot);
  const hostConfiguration = cloneConfiguration();
  const state = openQueueState(
    migration.databasePath,
    { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
    { clock: { now: () => new Date("2026-08-08T12:00:04.000Z") } },
  );
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: root,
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
  state.enableDefinition(definition.definitionId);
  const admission = state.triggerJob(
    definition.definitionId,
    idempotencyKey,
    null,
  );
  assert.equal(admission.kind, "accepted");
  const claimed = state.claimNextQueuedJob();
  assert.ok(claimed !== undefined);
  return { stateRoot, hostConfiguration, state, claimed };
}

test("process and host-boot identity evidence is stable and rejects stale process starts", async (t) => {
  const hostBootIdentity = await captureHostBootIdentity();
  assert.equal(isHostBootIdentity(hostBootIdentity), true);
  assert.equal(await captureHostBootIdentity(), hostBootIdentity);
  const root = await mkdtemp(join(tmpdir(), "omq-process-identity-"));
  const releasePath = join(root, "release");
  const child = spawn(
    process.execPath,
    [
      "-e",
      "const fs=require('fs'); const p=process.argv[1]; const t=setInterval(()=>{if(fs.existsSync(p)){clearInterval(t);}},10)",
      releasePath,
    ],
    { stdio: "ignore" },
  );
  t.after(async () => {
    await writeFile(releasePath, "release", "utf8").catch(() => undefined);
    if (child.exitCode === null && child.signalCode === null)
      child.kill("SIGTERM");
    await rm(root, { recursive: true, force: true });
  });
  assert.ok(child.pid !== undefined);
  const identity = await captureProcessIdentity(child.pid);
  assert.equal(
    hostBootIdentityMatchesProcessStartEvidence(
      hostBootIdentity,
      identity.startEvidence,
    ),
    true,
  );
  if (hostBootIdentity.startsWith("linux:")) {
    assert.equal(
      hostBootIdentityMatchesProcessStartEvidence(
        hostBootIdentity,
        `${identity.startEvidence}:trailing`,
      ),
      false,
    );
    assert.equal(
      hostBootIdentityMatchesProcessStartEvidence(
        hostBootIdentity,
        `${hostBootIdentity}:not-ticks`,
      ),
      false,
    );
  }
  const firstDarwinBoot = "darwin:11111111-1111-1111-1111-111111111111:1000:0";
  const secondDarwinBoot = "darwin:22222222-2222-2222-2222-222222222222:2000:0";
  assert.equal(
    parseDarwinBootIdentity(
      "11111111-1111-1111-1111-111111111111\n{ sec = 1000, usec = 42 } Thu Jan  1 00:16:40 1970",
    ),
    "darwin:11111111-1111-1111-1111-111111111111:1000:42",
  );
  assert.equal(
    parseDarwinBootIdentity(
      "11111111-1111-1111-1111-111111111111\n{ sec = 1000, usec = 1000000 } Thu Jan 1 00:16:40 1970 trailing",
    ),
    undefined,
  );
  assert.equal(
    parseDarwinBootIdentity(
      "11111111-1111-1111-1111-111111111111\n{ sec = 1000, usec = 0 } Fri Jan 2 00:00:00 1970",
    ),
    undefined,
  );
  assert.equal(
    hostBootTransitionProvesProcessTermination(
      firstDarwinBoot,
      "darwin:Thu Jan 1 00:20:00 1970",
      secondDarwinBoot,
    ),
    true,
  );
  assert.equal(
    hostBootTransitionProvesProcessTermination(
      firstDarwinBoot,
      "darwin:Mon Feb 31 00:20:00 1970",
      secondDarwinBoot,
    ),
    false,
  );
  assert.equal(
    hostBootTransitionProvesProcessTermination(
      firstDarwinBoot,
      "darwin:Thu Jan 1 00:20:00 1970",
      "darwin:22222222-2222-2222-2222-222222222222:1100:0",
    ),
    false,
  );
  assert.equal(
    hostBootTransitionProvesProcessTermination(
      firstDarwinBoot,
      "darwin:Thu Jan 1 00:20:00 1970",
      "darwin:11111111-1111-1111-1111-111111111111:2000:0",
    ),
    false,
  );
  assert.equal(
    hostBootTransitionProvesProcessTermination(
      firstDarwinBoot,
      "darwin:Thu Jan 1 00:20:00 1970",
      "linux:11111111-1111-1111-1111-111111111111",
    ),
    false,
  );
  const matching = await inspectProcessIdentity(identity);
  assert.equal(matching.state, "alive");
  const stale = await inspectProcessIdentity({
    pid: identity.pid,
    startEvidence: `${identity.startEvidence}:stale`,
  });
  assert.equal(stale.state, "reused");
  await writeFile(releasePath, "release", "utf8");
  await new Promise<void>((resolve) => child.once("close", () => resolve()));
  assert.deepEqual(await inspectProcessIdentity(identity), { state: "dead" });
});

test("Attempt process-group waiting bounds process-table probes while an in-group descendant remains live", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-process-group-inspection-"));
  const fixturePath = join(root, "process-fixture.mjs");
  const recordPath = join(root, "group-record.json");
  const initialReleasePath = join(root, "initial-release");
  const memberReleasePath = join(root, "member-release");
  await writeProcessFixture(fixturePath);
  const child = spawn(
    process.execPath,
    [
      fixturePath,
      "group",
      recordPath,
      initialReleasePath,
      memberReleasePath,
      "0",
    ],
    { detached: true, stdio: "ignore" },
  );
  assert.ok(child.pid !== undefined);
  const processGroup = captureExclusiveProcessGroup(child.pid);
  t.after(async () => {
    await Promise.all([
      writeFile(initialReleasePath, "release", "utf8").catch(() => undefined),
      writeFile(memberReleasePath, "release", "utf8").catch(() => undefined),
    ]);
    try {
      process.kill(-processGroup.processGroupId, "SIGKILL");
    } catch {
      // The fixture group may already be gone.
    }
    await rm(root, { recursive: true, force: true });
  });

  const processes = await readFixtureProcesses(recordPath);
  const memberIdentity = await captureProcessIdentity(processes.memberPid);
  const memberInspection = await inspectProcessIdentity(memberIdentity);
  assert.equal(memberInspection.state, "alive");
  assert.equal(
    memberInspection.state === "alive"
      ? memberInspection.snapshot.processGroupId
      : undefined,
    processGroup.processGroupId,
  );
  await writeFile(initialReleasePath, "release", "utf8");
  if (child.exitCode === null && child.signalCode === null) {
    await new Promise<void>((resolve, reject) => {
      child.once("error", reject);
      child.once("close", () => resolve());
    });
  }
  assert.equal((await inspectProcessIdentity(memberIdentity)).state, "alive");

  // Every fixture process is already running. The production wait's only
  // child-process boundary is the `/bin/ps` process-table probe.
  let processTableProbeSpawns = 0;
  const processSpawnObserver = createHook({
    init(_asyncId, type): void {
      if (type === "PROCESSWRAP") processTableProbeSpawns += 1;
    },
  });
  processSpawnObserver.enable();
  t.after(() => processSpawnObserver.disable());

  let completionObserved = false;
  const completion = waitForExclusiveProcessGroupCompletion(processGroup).then(
    () => (completionObserved = true),
  );
  await delay(1_500);
  assert.equal(completionObserved, false);
  assert.ok(processTableProbeSpawns >= 1);
  assert.ok(
    processTableProbeSpawns <= 8,
    `observed ${processTableProbeSpawns} process-table probes while the descendant remained live`,
  );

  await writeFile(memberReleasePath, "release", "utf8");
  await completion;
  assert.ok(
    processTableProbeSpawns <= 10,
    `observed ${processTableProbeSpawns} total process-table probes`,
  );
});

test("Attempt completion waits for verified in-group descendants but leaves escaped processes wrapper-owned", async (t) => {
  const installation = await createInstallation();
  const fixturePath = join(installation.root, "process-fixture.mjs");
  const groupRecord = join(installation.root, "group-record.json");
  const groupInitialRelease = join(installation.root, "group-initial-release");
  const groupMemberRelease = join(installation.root, "group-member-release");
  const escapedRecord = join(installation.root, "escaped-record.json");
  const escapedInitialRelease = join(
    installation.root,
    "escaped-initial-release",
  );
  const escapedMemberRelease = join(
    installation.root,
    "escaped-member-release",
  );
  await writeProcessFixture(fixturePath);
  const daemon = startDaemon(installation);
  t.after(async () => {
    for (const path of [
      groupInitialRelease,
      groupMemberRelease,
      escapedInitialRelease,
      escapedMemberRelease,
    ]) {
      await writeFile(path, "release", "utf8").catch(() => undefined);
    }
    await stopDaemon(daemon);
    await delay(100);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  const groupDefinitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    ["group", groupRecord, groupInitialRelease, groupMemberRelease, "23"],
  );
  const groupJob = await requestQueueTrigger(
    installation.env,
    groupDefinitionId,
    "group-descendant",
    null,
  );
  const groupProcesses = await readFixtureProcesses(groupRecord);
  const initialIdentity = await captureProcessIdentity(
    groupProcesses.initialPid,
  );
  const memberIdentity = await captureProcessIdentity(groupProcesses.memberPid);
  const initialInspection = await inspectProcessIdentity(initialIdentity);
  const memberInspection = await inspectProcessIdentity(memberIdentity);
  assert.equal(initialInspection.state, "alive");
  assert.equal(memberInspection.state, "alive");
  assert.equal(
    initialInspection.state === "alive"
      ? initialInspection.snapshot.processGroupId
      : undefined,
    memberInspection.state === "alive"
      ? memberInspection.snapshot.processGroupId
      : undefined,
  );

  await writeFile(groupInitialRelease, "release", "utf8");
  await waitForIdentityState(initialIdentity, "dead");
  await waitForIdentityState(memberIdentity, "alive");
  await delay(150);
  const stillRunning = await requestQueueJobInspect(
    installation.env,
    groupJob.jobId,
  );
  assert.equal(stillRunning.job.state, "running");
  assert.equal(stillRunning.attempts[0]?.state, "running");
  const runningCli = await runCli(
    ["job", "inspect", groupJob.jobId, "--json"],
    installation.env,
  );
  assert.equal(runningCli.code, 0, runningCli.stderr);
  assert.equal(
    (JSON.parse(runningCli.stdout) as { job: JobInspection }).job.job.state,
    "running",
  );

  await writeFile(groupMemberRelease, "release", "utf8");
  const groupTerminal = await waitForTerminalJob(
    installation.env,
    groupJob.jobId,
  );
  assert.equal(groupTerminal.job.state, "failed");
  assert.deepEqual(groupTerminal.attempts[0]?.outcome, {
    code: "COMMAND_EXITED_NONZERO",
    diagnostic: "Command exited with status 23.",
    exitCode: 23,
    exitSignal: null,
  });

  const escapedDefinitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    [
      "escaped",
      escapedRecord,
      escapedInitialRelease,
      escapedMemberRelease,
      "0",
    ],
  );
  const escapedJob = await requestQueueTrigger(
    installation.env,
    escapedDefinitionId,
    "escaped-process",
    null,
  );
  const escapedProcesses = await readFixtureProcesses(escapedRecord);
  const escapedInitialIdentity = await captureProcessIdentity(
    escapedProcesses.initialPid,
  );
  const escapedMemberIdentity = await captureProcessIdentity(
    escapedProcesses.memberPid,
  );
  const escapedInitialInspection = await inspectProcessIdentity(
    escapedInitialIdentity,
  );
  const escapedMemberInspection = await inspectProcessIdentity(
    escapedMemberIdentity,
  );
  assert.equal(escapedInitialInspection.state, "alive");
  assert.equal(escapedMemberInspection.state, "alive");
  assert.notEqual(
    escapedInitialInspection.state === "alive"
      ? escapedInitialInspection.snapshot.processGroupId
      : undefined,
    escapedMemberInspection.state === "alive"
      ? escapedMemberInspection.snapshot.processGroupId
      : undefined,
  );

  await writeFile(escapedInitialRelease, "release", "utf8");
  const escapedTerminal = await waitForTerminalJob(
    installation.env,
    escapedJob.jobId,
  );
  assert.equal(escapedTerminal.job.state, "succeeded");
  await waitForIdentityState(escapedMemberIdentity, "alive");
  await writeFile(escapedMemberRelease, "release", "utf8");
  await waitForIdentityState(escapedMemberIdentity, "dead");

  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(terminalEventsFor(events, groupJob.jobId).length, 1);
  assert.equal(terminalEventsFor(events, escapedJob.jobId).length, 1);
});

test("SQLite finalization rejects stale ownership and makes exact terminal-packet replay idempotent", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-attempt-domain-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const migration = await runQueueMigrationGate(stateRoot);
  const hostConfiguration = cloneConfiguration();
  // The packet timestamps are fixed, so the Queue clock is too: event
  // retention must not depend on the wall date the suite runs on.
  const state = openQueueState(
    migration.databasePath,
    { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
    { clock: { now: () => new Date("2026-07-26T11:59:00.000Z") } },
  );
  t.after(async () => {
    state.close();
    await rm(root, { recursive: true, force: true });
  });
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: root,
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
  state.enableDefinition(definition.definitionId);
  const admission = state.triggerJob(
    definition.definitionId,
    "domain-terminal-packet",
    null,
  );
  assert.equal(admission.kind, "accepted");
  assert.ok(admission.kind === "accepted");
  const claimed = state.claimNextQueuedJob();
  assert.ok(claimed !== undefined);
  assert.equal(claimed.attemptOutputByteLimit, 1024);
  assert.equal(claimed.resultArtifactByteLimit, 1024);
  assert.equal(claimed.cancellationGraceMs, 10_000);
  assert.equal(claimed.leaseHeartbeatMs, 5_000);
  await ensureOutputArtifactDirectory(stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stdout),
      Buffer.alloc(0),
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stderr),
      Buffer.alloc(0),
      { mode: 0o600 },
    ),
  ]);
  const resultPublication = await prepareResultArtifactPath(
    stateRoot,
    claimed.resultArtifact,
  );
  const resultTemporaryPath = `${resultPublication.path}.atomic`;
  await writeFile(resultTemporaryPath, Buffer.from([0, 1, 2, 255]), {
    mode: 0o600,
  });
  await rename(resultTemporaryPath, resultPublication.path);
  const publishedResult = await validateResultPublication(
    resultPublication,
    claimed.resultArtifactByteLimit,
  );
  assert.equal(publishedResult.valid, true);
  assert.ok(publishedResult.valid);
  assert.ok(publishedResult.result !== null);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2026-07-26T12:00:00.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: {
        artifactId: claimed.outputArtifacts.stdout,
        totalBytes: 0,
      },
      stderr: {
        artifactId: claimed.outputArtifacts.stderr,
        totalBytes: 0,
      },
    },
    result: publishedResult.result,
  };
  const forgedOutputLimitPacket = {
    ...packet,
    outcomeCode: "OUTPUT_LIMIT_EXCEEDED" as const,
    diagnostic: "Combined Output exceeded its effective byte limit.",
  };
  assert.ok(parseTerminalAttemptPacket(forgedOutputLimitPacket) !== undefined);
  assert.equal(state.finalizeAttempt(forgedOutputLimitPacket), "ignored");
  assert.equal(state.inspectJob(claimed.jobId).job.state, "running");
  assert.equal(
    parseTerminalAttemptPacket({
      ...packet,
      outcomeCode: "RESULT_LIMIT_EXCEEDED",
      diagnostic: "Result exceeded its effective byte limit.",
      result: publishedResult.result,
    }),
    undefined,
  );
  assert.ok(
    parseTerminalAttemptPacket({
      ...packet,
      outcomeCode: "RESULT_LIMIT_EXCEEDED",
      diagnostic: "Result exceeded its effective byte limit.",
      result: null,
    }) !== undefined,
  );

  assert.equal(
    state.finalizeAttempt({ ...packet, ownershipFence: randomUUID() }),
    "ignored",
  );
  assert.equal(state.inspectJob(claimed.jobId).job.state, "running");
  assert.equal(
    state.finalizeAttempt({
      ...packet,
      output: {
        stdout: {
          artifactId: claimed.outputArtifacts.stdout,
          totalBytes: 1,
        },
        stderr: {
          artifactId: claimed.outputArtifacts.stderr,
          totalBytes: 0,
        },
      },
    }),
    "retryable",
  );
  assert.equal(state.inspectJob(claimed.jobId).job.state, "running");
  assert.equal(
    state.finalizeAttempt({
      ...packet,
      output: {
        stdout: {
          artifactId: claimed.outputArtifacts.stdout,
          totalBytes: 0,
          sha256: "0".repeat(64),
        },
        stderr: {
          artifactId: claimed.outputArtifacts.stderr,
          totalBytes: 0,
        },
      },
    }),
    "ignored",
  );
  assert.equal(
    state.finalizeAttempt({
      ...packet,
      result: {
        ...publishedResult.result,
        totalBytes: publishedResult.result.totalBytes + 1,
      },
    }),
    "retryable",
  );
  assert.equal(
    state.finalizeAttempt({
      ...packet,
      result: {
        ...publishedResult.result,
        sha256: "0".repeat(64),
      },
    }),
    "ignored",
  );
  assert.equal(state.inspectJob(claimed.jobId).job.state, "running");

  // Finalization is fenced by the effective limits captured at claim time;
  // later Host drift must not invalidate a matching supervisor packet.
  Object.assign(
    hostConfiguration.resources as {
      attemptOutputBytes: number;
      resultArtifactBytes: number;
    },
    { attemptOutputBytes: 1, resultArtifactBytes: 1 },
  );
  const invalidPublicationWithResult = {
    ...packet,
    outcomeCode: "RESULT_PUBLICATION_INVALID" as const,
    diagnostic: "Result publication is mechanically invalid.",
    result: publishedResult.result,
  };
  assert.equal(
    parseTerminalAttemptPacket(invalidPublicationWithResult),
    undefined,
  );
  assert.equal(state.finalizeAttempt(invalidPublicationWithResult), "ignored");
  assert.equal(state.inspectJob(claimed.jobId).job.state, "running");

  const cancellation = state.requestCancellation(claimed.jobId);
  assert.equal(cancellation.changed, true);
  const impossibleCancellationPacket = {
    ...packet,
    outcomeCode: "COMMAND_START_FAILED" as const,
    exitCode: null,
    diagnostic: "Command could not start.",
    cancellation: {
      requestId: cancellation.cancellation.requestId,
      status: "cancelled" as const,
      signalDeliveredAt: "2026-07-26T11:59:59.000Z",
    },
  };
  assert.equal(
    parseTerminalAttemptPacket(impossibleCancellationPacket),
    undefined,
  );
  assert.equal(state.finalizeAttempt(impossibleCancellationPacket), "ignored");
  assert.equal(state.inspectJob(claimed.jobId).job.state, "cancel_requested");
  assert.equal(
    state
      .catchUpEvents(200)
      .events.some(
        (event) =>
          event.jobId === claimed.jobId && event.eventCode === "JOB_CANCELLED",
      ),
    false,
  );

  assert.equal(state.finalizeAttempt(packet), "finalized");
  assert.equal(state.finalizeAttempt(packet), "already-finalized");
  assert.equal(
    state.finalizeAttempt({
      ...packet,
      outcomeCode: "COMMAND_EXITED_NONZERO",
      exitCode: 9,
      diagnostic: "Command exited with status 9.",
    }),
    "ignored",
  );
  const inspection = state.inspectJob(claimed.jobId);
  assert.equal(inspection.job.state, "succeeded");
  assert.deepEqual(inspection.attempts[0]?.outcome, {
    code: "COMMAND_SUCCEEDED",
    diagnostic: "Command exited successfully.",
    exitCode: 0,
    exitSignal: null,
  });
  assert.deepEqual(inspection.attempts[0]?.result, {
    ...publishedResult.result,
    availability: "available",
    expiresAt: "2026-08-02T12:00:00.000Z",
    expiredAt: null,
  });
  const terminalEvents = terminalEventsFor(
    state.catchUpEvents(200).events,
    claimed.jobId,
  );
  assert.equal(terminalEvents.length, 1);
});

test("Attempt runtime recovery rejects symlinks without repairing their targets", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-attempt-runtime-"));
  const stateRoot = join(root, "state");
  const outside = join(root, "outside");
  await Promise.all([
    mkdir(stateRoot, { mode: 0o700 }),
    mkdir(outside, { mode: 0o755 }),
  ]);
  // mkdir modes are masked by the inherited umask; set the fixture exactly.
  await chmod(outside, 0o755);
  await symlink(outside, attemptRuntimeDirectory(stateRoot));
  t.after(async () => rm(root, { recursive: true, force: true }));

  await assert.rejects(
    ensureAttemptRuntimeDirectory(stateRoot),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_ATTEMPT_RUNTIME_UNSAFE" &&
      error.diagnostic.evidence.reason === "symbolic-link",
  );
  assert.equal((await lstat(outside)).mode & 0o777, 0o755);
});

test("production Dispatcher quarantines malformed, oversized, and unsafe private Attempt records", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  const daemons = [daemon];
  t.after(async () => {
    for (const running of daemons) await stopDaemon(running);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);

  const runtimeDirectory = attemptRuntimeDirectory(installation.stateRoot);
  const malformedTerminalName = `${randomUUID()}.terminal.json`;
  const oversizedTerminalName = `${randomUUID()}.terminal.json`;
  const malformedSupervisorName = `${randomUUID()}.supervisor.json`;
  const oversizedSupervisorName = `${randomUUID()}.supervisor.json`;
  const unsafeTerminalName = `${randomUUID()}.terminal.json`;
  const unsafeSupervisorName = `${randomUUID()}.supervisor.json`;
  const outsideTarget = join(installation.root, "outside-evidence.json");
  await Promise.all([
    writeFile(join(runtimeDirectory, malformedTerminalName), "{malformed", {
      mode: 0o600,
    }),
    writeFile(
      join(runtimeDirectory, oversizedTerminalName),
      JSON.stringify({ padding: "x".repeat(1024 * 1024) }),
      { mode: 0o600 },
    ),
    writeFile(join(runtimeDirectory, malformedSupervisorName), "{malformed", {
      mode: 0o600,
    }),
    writeFile(
      join(runtimeDirectory, oversizedSupervisorName),
      JSON.stringify({ padding: "x".repeat(1024 * 1024) }),
      { mode: 0o600 },
    ),
    writeFile(outsideTarget, "outside evidence must remain unchanged", {
      mode: 0o640,
    }),
  ]);
  await chmod(outsideTarget, 0o640);
  await Promise.all([
    symlink(outsideTarget, join(runtimeDirectory, unsafeTerminalName)),
    symlink(outsideTarget, join(runtimeDirectory, unsafeSupervisorName)),
  ]);

  const canonicalNames = [
    malformedTerminalName,
    oversizedTerminalName,
    malformedSupervisorName,
    oversizedSupervisorName,
    unsafeTerminalName,
    unsafeSupervisorName,
  ];
  await waitUntil("private Attempt evidence quarantine", async () => {
    const names = await readdir(runtimeDirectory);
    return canonicalNames.every((canonicalName) =>
      names.some(
        (name) =>
          name.startsWith(`.${canonicalName}.`) &&
          name.endsWith(".quarantined"),
      ),
    );
  });

  const names = await readdir(runtimeDirectory);
  const quarantinedNames = canonicalNames.map((canonicalName) => {
    const matches = names.filter(
      (name) =>
        name.startsWith(`.${canonicalName}.`) && name.endsWith(".quarantined"),
    );
    assert.equal(matches.length, 1, canonicalName);
    return matches[0] as string;
  });
  for (const name of quarantinedNames.slice(0, 4)) {
    assert.equal(
      (await lstat(join(runtimeDirectory, name))).mode & 0o777,
      0o600,
    );
  }
  for (const name of quarantinedNames.slice(4)) {
    assert.equal(
      (await lstat(join(runtimeDirectory, name))).isSymbolicLink(),
      true,
    );
  }
  assert.equal(
    await readFile(outsideTarget, "utf8"),
    "outside evidence must remain unchanged",
  );
  assert.equal((await lstat(outsideTarget)).mode & 0o777, 0o640);

  await stopDaemon(daemon);
  const restarted = startDaemon(installation);
  daemons.push(restarted);
  await waitForSocket(installation, restarted);
  await stopDaemon(restarted);
  const namesAfterRestart = await readdir(runtimeDirectory);
  assert.ok(quarantinedNames.every((name) => namesAfterRestart.includes(name)));
});

test("Attempt runner polls slowly while idle and wakes immediately for new work", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-attempt-idle-poll-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const migration = await runQueueMigrationGate(stateRoot);
  const hostConfiguration = cloneConfiguration();
  const state = openQueueState(migration.databasePath, {
    hostConfiguration,
    hostConfigurationFile: join(root, "host.json"),
  });
  let ticks = 0;
  const counted = new Proxy(state, {
    get(target, property) {
      const value = Reflect.get(target, property, target) as unknown;
      if (property === "listActiveAttemptLeases") {
        return (...args: unknown[]) => {
          ticks += 1;
          return (value as (...a: unknown[]) => unknown).apply(target, args);
        };
      }
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  let runner: ReturnType<typeof startAttemptRunner> | undefined;
  let attemptId: string | undefined;
  t.after(async () => {
    runner?.stop();
    state.close();
    if (attemptId !== undefined) {
      await removeAttemptTemporaryDirectory(stateRoot, attemptId);
    }
    await rm(root, { recursive: true, force: true });
  });
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: root,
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
  state.enableDefinition(definition.definitionId);

  runner = startAttemptRunner(
    counted,
    stateRoot,
    { home: root, user: "omqueue-test", logname: "omqueue-test" },
    { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
  );
  await waitUntil("first idle tick", () => ticks >= 1);
  const before = ticks;
  await new Promise((resolve) => setTimeout(resolve, 2_500));
  // At the old 100 ms poll this would be about 25 ticks.
  assert.ok(ticks - before <= 4, `idle ticks: ${ticks - before}`);

  // Submit right after a tick, so only wake() can beat the idle poll.
  const seen = ticks;
  await waitUntil("an idle tick", () => ticks > seen);
  const admission = state.triggerJob(
    definition.definitionId,
    "idle-wake",
    null,
  );
  assert.ok(admission.kind === "accepted");
  const submittedAt = performance.now();
  runner.wake();
  await waitUntil(
    "job leaves the queue",
    () => state.inspectJob(admission.job.jobId).job.state !== "queued",
  );
  assert.ok(performance.now() - submittedAt < 400);
  await waitUntil(
    "job succeeds",
    () => state.inspectJob(admission.job.jobId).job.state === "succeeded",
  );
  attemptId = state.inspectJob(admission.job.jobId).attempts[0]?.attemptId;
});

test("production Dispatcher quarantines stale and malformed records before later valid terminal evidence", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-attempt-stale-evidence-"));
  const { stateRoot, hostConfiguration, state, claimed } =
    await createClaimedAttemptFixture(
      root,
      "stale-then-valid-terminal-evidence",
    );
  let runner: ReturnType<typeof startAttemptRunner> | undefined;
  t.after(async () => {
    runner?.stop();
    state.close();
    await rm(root, { recursive: true, force: true });
  });
  await ensureOutputArtifactDirectory(stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stdout),
      "",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stderr),
      "",
      { mode: 0o600 },
    ),
  ]);
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  const terminalName = `${claimed.attemptId}.terminal.json`;
  const terminalPath = join(runtimeDirectory, terminalName);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2026-08-08T12:00:00.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: { artifactId: claimed.outputArtifacts.stdout, totalBytes: 0 },
      stderr: { artifactId: claimed.outputArtifacts.stderr, totalBytes: 0 },
    },
    result: null,
  };
  await publishTerminalAttemptPacket(terminalPath, {
    ...packet,
    ownershipFence: randomUUID(),
  });

  runner = startAttemptRunner(
    state,
    stateRoot,
    { home: root, user: "omqueue-test", logname: "omqueue-test" },
    { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
  );
  await waitUntil("stale terminal evidence quarantine", async () =>
    (await readdir(runtimeDirectory)).some(
      (name) =>
        name.startsWith(`.${terminalName}.`) && name.endsWith(".quarantined"),
    ),
  );
  assert.equal(state.inspectJob(claimed.jobId).job.state, "running");
  const quarantined = (await readdir(runtimeDirectory)).filter(
    (name) =>
      name.startsWith(`.${terminalName}.`) && name.endsWith(".quarantined"),
  );
  assert.equal(quarantined.length, 1);

  await writeFile(terminalPath, "{malformed", { mode: 0o600 });
  await waitUntil(
    "malformed terminal evidence quarantine",
    async () =>
      (await readdir(runtimeDirectory)).filter(
        (name) =>
          name.startsWith(`.${terminalName}.`) && name.endsWith(".quarantined"),
      ).length === 2,
  );
  const quarantinedBeforeValid = (await readdir(runtimeDirectory)).filter(
    (name) =>
      name.startsWith(`.${terminalName}.`) && name.endsWith(".quarantined"),
  );
  assert.equal(quarantinedBeforeValid.length, 2);

  await publishTerminalAttemptPacket(terminalPath, packet);
  await waitUntil(
    "valid replacement terminal evidence",
    () => state.inspectJob(claimed.jobId).job.state === "succeeded",
  );
  assert.equal(await pathExists(terminalPath), false);
  const namesAfterValid = await readdir(runtimeDirectory);
  assert.ok(
    quarantinedBeforeValid.every((name) => namesAfterValid.includes(name)),
  );
  assert.equal(
    terminalEventsFor(state.catchUpEvents(200).events, claimed.jobId).length,
    1,
  );
});

test("production Dispatcher preserves a valid terminal replacement published after evidence claim", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-attempt-claim-race-"));
  const { stateRoot, hostConfiguration, state, claimed } =
    await createClaimedAttemptFixture(root, "terminal-replacement-race");
  let runner: ReturnType<typeof startAttemptRunner> | undefined;
  t.after(async () => {
    runner?.stop();
    state.close();
    await rm(root, { recursive: true, force: true });
  });
  await ensureOutputArtifactDirectory(stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stdout),
      "",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stderr),
      "",
      { mode: 0o600 },
    ),
  ]);
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  const terminalName = `${claimed.attemptId}.terminal.json`;
  const terminalPath = join(runtimeDirectory, terminalName);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2026-08-08T12:00:02.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: { artifactId: claimed.outputArtifacts.stdout, totalBytes: 0 },
      stderr: { artifactId: claimed.outputArtifacts.stderr, totalBytes: 0 },
    },
    result: null,
  };
  await publishTerminalAttemptPacket(terminalPath, {
    ...packet,
    ownershipFence: randomUUID(),
  });

  let replacementPublished = false;
  runner = startAttemptRunner(
    state,
    stateRoot,
    { home: root, user: "omqueue-test", logname: "omqueue-test" },
    { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
    undefined,
    {
      afterRuntimeEvidenceClaim: async (canonicalPath) => {
        if (replacementPublished || canonicalPath !== terminalPath) return;
        replacementPublished = true;
        await publishTerminalAttemptPacket(terminalPath, packet);
      },
    },
  );

  await waitUntil(
    "valid terminal replacement after evidence claim",
    () => state.inspectJob(claimed.jobId).job.state === "succeeded",
  );
  assert.equal(replacementPublished, true);
  assert.equal(
    (await readdir(runtimeDirectory)).filter(
      (name) =>
        name.startsWith(`.${terminalName}.`) && name.endsWith(".quarantined"),
    ).length,
    1,
  );
  assert.equal(
    terminalEventsFor(state.catchUpEvents(200).events, claimed.jobId).length,
    1,
  );
});

test("production Dispatcher quarantines terminal evidence with permanently unsafe artifacts", async () => {
  for (const artifactKind of ["output", "result"] as const) {
    const root = await mkdtemp(
      join(tmpdir(), `omq-attempt-unsafe-${artifactKind}-`),
    );
    const { stateRoot, hostConfiguration, state, claimed } =
      await createClaimedAttemptFixture(
        root,
        `permanently-unsafe-${artifactKind}-artifact`,
      );
    let runner: ReturnType<typeof startAttemptRunner> | undefined;
    try {
      await ensureOutputArtifactDirectory(stateRoot);
      const outsideBytes = `unsafe-${artifactKind}-target`;
      const outsideTarget = join(root, `${artifactKind}-outside`);
      await writeFile(outsideTarget, outsideBytes, { mode: 0o640 });
      await chmod(outsideTarget, 0o640);
      const stdoutPath = outputArtifactPath(
        stateRoot,
        claimed.outputArtifacts.stdout,
      );
      const stderrPath = outputArtifactPath(
        stateRoot,
        claimed.outputArtifacts.stderr,
      );
      let result: TerminalAttemptPacket["result"] = null;
      if (artifactKind === "output") {
        await symlink(outsideTarget, stdoutPath);
      } else {
        await writeFile(stdoutPath, "", { mode: 0o600 });
        const publication = await prepareResultArtifactPath(
          stateRoot,
          claimed.resultArtifact,
        );
        await unlink(publication.path);
        await symlink(outsideTarget, publication.path);
        result = {
          artifactId: claimed.resultArtifact,
          totalBytes: Buffer.byteLength(outsideBytes),
          sha256: createHash("sha256").update(outsideBytes).digest("hex"),
        };
      }
      await writeFile(stderrPath, "", { mode: 0o600 });

      const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
      const terminalName = `${claimed.attemptId}.terminal.json`;
      await publishTerminalAttemptPacket(join(runtimeDirectory, terminalName), {
        formatVersion: 1,
        attemptId: claimed.attemptId,
        jobId: claimed.jobId,
        ownershipFence: claimed.ownershipFence,
        finishedAt: "2026-08-08T12:00:03.000Z",
        outcomeCode: "COMMAND_SUCCEEDED",
        exitCode: 0,
        exitSignal: null,
        diagnostic: "Command exited successfully.",
        output: {
          stdout: {
            artifactId: claimed.outputArtifacts.stdout,
            totalBytes:
              artifactKind === "output" ? Buffer.byteLength(outsideBytes) : 0,
            ...(artifactKind === "output"
              ? {
                  sha256: createHash("sha256")
                    .update(outsideBytes)
                    .digest("hex"),
                }
              : {}),
          },
          stderr: {
            artifactId: claimed.outputArtifacts.stderr,
            totalBytes: 0,
          },
        },
        result,
      });

      runner = startAttemptRunner(
        state,
        stateRoot,
        { home: root, user: "omqueue-test", logname: "omqueue-test" },
        { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
      );
      await waitUntil(`unsafe ${artifactKind} evidence quarantine`, async () =>
        (await readdir(runtimeDirectory)).some(
          (name) =>
            name.startsWith(`.${terminalName}.`) &&
            name.endsWith(".quarantined"),
        ),
      );
      assert.equal(
        state
          .listActiveAttemptLeases()
          .some((attempt) => attempt.attemptId === claimed.attemptId),
        true,
      );
      assert.equal(await readFile(outsideTarget, "utf8"), outsideBytes);
      assert.equal((await lstat(outsideTarget)).mode & 0o777, 0o640);
    } finally {
      runner?.stop();
      state.close();
      await rm(root, { recursive: true, force: true });
    }
  }
});

test("production Dispatcher retries partial artifacts before finalizing terminal evidence", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-attempt-retry-evidence-"));
  const { stateRoot, hostConfiguration, state, claimed } =
    await createClaimedAttemptFixture(root, "retry-partial-terminal-artifacts");
  let runner: ReturnType<typeof startAttemptRunner> | undefined;
  t.after(async () => {
    runner?.stop();
    state.close();
    await rm(root, { recursive: true, force: true });
  });
  await ensureOutputArtifactDirectory(stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stdout),
      "a",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stderr),
      "",
      { mode: 0o600 },
    ),
  ]);
  const resultPublication = await prepareResultArtifactPath(
    stateRoot,
    claimed.resultArtifact,
  );
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  const terminalName = `${claimed.attemptId}.terminal.json`;
  const terminalPath = join(runtimeDirectory, terminalName);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2026-08-08T12:00:01.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: { artifactId: claimed.outputArtifacts.stdout, totalBytes: 3 },
      stderr: { artifactId: claimed.outputArtifacts.stderr, totalBytes: 0 },
    },
    result: {
      artifactId: claimed.resultArtifact,
      totalBytes: 3,
      sha256: createHash("sha256").update("xyz").digest("hex"),
    },
  };
  await publishTerminalAttemptPacket(terminalPath, packet);

  runner = startAttemptRunner(
    state,
    stateRoot,
    { home: root, user: "omqueue-test", logname: "omqueue-test" },
    { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
  );
  await delay(250);
  assert.equal(state.inspectJob(claimed.jobId).job.state, "running");
  assert.equal(await pathExists(terminalPath), true);
  assert.equal(
    (await readdir(runtimeDirectory)).some(
      (name) =>
        name.startsWith(`.${terminalName}.`) && name.endsWith(".quarantined"),
    ),
    false,
  );

  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stdout),
      "abc",
    ),
    writeFile(resultPublication.stagingPath, "xyz"),
  ]);
  await rename(resultPublication.stagingPath, resultPublication.path);
  await waitUntil(
    "terminal evidence after complete artifact publication",
    () => state.inspectJob(claimed.jobId).job.state === "succeeded",
  );
  const inspection = state.inspectJob(claimed.jobId);
  assert.equal(inspection.attempts[0]?.output.stdout.totalBytes, 3);
  assert.equal(inspection.attempts[0]?.result?.totalBytes, 3);
  assert.equal(await pathExists(terminalPath), false);
});

test("idle Dispatcher bounds enumeration of unchanged retained Attempt directories", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-idle-enumeration-"));
  const stateRoot = join(root, "state");
  await mkdir(stateRoot, { mode: 0o700 });
  const migration = await runQueueMigrationGate(stateRoot);
  const context = {
    hostConfiguration: cloneConfiguration(),
    hostConfigurationFile: join(root, "host.json"),
  };
  const state = openQueueState(migration.databasePath, context);
  let runner: ReturnType<typeof startAttemptRunner> | undefined;
  t.after(async () => {
    runner?.stop();
    state.close();
    await rm(root, { recursive: true, force: true });
  });
  const directory = await ensureAttemptRuntimeDirectory(stateRoot);
  for (let index = 0; index < 64; index += 1) {
    await mkdir(join(directory, `${randomUUID()}.tmp`), { mode: 0o700 });
  }
  let monotonic = 0;
  let ticks = 0;
  let scans = 0;
  runner = startAttemptRunner(
    {
      ...state,
      claimNextQueuedJob() {
        const result = state.claimNextQueuedJob();
        ticks += 1;
        return result;
      },
    },
    stateRoot,
    { home: root, user: "omqueue-test", logname: "omqueue-test" },
    context,
    { now: () => new Date(), monotonicNow: () => monotonic },
    {
      onRuntimeDirectoryRead: () => {
        scans += 1;
      },
    },
  );
  await waitUntil("three completed idle Dispatcher ticks", () => ticks >= 3);
  assert.equal(scans, 1, "unchanged entries must not be enumerated each tick");

  monotonic = 1_000;
  const previousTicks = ticks;
  await waitUntil(
    "periodic fallback enumeration",
    () => ticks >= previousTicks + 2,
  );
  assert.equal(
    scans,
    2,
    "unchanged metadata still gets a bounded fallback scan",
  );
  assert.equal(
    (await readdir(directory)).length,
    64,
    "retained data is untouched",
  );

  // Keep the fallback clock fixed: only directory invalidation can discover
  // this late evidence when no Attempt is active.
  const lateName = `${randomUUID()}.terminal.json`;
  await writeFile(join(directory, lateName), "{malformed", { mode: 0o600 });
  await waitUntil("late evidence discovered between fallback scans", async () =>
    (await readdir(directory)).some(
      (name) =>
        name.startsWith(`.${lateName}.`) && name.endsWith(".quarantined"),
    ),
  );
  runner.stop();
  assert.ok(scans >= 3);
  assert.equal(
    (await readdir(directory)).filter((name) => name.endsWith(".tmp")).length,
    64,
  );
});

test("production Dispatcher reads one supervisor record at most once per tick", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-attempt-one-read-"));
  const { stateRoot, hostConfiguration, state, claimed } =
    await createClaimedAttemptFixture(root, "one-supervisor-record-read");
  let runner: ReturnType<typeof startAttemptRunner> | undefined;
  t.after(async () => {
    runner?.stop();
    state.close();
    await rm(root, { recursive: true, force: true });
  });
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  const identity = await captureProcessIdentity(process.pid);
  await publishAttemptSupervisorRecord(
    attemptSupervisorPath(runtimeDirectory, claimed.attemptId),
    {
      formatVersion: 1,
      attemptId: claimed.attemptId,
      jobId: claimed.jobId,
      ownershipFence: claimed.ownershipFence,
      supervisorPid: identity.pid,
      supervisorStartEvidence: identity.startEvidence,
      heartbeatSequence: 1,
      heartbeatAt: "2026-08-08T12:00:00.000Z",
      terminalPacketPath: join(
        runtimeDirectory,
        `${claimed.attemptId}.terminal.json`,
      ),
    },
  );

  let reads = 0;
  let firstRead!: () => void;
  const observed = new Promise<void>((resolve) => {
    firstRead = resolve;
  });
  runner = startAttemptRunner(
    state,
    stateRoot,
    { home: root, user: "omqueue-test", logname: "omqueue-test" },
    { hostConfiguration, hostConfigurationFile: join(root, "host.json") },
    undefined,
    {
      onSupervisorRecordRead: () => {
        reads += 1;
        runner?.stop();
        firstRead();
      },
    },
  );
  await observed;
  await delay(50);
  runner.stop();
  assert.equal(reads, 1);
});

test("terminal collection completes before the full controlled reconciliation window starts", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omq-recovery-window-"));
  const stateRoot = join(root, "state");
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  t.after(async () => rm(root, { recursive: true, force: true }));
  const terminalAttemptId = randomUUID();
  const activeAttemptId = randomUUID();
  const activeJobId = randomUUID();
  const activeFence = randomUUID();
  await publishTerminalAttemptPacket(
    join(runtimeDirectory, `${terminalAttemptId}.terminal.json`),
    {
      formatVersion: 1,
      attemptId: terminalAttemptId,
      jobId: randomUUID(),
      ownershipFence: randomUUID(),
      finishedAt: "2026-07-26T12:00:00.000Z",
      outcomeCode: "COMMAND_SUCCEEDED",
      exitCode: 0,
      exitSignal: null,
      diagnostic: "Command exited successfully.",
    },
  );
  let monotonic = 0;
  const waits: number[] = [];
  const state = {
    finalizeAttempt(): "finalized" {
      monotonic += 1_000;
      return "finalized";
    },
    listActiveAttemptLeases() {
      return [
        {
          attemptId: activeAttemptId,
          jobId: activeJobId,
          ownershipFence: activeFence,
          leaseHeartbeatAt: null,
        },
      ];
    },
    heartbeatAttemptLease(): boolean {
      return false;
    },
    reconcileAttemptUnknown(): boolean {
      return true;
    },
  } as unknown as ReturnType<typeof openQueueState>;

  await recoverAttemptSupervisors(
    state,
    stateRoot,
    {
      ...DEFAULT_HOST_CONFIGURATION.supervision,
      reconciliationWindowMs: 300,
    },
    {
      monotonicNow: () => monotonic,
      wait: async (milliseconds) => {
        waits.push(milliseconds);
        monotonic += milliseconds;
      },
    },
  );

  assert.equal(
    waits.reduce((total, milliseconds) => total + milliseconds, 0),
    300,
  );
  assert.equal(monotonic, 1_300);
});

test("runtime reconciliation closes after an unacknowledged reconnect request", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omqueue-runtime-reconcile-"));
  const stateRoot = join(root, "state");
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  const attemptId = randomUUID();
  const jobId = randomUUID();
  const ownershipFence = randomUUID();
  const identity = await captureProcessIdentity(process.pid);
  const activeAttempt = {
    attemptId,
    jobId,
    ownershipFence,
    leaseHeartbeatAt: "2026-07-26T12:00:00.000Z",
  };
  let active = true;
  let reconciliations = 0;
  const state = {
    finalizeAttempt(): "ignored" {
      return "ignored";
    },
    listActiveAttemptLeases() {
      return active ? [activeAttempt] : [];
    },
    heartbeatAttemptLease(): boolean {
      return true;
    },
    reconcileAttemptUnknown(): boolean {
      reconciliations += 1;
      active = false;
      return true;
    },
    claimNextQueuedJob(): undefined {
      return undefined;
    },
  } as unknown as ReturnType<typeof openQueueState>;
  const terminalPacketPath = join(
    runtimeDirectory,
    `${attemptId}.terminal.json`,
  );
  await publishAttemptSupervisorRecord(
    attemptSupervisorPath(runtimeDirectory, attemptId),
    {
      formatVersion: 1,
      attemptId,
      jobId,
      ownershipFence,
      supervisorPid: identity.pid,
      supervisorStartEvidence: identity.startEvidence,
      heartbeatSequence: 1,
      heartbeatAt: "2026-07-26T12:00:00.000Z",
      terminalPacketPath,
    },
  );
  const hostConfiguration = cloneConfiguration();
  Object.assign(
    hostConfiguration.supervision as {
      leaseHeartbeatMs: number;
      leaseStaleAfterMs: number;
      reconciliationWindowMs: number;
    },
    {
      leaseHeartbeatMs: 5,
      leaseStaleAfterMs: 20,
      reconciliationWindowMs: 30,
    },
  );
  const runner = startAttemptRunner(
    state,
    stateRoot,
    { home: root, user: "omqueue-test", logname: "omqueue-test" },
    {
      hostConfiguration,
      hostConfigurationFile: join(root, "config.json"),
    },
  );
  t.after(async () => {
    runner.stop();
    await rm(root, { recursive: true, force: true });
  });

  await waitUntil("unacknowledged runtime reconciliation", () =>
    Promise.resolve(reconciliations === 1),
  );
  assert.equal(active, false);
  assert.equal(reconciliations, 1);
});

test("startup recovery releases prior-boot Schedule work but fences a same-boot dead supervisor", async (t) => {
  const configure = (configuration: ReturnType<typeof cloneConfiguration>) => {
    Object.assign(configuration.dispatcher as { capacity: number }, {
      capacity: 1,
    });
    Object.assign(
      configuration.supervision as { reconciliationWindowMs: number },
      { reconciliationWindowMs: 1 },
    );
    Object.assign(configuration.retention as { artifactMs: number }, {
      artifactMs: 1_000,
    });
  };
  const installation = await createInstallation(configure);
  const { root, stateRoot } = installation;
  const migration = await runQueueMigrationGate(stateRoot);
  const hostConfiguration = cloneConfiguration();
  configure(hostConfiguration);
  Object.assign(
    hostConfiguration.supervision as { reconciliationWindowMs: number },
    { reconciliationWindowMs: 0 },
  );
  let now = new Date("2026-09-10T17:00:00.000Z");
  const state = openQueueState(
    migration.databasePath,
    {
      hostConfiguration,
      hostConfigurationFile: join(root, "host.json"),
    },
    { clock: { now: () => new Date(now) } },
  );
  let stateOpen = true;
  const daemons: RunningDaemon[] = [];
  t.after(async () => {
    if (stateOpen) state.close();
    for (const daemon of daemons) await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(root);
    // Detached supervisors may still publish into the runtime directory
    // after the daemon stops; retry instead of failing on ENOTEMPTY.
    await rm(root, {
      recursive: true,
      force: true,
      maxRetries: 10,
      retryDelay: 50,
    });
  });
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
      concurrencyKey: "prior-boot-resource",
    }),
  );
  state.enableDefinition(definition.definitionId);
  const schedule = state.applySchedule({
    definitionId: definition.definitionId,
    triggerInput: null,
    timeZone: "UTC",
    cron: "* * * * *",
    latePolicy: "fire_once",
  });
  state.enableSchedule(schedule.scheduleId);
  const firstDecision = state
    .accountDueSchedules()
    .find(({ occurrence }) => occurrence.scheduleId === schedule.scheduleId);
  assert.equal(firstDecision?.occurrence.status, "fired");
  assert.ok(firstDecision?.job !== undefined);
  const claimedAdmission = { job: firstDecision.job };
  const claimed = state.claimNextQueuedJob();
  assert.equal(claimed?.jobId, claimedAdmission.job.jobId);
  assert.ok(claimed !== undefined);
  assert.equal(state.claimNextQueuedJob(), undefined);

  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  await ensureOutputArtifactDirectory(stateRoot);
  const unpublishedResult = await prepareResultArtifactPath(
    stateRoot,
    claimed.resultArtifact,
  );
  await writeFile(unpublishedResult.stagingPath, "prior result", {
    mode: 0o600,
  });
  await rename(unpublishedResult.stagingPath, unpublishedResult.path);
  await Promise.all([
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stdout),
      "prior stdout",
      { mode: 0o600 },
    ),
    writeFile(
      outputArtifactPath(stateRoot, claimed.outputArtifacts.stderr),
      "prior stderr",
      { mode: 0o600 },
    ),
  ]);
  await writeFile(
    attemptSupervisorPath(runtimeDirectory, claimed.attemptId),
    JSON.stringify({
      formatVersion: 2,
      attemptId: claimed.attemptId,
      jobId: claimed.jobId,
      ownershipFence: claimed.ownershipFence,
      supervisorPid: process.pid,
      supervisorStartEvidence: "linux:11111111-1111-1111-1111-111111111111:100",
      hostBootIdentity: "linux:11111111-1111-1111-1111-111111111111",
      heartbeatSequence: 1,
      heartbeatAt: "2026-09-10T16:25:00.000Z",
      terminalPacketPath: join(
        runtimeDirectory,
        `${claimed.attemptId}.terminal.json`,
      ),
    }),
    { mode: 0o600 },
  );
  const recoveryOptions = {
    monotonicNow: () => 0,
    currentHostBootIdentity: async () =>
      "linux:22222222-2222-2222-2222-222222222222",
  };
  // A reboot proves the process tree ended, so its TMPDIR goes at once (#209).
  const priorBootTemporaryDirectory = attemptTemporaryDirectory(
    claimed.attemptId,
  );
  await mkdir(priorBootTemporaryDirectory, { mode: 0o700 });

  await recoverAttemptSupervisors(
    state,
    stateRoot,
    hostConfiguration.supervision,
    recoveryOptions,
  );
  assert.equal(await pathExists(priorBootTemporaryDirectory), false);

  const inspection = state.inspectJob(claimedAdmission.job.jobId);
  assert.equal(inspection.job.state, "unknown");
  assert.equal(inspection.attempts.length, 1);
  assert.equal(inspection.attempts[0]?.state, "unknown");
  assert.equal(
    inspection.attempts[0]?.outcome?.terminationEvidence,
    "host_reboot",
  );
  assert.ok(inspection.attempts[0]?.output.stdout.expiresAt !== null);
  assert.equal(inspection.executionHold, null);
  assert.equal(state.listActiveExecutionHolds().length, 0);
  const status = state.readStatusSummary();
  assert.equal(status.capacityUsage.available, true);
  assert.ok(status.capacityUsage.available);
  assert.equal(status.capacityUsage.value.activeAttempts, 0);
  assert.equal(status.capacityUsage.value.executionHolds, 0);
  now = new Date("2026-09-10T17:01:00.000Z");
  const nextDecision = state
    .accountDueSchedules()
    .find(({ occurrence }) => occurrence.scheduleId === schedule.scheduleId);
  assert.equal(nextDecision?.occurrence.status, "fired");
  assert.ok(nextDecision?.job !== undefined);
  const waitingAdmission = { job: nextDecision.job };
  const secondClaimed = state.claimNextQueuedJob();
  assert.equal(secondClaimed?.jobId, waitingAdmission.job.jobId);
  assert.ok(secondClaimed !== undefined);
  const unknownEvent = state
    .catchUpEvents(200)
    .events.find(
      (event) =>
        event.jobId === claimedAdmission.job.jobId &&
        event.eventCode === "JOB_EXECUTION_UNKNOWN",
    );
  assert.deepEqual(unknownEvent?.details, {
    attemptId: claimed.attemptId,
    attemptNumber: 1,
    outcomeCode: "EXECUTION_OUTCOME_UNKNOWN",
    state: "unknown",
    terminationEvidence: "host_reboot",
  });
  assert.deepEqual(await state.collectExpiredArtifacts(), {
    eligible: 3,
    expired: 3,
    failed: 0,
  });
  assert.equal(await pathExists(unpublishedResult.path), false);
  assert.equal(await pathExists(unpublishedResult.publicationDirectory), false);
  assert.equal(
    state.inspectJob(claimedAdmission.job.jobId).attempts[0]?.output.stdout
      .availability,
    "expired",
  );

  await writeFile(
    attemptSupervisorPath(runtimeDirectory, secondClaimed.attemptId),
    JSON.stringify({
      formatVersion: 2,
      attemptId: secondClaimed.attemptId,
      jobId: secondClaimed.jobId,
      ownershipFence: secondClaimed.ownershipFence,
      supervisorPid: 2_147_483_647,
      supervisorStartEvidence: "linux:22222222-2222-2222-2222-222222222222:200",
      hostBootIdentity: "linux:22222222-2222-2222-2222-222222222222",
      heartbeatSequence: 1,
      heartbeatAt: "2026-09-10T16:26:00.000Z",
      terminalPacketPath: join(
        runtimeDirectory,
        `${secondClaimed.attemptId}.terminal.json`,
      ),
    }),
    { mode: 0o600 },
  );
  const fencedTemporaryDirectory = attemptTemporaryDirectory(
    secondClaimed.attemptId,
  );
  await mkdir(fencedTemporaryDirectory, { mode: 0o700 });
  await recoverAttemptSupervisors(
    state,
    stateRoot,
    hostConfiguration.supervision,
    recoveryOptions,
  );
  const conservativelyFenced = state.inspectJob(waitingAdmission.job.jobId);
  assert.equal(conservativelyFenced.job.state, "unknown");
  assert.equal(
    conservativelyFenced.attempts[0]?.outcome?.terminationEvidence,
    undefined,
  );
  assert.equal(conservativelyFenced.executionHold?.status, "active");
  assert.equal(state.listActiveExecutionHolds().length, 1);
  assert.equal(await pathExists(fencedTemporaryDirectory), true);
  assert.equal(
    state.releaseExecutionHold(waitingAdmission.job.jobId).executionHold.status,
    "released",
  );
  // Acknowledged release can't prove the Command stopped: retention removes it.
  assert.equal(await pathExists(fencedTemporaryDirectory), true);

  const retried = state.retryJob(
    claimedAdmission.job.jobId,
    "prior-boot-manual-retry",
    true,
  );
  assert.equal(retried.job.state, "queued");
  assert.equal(retried.manualRetry.duplicateEffectsAcknowledged, true);
  assert.equal(
    state.inspectJob(claimedAdmission.job.jobId).executionHold,
    null,
  );

  state.close();
  stateOpen = false;
  const daemon = startDaemon(installation);
  daemons.push(daemon);
  await waitForSocket(installation, daemon);
  const publicStatus = await requestQueueStatus(installation.env);
  assert.equal(publicStatus.capacity.executionHolds, 0);
  const publicInspection = await requestQueueJobInspect(
    installation.env,
    claimedAdmission.job.jobId,
  );
  assert.equal(
    publicInspection.attempts[0]?.outcome?.terminationEvidence,
    "host_reboot",
  );
  const humanInspection = await runCli(
    ["job", "inspect", claimedAdmission.job.jobId],
    installation.env,
  );
  assert.equal(humanInspection.code, 0, humanInspection.stderr);
  assert.match(humanInspection.stdout, /Termination evidence: host_reboot/u);
});

test("a claim crash becomes durable unknown and late packets attach through daemon recovery", async (t) => {
  const installation = await createInstallation((configuration) => {
    Object.assign(
      configuration.supervision as { reconciliationWindowMs: number },
      { reconciliationWindowMs: 25 },
    );
  });
  const migration = await runQueueMigrationGate(installation.stateRoot);
  const hostConfiguration = cloneConfiguration();
  Object.assign(
    hostConfiguration.supervision as { reconciliationWindowMs: number },
    { reconciliationWindowMs: 25 },
  );
  let stateOpen = true;
  const state = openQueueState(migration.databasePath, {
    hostConfiguration,
    hostConfigurationFile: join(installation.root, "host.json"),
  });
  const daemons: RunningDaemon[] = [];
  t.after(async () => {
    if (stateOpen) state.close();
    for (const daemon of daemons) await stopDaemon(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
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
  state.enableDefinition(definition.definitionId);
  const admission = state.triggerJob(
    definition.definitionId,
    "claim-crash-before-supervisor",
    null,
  );
  assert.equal(admission.kind, "accepted");
  assert.ok(admission.kind === "accepted");
  const claimed = state.claimNextQueuedJob();
  assert.ok(claimed !== undefined);

  await recoverAttemptSupervisors(
    state,
    installation.stateRoot,
    hostConfiguration.supervision,
  );

  const inspection = state.inspectJob(admission.job.jobId);
  assert.equal(inspection.job.state, "unknown");
  assert.equal(inspection.attempts.length, 1);
  assert.equal(inspection.attempts[0]?.attemptId, claimed.attemptId);
  assert.equal(inspection.attempts[0]?.state, "unknown");
  assert.equal(inspection.executionHold?.status, "active");
  assert.equal(state.listActiveExecutionHolds().length, 1);
  assert.equal(state.claimNextQueuedJob(), undefined);

  await ensureOutputArtifactDirectory(installation.stateRoot);
  await Promise.all([
    writeFile(
      outputArtifactPath(
        installation.stateRoot,
        claimed.outputArtifacts.stdout,
      ),
      "",
      {
        mode: 0o600,
      },
    ),
    writeFile(
      outputArtifactPath(
        installation.stateRoot,
        claimed.outputArtifacts.stderr,
      ),
      "",
      {
        mode: 0o600,
      },
    ),
  ]);
  const latePacket: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: claimed.attemptId,
    jobId: claimed.jobId,
    ownershipFence: claimed.ownershipFence,
    finishedAt: "2026-07-26T12:00:00.000Z",
    outcomeCode: "COMMAND_SUCCEEDED",
    exitCode: 0,
    exitSignal: null,
    diagnostic: "Command exited successfully.",
    output: {
      stdout: { artifactId: claimed.outputArtifacts.stdout, totalBytes: 0 },
      stderr: { artifactId: claimed.outputArtifacts.stderr, totalBytes: 0 },
    },
    result: null,
  };
  assert.equal(
    state.finalizeAttempt({ ...latePacket, ownershipFence: randomUUID() }),
    "ignored",
  );
  assert.equal(state.inspectJob(claimed.jobId).executionHold?.status, "active");
  state.close();
  stateOpen = false;
  // No supervisor ran, so terminal collection alone must remove the TMPDIR
  // once late evidence releases the hold (#209).
  const temporaryDirectory = attemptTemporaryDirectory(claimed.attemptId);
  await mkdir(temporaryDirectory, { mode: 0o700 });
  await writeFile(join(temporaryDirectory, "scratch"), "command bytes");

  const firstDaemon = startDaemon(installation);
  daemons.push(firstDaemon);
  await waitForSocket(installation, firstDaemon);
  const persistedUnknown = await requestQueueJobInspect(
    installation.env,
    claimed.jobId,
  );
  assert.equal(persistedUnknown.job.state, "unknown");
  assert.equal(persistedUnknown.attempts.length, 1);
  assert.equal(persistedUnknown.attempts[0]?.state, "unknown");
  assert.equal(persistedUnknown.executionHold?.status, "active");
  assert.equal(await pathExists(temporaryDirectory), true);
  await stopDaemon(firstDaemon);

  const terminalPath = join(
    attemptRuntimeDirectory(installation.stateRoot),
    `${claimed.attemptId}.terminal.json`,
  );
  await publishTerminalAttemptPacket(terminalPath, latePacket);
  const secondDaemon = startDaemon(installation);
  daemons.push(secondDaemon);
  await waitForSocket(installation, secondDaemon);
  const withLateEvidence = await requestQueueJobInspect(
    installation.env,
    claimed.jobId,
  );
  assert.equal(withLateEvidence.job.state, "unknown");
  assert.equal(withLateEvidence.attempts.length, 1);
  assert.equal(withLateEvidence.attempts[0]?.state, "unknown");
  assert.equal(
    withLateEvidence.attempts[0]?.outcome?.code,
    "EXECUTION_OUTCOME_UNKNOWN",
  );
  assert.equal(
    withLateEvidence.attempts[0]?.lateEvidence?.outcome.code,
    "COMMAND_SUCCEEDED",
  );
  assert.equal(withLateEvidence.executionHold?.status, "released");
  assert.equal(
    withLateEvidence.executionHold?.releaseReason,
    "late_terminal_evidence",
  );
  await waitUntil(
    "late terminal packet collection",
    async () => !(await pathExists(terminalPath)),
  );
  await waitUntil(
    "late terminal evidence removes the TMPDIR",
    async () => !(await pathExists(temporaryDirectory)),
  );
  await stopDaemon(secondDaemon);

  await publishTerminalAttemptPacket(terminalPath, latePacket);
  const thirdDaemon = startDaemon(installation);
  daemons.push(thirdDaemon);
  await waitForSocket(installation, thirdDaemon);
  await waitUntil(
    "duplicate late terminal packet collection",
    async () => !(await pathExists(terminalPath)),
  );
  const replayed = await requestQueueJobInspect(
    installation.env,
    claimed.jobId,
  );
  assert.deepEqual(replayed, withLateEvidence);
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === claimed.jobId &&
        event.eventCode === "JOB_EXECUTION_UNKNOWN",
    ).length,
    1,
  );
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === claimed.jobId &&
        event.eventCode === "EXECUTION_HOLD_RELEASED",
    ).length,
    1,
  );
});

test("an active supervisor reconnects across daemon restart without relaunch or duplicate finalization", async (t) => {
  const installation = await createInstallation((configuration) => {
    Object.assign(
      configuration.supervision as {
        leaseHeartbeatMs: number;
        leaseStaleAfterMs: number;
        reconciliationWindowMs: number;
      },
      {
        leaseHeartbeatMs: 50,
        leaseStaleAfterMs: 200,
        reconciliationWindowMs: 750,
      },
    );
  });
  const fixturePath = join(installation.root, "reconnect-fixture.mjs");
  const recordPath = join(installation.root, "reconnect-process.json");
  const releasePath = join(installation.root, "reconnect-release");
  const unusedMemberRelease = join(installation.root, "unused-member-release");
  await writeProcessFixture(fixturePath);
  const daemons: RunningDaemon[] = [];
  t.after(async () => {
    await writeFile(releasePath, "release", "utf8").catch(() => undefined);
    for (const daemon of daemons) await stopDaemon(daemon);
    await delay(100);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const firstDaemon = startDaemon(installation);
  daemons.push(firstDaemon);
  await waitForSocket(installation, firstDaemon);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    ["reconnect", recordPath, releasePath, unusedMemberRelease, "0"],
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "active-reconnect",
    null,
  );
  const processes = await readFixtureProcesses(recordPath);
  const runnerIdentity = await captureProcessIdentity(processes.initialPid);
  assert.deepEqual(
    (await readFile(`${recordPath}.launches`, "utf8")).trim().split("\n"),
    [String(processes.initialPid)],
  );
  const running = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  const attemptId = running.attempts[0]?.attemptId;
  assert.ok(attemptId !== undefined);
  const supervisorPath = attemptSupervisorPath(
    attemptRuntimeDirectory(installation.stateRoot),
    attemptId,
  );
  let firstSupervisorSequence = 0;
  let firstSupervisorFormat: number | undefined;
  let firstSupervisorBootIdentity: string | undefined;
  await waitUntil("first supervisor heartbeat", async () => {
    const record = await readAttemptSupervisorRecord(supervisorPath);
    firstSupervisorSequence = record?.heartbeatSequence ?? 0;
    firstSupervisorFormat = record?.formatVersion;
    firstSupervisorBootIdentity = record?.hostBootIdentity;
    return firstSupervisorSequence > 0;
  });
  assert.equal(firstSupervisorFormat, 2);
  assert.equal(isHostBootIdentity(firstSupervisorBootIdentity), true);
  const firstLeaseHeartbeat = attemptLeaseHeartbeat(
    installation.databasePath,
    attemptId,
  );

  await stopDaemon(firstDaemon);
  await delay(100);
  assert.equal((await inspectProcessIdentity(runnerIdentity)).state, "alive");

  const secondDaemon = startDaemon(installation);
  daemons.push(secondDaemon);
  await waitForSocket(installation, secondDaemon);
  const reconnected = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  assert.equal(reconnected.job.state, "running");
  assert.equal(reconnected.attempts.length, 1);
  assert.equal(reconnected.attempts[0]?.attemptId, attemptId);
  assert.equal((await inspectProcessIdentity(runnerIdentity)).state, "alive");
  assert.notEqual(
    attemptLeaseHeartbeat(installation.databasePath, attemptId),
    firstLeaseHeartbeat,
  );
  // A Dispatcher claim briefly moves the canonical record aside before it is
  // restored or superseded, so wait for a readable advanced record.
  await waitUntil("advanced supervisor heartbeat after restart", async () => {
    const record = await readAttemptSupervisorRecord(supervisorPath);
    return (
      record !== undefined && record.heartbeatSequence > firstSupervisorSequence
    );
  });

  await writeFile(releasePath, "release", "utf8");
  const terminal = await waitForTerminalJob(installation.env, submitted.jobId);
  assert.equal(terminal.job.state, "succeeded");
  assert.equal(terminal.attempts.length, 1);
  assert.deepEqual(
    (await readFile(`${recordPath}.launches`, "utf8")).trim().split("\n"),
    [String(processes.initialPid)],
  );
  assert.deepEqual(terminal.attempts[0]?.output.stdout.first, {
    encoding: "utf8",
    text: "before-restart-after-restart",
  });
  assert.equal(
    terminal.attempts[0]?.output.stdout.totalBytes,
    Buffer.byteLength("before-restart-after-restart"),
  );
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(terminalEventsFor(events, submitted.jobId).length, 1);
});

test("a stopped supervisor heartbeat becomes stale without renewing or redelivering its Attempt", async (t) => {
  const installation = await createInstallation((configuration) => {
    Object.assign(
      configuration.supervision as {
        leaseHeartbeatMs: number;
        leaseStaleAfterMs: number;
        reconciliationWindowMs: number;
      },
      {
        leaseHeartbeatMs: 50,
        leaseStaleAfterMs: 150,
        reconciliationWindowMs: 200,
      },
    );
  });
  const fixturePath = join(installation.root, "stale-lease-fixture.mjs");
  const recordPath = join(installation.root, "stale-lease-process.json");
  const releasePath = join(installation.root, "stale-lease-release");
  const unusedMemberRelease = join(installation.root, "unused-member-release");
  await writeProcessFixture(fixturePath);
  const daemon = startDaemon(installation);
  let runnerIdentity: ProcessIdentity | undefined;
  t.after(async () => {
    if (runnerIdentity !== undefined) {
      const inspection = await inspectProcessIdentity(runnerIdentity);
      if (inspection.state === "alive") killIfPresent(runnerIdentity.pid);
    }
    await writeFile(releasePath, "release", "utf8").catch(() => undefined);
    await stopDaemon(daemon);
    await delay(100);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation, daemon);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    ["single", recordPath, releasePath, unusedMemberRelease, "0"],
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "stale-heartbeat",
    null,
  );
  const processes = await readFixtureProcesses(recordPath);
  runnerIdentity = await captureProcessIdentity(processes.initialPid);
  const running = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  const attemptId = running.attempts[0]?.attemptId;
  assert.ok(attemptId !== undefined);
  const supervisorPath = attemptSupervisorPath(
    attemptRuntimeDirectory(installation.stateRoot),
    attemptId,
  );
  let supervisorIdentity: ProcessIdentity | undefined;
  await waitUntil("stale-test supervisor heartbeat", async () => {
    const record = await readAttemptSupervisorRecord(supervisorPath);
    if (record === undefined) return false;
    supervisorIdentity = {
      pid: record.supervisorPid,
      startEvidence: record.supervisorStartEvidence,
    };
    return attemptLeaseHeartbeat(installation.databasePath, attemptId) !== null;
  });
  assert.ok(supervisorIdentity !== undefined);
  process.kill(supervisorIdentity.pid, "SIGKILL");
  await waitForIdentityState(supervisorIdentity, "dead");
  await delay(100);
  const lastDurableHeartbeat = attemptLeaseHeartbeat(
    installation.databasePath,
    attemptId,
  );

  await delay(500);

  assert.equal(
    attemptLeaseHeartbeat(installation.databasePath, attemptId),
    lastDurableHeartbeat,
  );
  const stale = await requestQueueJobInspect(installation.env, submitted.jobId);
  assert.equal(stale.job.state, "unknown");
  assert.equal(stale.attempts.length, 1);
  assert.equal(stale.attempts[0]?.state, "unknown");
  assert.equal(stale.executionHold?.status, "active");
  // The Command may still be running, so the hold keeps its TMPDIR (#209).
  assert.equal(
    (await lstat(attemptTemporaryDirectory(attemptId))).isDirectory(),
    true,
  );
  assert.deepEqual(
    (await readFile(`${recordPath}.launches`, "utf8")).trim().split("\n"),
    [String(processes.initialPid)],
  );
});

test("startup exposes the recovery barrier and reconciles corrupt or stale evidence without redelivery", async (t) => {
  const installation = await createInstallation((configuration) => {
    Object.assign(
      configuration.supervision as {
        leaseHeartbeatMs: number;
        leaseStaleAfterMs: number;
        reconciliationWindowMs: number;
      },
      {
        leaseHeartbeatMs: 50,
        leaseStaleAfterMs: 150,
        reconciliationWindowMs: 1_500,
      },
    );
  });
  const fixturePath = join(installation.root, "barrier-fixture.mjs");
  const recordPath = join(installation.root, "barrier-process.json");
  const releasePath = join(installation.root, "barrier-release");
  const unusedMemberRelease = join(installation.root, "unused-member-release");
  await writeProcessFixture(fixturePath);
  const daemons: RunningDaemon[] = [];
  let runnerIdentity: ProcessIdentity | undefined;
  t.after(async () => {
    try {
      if (runnerIdentity !== undefined) {
        const inspection = await inspectProcessIdentity(runnerIdentity);
        if (inspection.state === "alive") killIfPresent(runnerIdentity.pid);
      }
      await writeFile(releasePath, "release", "utf8").catch(() => undefined);
    } finally {
      for (const daemon of daemons) await stopDaemon(daemon);
    }
    await delay(100);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const firstDaemon = startDaemon(installation);
  daemons.push(firstDaemon);
  await waitForSocket(installation, firstDaemon);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    ["single", recordPath, releasePath, unusedMemberRelease, "0"],
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "barrier-running-attempt",
    null,
  );
  const processes = await readFixtureProcesses(recordPath);
  runnerIdentity = await captureProcessIdentity(processes.initialPid);
  const running = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  const attemptId = running.attempts[0]?.attemptId;
  assert.ok(attemptId !== undefined);
  const runtimeDirectory = attemptRuntimeDirectory(installation.stateRoot);
  const supervisorPath = attemptSupervisorPath(runtimeDirectory, attemptId);
  let supervisorIdentity: ProcessIdentity | undefined;
  await waitUntil("supervisor identity", async () => {
    const record = await readAttemptSupervisorRecord(supervisorPath);
    if (record === undefined) return false;
    supervisorIdentity = {
      pid: record.supervisorPid,
      startEvidence: record.supervisorStartEvidence,
    };
    return true;
  });
  assert.ok(supervisorIdentity !== undefined);

  await stopDaemon(firstDaemon);
  killIfPresent(supervisorIdentity.pid);
  await waitForIdentityState(supervisorIdentity, "dead");
  const terminalPath = join(runtimeDirectory, `${attemptId}.terminal.json`);
  await writeFile(terminalPath, "{corrupt terminal packet", { mode: 0o600 });
  const staleRecord = await readAttemptSupervisorRecord(supervisorPath);
  assert.ok(staleRecord !== undefined);
  await writeFile(
    supervisorPath,
    JSON.stringify({ ...staleRecord, ownershipFence: randomUUID() }),
    { mode: 0o600 },
  );

  const secondDaemon = startDaemon(installation);
  daemons.push(secondDaemon);
  await waitForListeningSocket(installation, secondDaemon);
  const recovering = await requestQueueStatus(installation.env);
  assert.equal(recovering.queue.state, "recovering");
  assert.ok((recovering.queue.retryAfterMs ?? 0) > 0);
  const humanStatus = await runCli(["status"], installation.env);
  assert.equal(humanStatus.code, 0, humanStatus.stderr);
  assert.match(humanStatus.stdout, /Queue state: recovering/u);
  assert.match(humanStatus.stdout, /Recovery retry after: \d+ ms/u);
  await assert.rejects(
    requestQueueTrigger(
      installation.env,
      definitionId,
      "effect-during-recovery",
      null,
    ),
    (error: unknown) => {
      assert.ok(isQueueDiagnosticError(error));
      assert.equal(error.diagnostic.code, "QUEUE_RECOVERING");
      assert.equal(error.diagnostic.evidence.queueState, "recovering");
      assert.ok((error.diagnostic.evidence.retryAfterMs as number) > 0);
      return true;
    },
  );

  await waitForSocket(installation, secondDaemon);
  assert.equal(
    (await requestQueueStatus(installation.env)).queue.state,
    "ready",
  );
  assert.equal(await pathExists(terminalPath), false);
  assert.equal(await pathExists(supervisorPath), false);
  const quarantinedRecoveryNames = await readdir(runtimeDirectory);
  for (const canonicalName of [
    `${attemptId}.terminal.json`,
    `${attemptId}.supervisor.json`,
  ]) {
    assert.equal(
      quarantinedRecoveryNames.filter(
        (name) =>
          name.startsWith(`.${canonicalName}.`) &&
          name.endsWith(".quarantined"),
      ).length,
      1,
    );
  }
  const reconciled = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  assert.equal(reconciled.job.state, "unknown");
  assert.equal(reconciled.attempts.length, 1);
  assert.equal(reconciled.attempts[0]?.attemptId, attemptId);
  assert.equal(reconciled.attempts[0]?.state, "unknown");
  assert.equal(reconciled.executionHold?.status, "active");

  const falseAcknowledgement = await exchangeProtocol(installation.socketPath, {
    protocolVersion: 1,
    operation: "job execution-hold release",
    jobId: submitted.jobId,
    acknowledgeDuplicateEffects: false,
  });
  assert.equal(falseAcknowledgement.ok, false);
  assert.equal(
    (falseAcknowledgement.error as { readonly code: string }).code,
    "DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED",
  );
  assert.equal(
    (await requestQueueJobInspect(installation.env, submitted.jobId))
      .executionHold?.status,
    "active",
  );

  const missingAcknowledgement = await runCli(
    ["job", "execution-hold", "release", submitted.jobId, "--json"],
    installation.env,
  );
  assert.equal(missingAcknowledgement.code, 2);
  assert.match(missingAcknowledgement.stderr, /CLI_USAGE_INVALID/u);

  const released = await runCli(
    [
      "job",
      "execution-hold",
      "release",
      submitted.jobId,
      "--acknowledge-duplicate-effects",
      "--json",
    ],
    installation.env,
  );
  assert.equal(released.code, 0, released.stderr);
  const releasedBody = JSON.parse(released.stdout) as {
    readonly result: {
      readonly changed: boolean;
      readonly executionHold: {
        readonly status: string;
        readonly releasedAt: string;
        readonly releaseReason: string;
        readonly duplicateEffectsAcknowledged: boolean;
      };
    };
  };
  assert.equal(releasedBody.result.changed, true);
  assert.deepEqual(releasedBody.result.executionHold, {
    ...releasedBody.result.executionHold,
    status: "released",
    releaseReason: "duplicate_effects_acknowledged",
    duplicateEffectsAcknowledged: true,
  });
  await stopDaemon(secondDaemon);
  const thirdDaemon = startDaemon(installation);
  daemons.push(thirdDaemon);
  await waitForSocket(installation, thirdDaemon);
  const afterRelease = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  assert.equal(afterRelease.job.state, "unknown");
  assert.equal(afterRelease.attempts[0]?.state, "unknown");
  assert.equal(afterRelease.executionHold?.status, "released");
  assert.equal(
    afterRelease.executionHold?.releasedAt,
    releasedBody.result.executionHold.releasedAt,
  );

  const replay = await runCli(
    [
      "job",
      "execution-hold",
      "release",
      submitted.jobId,
      "--acknowledge-duplicate-effects",
    ],
    installation.env,
  );
  assert.equal(replay.code, 0, replay.stderr);
  assert.match(replay.stdout, /Execution hold release: changed=false\./u);
  const hold = afterRelease.executionHold;
  assert.ok(hold !== null);
  for (const evidence of [
    submitted.jobId,
    afterRelease.job.state,
    afterRelease.job.definitionId,
    String(afterRelease.job.definitionRevision),
    afterRelease.job.createdAt,
    afterRelease.job.queuedAt,
    String(afterRelease.job.triggerInputBytes),
    afterRelease.job.triggerInputSha256,
    afterRelease.job.definitionSnapshotSha256,
    hold.attemptId,
    hold.definitionId,
    String(hold.definitionRevision),
    hold.createdAt,
    hold.releasedAt,
    hold.releaseReason,
    String(hold.duplicateEffectsAcknowledged),
  ]) {
    assert.ok(evidence !== null);
    assert.ok(replay.stdout.includes(evidence), evidence);
  }
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(
    events.filter(
      (event) =>
        event.jobId === submitted.jobId &&
        event.eventCode === "EXECUTION_HOLD_RELEASED",
    ).length,
    1,
  );
});

test("terminal packets survive daemon downtime and exact duplicate replay is collected once", async (t) => {
  const installation = await createInstallation();
  const fixturePath = join(installation.root, "downtime-fixture.mjs");
  const recordPath = join(installation.root, "downtime-record.json");
  const releasePath = join(installation.root, "downtime-release");
  const unusedMemberRelease = join(installation.root, "unused-member-release");
  await writeProcessFixture(fixturePath);
  const daemons: RunningDaemon[] = [];
  t.after(async () => {
    await writeFile(releasePath, "release", "utf8").catch(() => undefined);
    for (const daemon of daemons) await stopDaemon(daemon);
    await delay(100);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const firstDaemon = startDaemon(installation);
  daemons.push(firstDaemon);
  await waitForSocket(installation, firstDaemon);
  const definitionId = await createEnabledDefinition(
    installation,
    fixturePath,
    ["single", recordPath, releasePath, unusedMemberRelease, "0"],
  );
  const submitted = await requestQueueTrigger(
    installation.env,
    definitionId,
    "daemon-downtime-terminal-packet",
    null,
  );
  await readFixtureProcesses(recordPath);
  const running = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  const attemptId = running.attempts[0]?.attemptId;
  assert.ok(attemptId !== undefined);
  assert.equal(running.job.state, "running");
  await stopDaemon(firstDaemon);

  await writeFile(releasePath, "release", "utf8");
  const terminalPath = join(
    attemptRuntimeDirectory(installation.stateRoot),
    `${attemptId}.terminal.json`,
  );
  let packet: TerminalAttemptPacket | undefined;
  await waitUntil(
    "terminal packet publication during daemon downtime",
    async () => {
      packet = await readTerminalAttemptPacket(terminalPath);
      return packet !== undefined;
    },
  );
  assert.ok(packet !== undefined);

  const secondDaemon = startDaemon(installation);
  daemons.push(secondDaemon);
  await waitForSocket(installation, secondDaemon);
  const terminal = await waitForTerminalJob(installation.env, submitted.jobId);
  assert.equal(terminal.job.state, "succeeded");
  await waitUntil(
    "terminal packet collection",
    async () => !(await pathExists(terminalPath)),
  );
  await stopDaemon(secondDaemon);

  await publishTerminalAttemptPacket(terminalPath, packet);
  const thirdDaemon = startDaemon(installation);
  daemons.push(thirdDaemon);
  await waitForSocket(installation, thirdDaemon);
  await waitUntil(
    "duplicate terminal packet collection",
    async () => !(await pathExists(terminalPath)),
  );
  const replayed = await requestQueueJobInspect(
    installation.env,
    submitted.jobId,
  );
  assert.deepEqual(replayed, terminal);
  const events = (await requestQueueEventCatchUp(installation.env, 200)).events;
  assert.equal(terminalEventsFor(events, submitted.jobId).length, 1);
});
