import { randomUUID } from "node:crypto";
import {
  closeSync,
  constants as fsConstants,
  fstatSync,
  lstatSync,
  openSync,
  readSync,
} from "node:fs";
import { homedir, userInfo } from "node:os";
import { performance } from "node:perf_hooks";
import {
  chmod,
  link,
  lstat,
  mkdir,
  open,
  readFile,
  rename,
  rmdir,
  unlink,
} from "node:fs/promises";
import { join } from "node:path";
import type { Server, Socket } from "node:net";
import { type AttemptCommandIdentity } from "./attempt-protocol.js";
import { evaluateQueueCheck, type QueueCheckEvaluation } from "./check.js";
import {
  recoverAttemptSupervisors,
  startAttemptRunner,
  type AttemptRunner,
  type AttemptRunnerOptions,
} from "./attempt-runner.js";
import { QueueDiagnosticError } from "./diagnostic.js";
import {
  canonicalHostConfiguration,
  loadHostConfigurationFromRoots,
  parseHostConfiguration,
  prepareInstallationOwnershipRoot,
  prepareXdgRoots,
  type LoadedHostConfiguration,
} from "./host-config.js";
import {
  createQueueProtocolServer,
  PROTOCOL_MAJOR,
  QUEUE_SOCKET_NAME,
  type QueueStatus,
  type QueueStatusDiagnostic,
  type QueueStatusDimension,
  type QueueStatusReference,
} from "./protocol.js";
import { captureProcessIdentity } from "./process-identity.js";
import {
  CURRENT_QUEUE_SCHEMA_VERSION,
  runQueueMigrationGate,
  type QueueMigrationGateResult,
} from "./sqlite-state.js";
import {
  openQueueState,
  type QueueClock,
  type QueueState,
} from "./definition-store.js";
import type { PlatformStartupService } from "./startup.js";

const DAEMON_VERSION = "0.0.0";
const ARTIFACT_COLLECTION_INTERVAL_MS = 60 * 60 * 1_000;
const OWNERSHIP_DIRECTORY_NAME = "daemon.lock";
const OWNER_FILE_NAME = "owner.json";

interface DaemonIdentity {
  readonly ownerId: string;
  readonly pid: number;
  readonly startedAt: string;
  readonly processStartEvidence: string;
}

interface OwnershipRecord {
  readonly formatVersion: 1;
  readonly daemon: DaemonIdentity;
}

export interface ForegroundDaemonReady {
  readonly status: QueueStatus;
}

export interface ForegroundDaemonOptions {
  readonly env: NodeJS.ProcessEnv;
  readonly onReady?: (ready: ForegroundDaemonReady) => void;
  readonly migrationGate?: (stateRoot: string) => Promise<unknown>;
  readonly recoverAttempts?: typeof recoverAttemptSupervisors;
  readonly clock?: QueueClock;
  /** Narrow deterministic seam; production collection remains hourly. */
  readonly artifactCollectionIntervalMs?: number;
  /** Narrow deterministic seam for the Dispatcher claim boundary. */
  readonly attemptRunnerOptions?: AttemptRunnerOptions;
  /** Narrow deterministic seam for a storage-status partial failure. */
  readonly statusStorageProbe?: (databasePath: string) => number;
  /** Narrow deterministic seam for Scheduler accounting and heartbeat behavior. */
  readonly schedulerTick?: (state: QueueState) => void;
  /** Identifies an OMQueue-owned platform launch for restart guidance only. */
  readonly startupAdapter?: "launchd" | "systemd";
  /** Controlled read-only platform-service seam for comprehensive Queue check. */
  readonly checkStartupService?: PlatformStartupService;
  readonly checkStartupPlatform?: string;
  readonly checkStartupCommand?: {
    readonly executable: string;
    readonly arguments: readonly string[];
  };
  /** Narrow deterministic seam; abandoned removal preparation resumes automatically. */
  readonly startupRemovalPauseMs?: number;
  readonly stopSignal?: AbortSignal;
}

function configuredStartupAdapter(
  options: ForegroundDaemonOptions,
): "launchd" | "systemd" | undefined {
  const adapter = options.startupAdapter ?? options.env.OMQUEUE_STARTUP_ADAPTER;
  return adapter === "launchd" || adapter === "systemd" ? adapter : undefined;
}

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

async function processStartEvidence(pid: number): Promise<string> {
  return (await captureProcessIdentity(pid)).startEvidence;
}

async function currentDaemonIdentity(): Promise<DaemonIdentity> {
  try {
    return {
      ownerId: randomUUID(),
      pid: process.pid,
      startedAt: new Date().toISOString(),
      processStartEvidence: await processStartEvidence(process.pid),
    };
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "DAEMON_IDENTITY_UNAVAILABLE",
        message: "Queue daemon process identity could not be established.",
        evidence: { pid: process.pid, platform: process.platform },
        nextAction:
          "Run OMQueue on macOS or Linux where the installation user can inspect its own process identity, then retry.",
      },
      { cause: error },
    );
  }
}

function ownerRecord(identity: DaemonIdentity): OwnershipRecord {
  return { formatVersion: 1, daemon: identity };
}

function isOwnershipRecord(value: unknown): value is OwnershipRecord {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const record = value as Record<string, unknown>;
  if (
    record.formatVersion !== 1 ||
    typeof record.daemon !== "object" ||
    record.daemon === null ||
    Array.isArray(record.daemon)
  ) {
    return false;
  }
  const daemon = record.daemon as Record<string, unknown>;
  const ownerFields = ["formatVersion", "daemon"];
  const daemonFields = ["ownerId", "pid", "startedAt", "processStartEvidence"];
  return (
    Object.keys(record).every((field) => ownerFields.includes(field)) &&
    Object.keys(record).length === ownerFields.length &&
    Object.keys(daemon).every((field) => daemonFields.includes(field)) &&
    Object.keys(daemon).length === daemonFields.length &&
    typeof daemon.ownerId === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u.test(
      daemon.ownerId,
    ) &&
    Number.isSafeInteger(daemon.pid) &&
    (daemon.pid as number) > 0 &&
    typeof daemon.startedAt === "string" &&
    !Number.isNaN(Date.parse(daemon.startedAt)) &&
    new Date(daemon.startedAt).toISOString() === daemon.startedAt &&
    typeof daemon.processStartEvidence === "string" &&
    daemon.processStartEvidence.length > 0
  );
}

interface LivenessProof {
  readonly state: "alive" | "dead" | "unverified";
  readonly evidence: string;
}

interface AcquiredOwnership {
  readonly lockPath: string;
  readonly previousOwner?: {
    readonly identity: DaemonIdentity;
    readonly deathEvidence: string;
  };
}

const TAKEOVER_FILE_NAME = "takeover.json";

async function inspectPrivateOwnershipEntry(
  path: string,
  kind: "directory" | "file",
): Promise<void> {
  const stat = await lstat(path);
  const expectedMode = kind === "directory" ? 0o700 : 0o600;
  const expectedType =
    kind === "directory" ? stat.isDirectory() : stat.isFile();
  const uid = process.getuid?.();
  const actualType = stat.isDirectory()
    ? "directory"
    : stat.isFile()
      ? "file"
      : stat.isSocket()
        ? "socket"
        : "other";
  if (
    uid === undefined ||
    !expectedType ||
    stat.isSymbolicLink() ||
    stat.uid !== uid ||
    (stat.mode & 0o7777) !== expectedMode
  ) {
    throw new QueueDiagnosticError({
      code: "PRIVATE_PATH_UNSAFE",
      message: "Queue installation ownership entry is not owner-private.",
      evidence: {
        path,
        expectedType: kind,
        actualType,
        expectedUid: uid ?? "unavailable",
        actualUid: stat.uid,
        expectedMode: expectedMode.toString(8).padStart(4, "0"),
        actualMode: (stat.mode & 0o7777).toString(8).padStart(4, "0"),
      },
      nextAction: `Move ${JSON.stringify(path)} aside for inspection, verify that no Queue daemon owns the installation, then rerun 'omqueue daemon run'.`,
    });
  }
}

async function readOwnershipFile(
  path: string,
  ownershipPath: string,
): Promise<OwnershipRecord> {
  try {
    await inspectPrivateOwnershipEntry(path, "file");
    const text = await readFile(path, "utf8");
    const parsed = JSON.parse(text) as unknown;
    if (!isOwnershipRecord(parsed) || text !== `${JSON.stringify(parsed)}\n`) {
      throw new Error("invalid owner shape or encoding");
    }
    return parsed;
  } catch (error) {
    if (error instanceof QueueDiagnosticError) throw error;
    throw new QueueDiagnosticError(
      {
        code: "DAEMON_OWNERSHIP_UNVERIFIED",
        message: "Existing Queue installation ownership could not be verified.",
        evidence: { ownershipPath },
        nextAction: `Verify that no Queue daemon owns the installation, move ${JSON.stringify(ownershipPath)} aside for inspection, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  }
}

async function readExistingOwner(lockPath: string): Promise<OwnershipRecord> {
  await inspectPrivateOwnershipEntry(lockPath, "directory");
  return readOwnershipFile(join(lockPath, OWNER_FILE_NAME), lockPath);
}

async function writeOwnershipFile(
  path: string,
  record: OwnershipRecord,
): Promise<void> {
  const handle = await open(path, "wx", 0o600);
  try {
    await handle.chmod(0o600);
    await handle.writeFile(`${JSON.stringify(record)}\n`, "utf8");
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function writeOwnerFile(
  directory: string,
  record: OwnershipRecord,
): Promise<void> {
  await writeOwnershipFile(join(directory, OWNER_FILE_NAME), record);
}

async function proveDaemonLiveness(
  identity: DaemonIdentity,
): Promise<LivenessProof> {
  try {
    process.kill(identity.pid, 0);
  } catch (error) {
    if (isNodeError(error) && error.code === "ESRCH") {
      return {
        state: "dead",
        evidence: `PID ${identity.pid} does not exist`,
      };
    }
    return {
      state: "unverified",
      evidence: `PID ${identity.pid} could not be inspected (${isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN"})`,
    };
  }

  try {
    const actualStartEvidence = await processStartEvidence(identity.pid);
    if (actualStartEvidence === identity.processStartEvidence) {
      return {
        state: "alive",
        evidence: `PID ${identity.pid} matches recorded process start evidence ${JSON.stringify(identity.processStartEvidence)}`,
      };
    }
    return {
      state: "dead",
      evidence: `PID ${identity.pid} was reused: observed ${JSON.stringify(actualStartEvidence)}, recorded ${JSON.stringify(identity.processStartEvidence)}`,
    };
  } catch (error) {
    try {
      process.kill(identity.pid, 0);
    } catch (secondError) {
      if (isNodeError(secondError) && secondError.code === "ESRCH") {
        return {
          state: "dead",
          evidence: `PID ${identity.pid} exited while its identity was inspected`,
        };
      }
    }
    return {
      state: "unverified",
      evidence: `PID ${identity.pid} exists but its process start evidence could not be read`,
    };
  }
}

async function cleanTemporaryOwnershipDirectory(path: string): Promise<void> {
  await unlink(join(path, OWNER_FILE_NAME)).catch(() => undefined);
  await rmdir(path).catch(() => undefined);
}

async function ensureOwnershipDirectory(lockPath: string): Promise<void> {
  try {
    await mkdir(lockPath, { mode: 0o700 });
    await chmod(lockPath, 0o700);
  } catch (error) {
    if (!isNodeError(error) || error.code !== "EEXIST") throw error;
    await inspectPrivateOwnershipEntry(lockPath, "directory");
  }
}

async function tryAcquireFreshOwnership(
  runtimeRoot: string,
  identity: DaemonIdentity,
): Promise<string | undefined> {
  const lockPath = join(runtimeRoot, OWNERSHIP_DIRECTORY_NAME);
  const temporaryPath = join(
    runtimeRoot,
    `.${OWNERSHIP_DIRECTORY_NAME}.${identity.ownerId}.tmp`,
  );
  await mkdir(temporaryPath, { mode: 0o700 });
  try {
    await chmod(temporaryPath, 0o700);
    await writeOwnerFile(temporaryPath, ownerRecord(identity));
    for (;;) {
      await ensureOwnershipDirectory(lockPath);
      try {
        await link(
          join(temporaryPath, OWNER_FILE_NAME),
          join(lockPath, OWNER_FILE_NAME),
        );
        return lockPath;
      } catch (error) {
        if (isNodeError(error) && error.code === "EEXIST") return undefined;
        if (isNodeError(error) && error.code === "ENOENT") continue;
        throw error;
      }
    }
  } finally {
    await cleanTemporaryOwnershipDirectory(temporaryPath);
  }
}

async function claimStaleOwnership(
  lockPath: string,
  existing: OwnershipRecord,
  identity: DaemonIdentity,
): Promise<boolean> {
  const takeoverPath = join(lockPath, TAKEOVER_FILE_NAME);
  const temporaryTakeoverPath = join(
    lockPath,
    `.${TAKEOVER_FILE_NAME}.${identity.ownerId}.tmp`,
  );
  await writeOwnershipFile(temporaryTakeoverPath, ownerRecord(identity));
  try {
    await link(temporaryTakeoverPath, takeoverPath);
  } catch (error) {
    if (!isNodeError(error) || error.code !== "EEXIST") throw error;
    const claimant = await readOwnershipFile(takeoverPath, lockPath);
    const liveness = await proveDaemonLiveness(claimant.daemon);
    throw new QueueDiagnosticError({
      code: "DAEMON_OWNERSHIP_UNVERIFIED",
      message: "Queue installation ownership takeover is already in progress.",
      evidence: {
        ownershipPath: lockPath,
        claimantOwnerId: claimant.daemon.ownerId,
        claimantPid: claimant.daemon.pid,
        liveness: liveness.evidence,
      },
      nextAction:
        liveness.state === "alive"
          ? "Wait for the in-progress daemon startup to finish, then retry."
          : `Verify that no Queue daemon owns the installation, move ${JSON.stringify(lockPath)} aside for inspection, then rerun 'omqueue daemon run'.`,
    });
  } finally {
    await unlink(temporaryTakeoverPath).catch(() => undefined);
  }

  const temporaryOwnerPath = join(
    lockPath,
    `.${OWNER_FILE_NAME}.${identity.ownerId}.tmp`,
  );
  try {
    const observed = await readExistingOwner(lockPath);
    if (observed.daemon.ownerId !== existing.daemon.ownerId) return false;
    const repeatedProof = await proveDaemonLiveness(observed.daemon);
    if (repeatedProof.state !== "dead") return false;

    await writeOwnershipFile(temporaryOwnerPath, ownerRecord(identity));
    await rename(temporaryOwnerPath, join(lockPath, OWNER_FILE_NAME));
    return true;
  } finally {
    await unlink(temporaryOwnerPath).catch(() => undefined);
    await unlink(takeoverPath).catch(() => undefined);
  }
}

async function pathIsMissing(path: string): Promise<boolean> {
  try {
    await lstat(path);
    return false;
  } catch (error) {
    if (isNodeError(error) && error.code === "ENOENT") return true;
    throw error;
  }
}

async function acquireOwnership(
  runtimeRoot: string,
  identity: DaemonIdentity,
): Promise<AcquiredOwnership> {
  const lockPath = join(runtimeRoot, OWNERSHIP_DIRECTORY_NAME);
  for (;;) {
    const freshLockPath = await tryAcquireFreshOwnership(runtimeRoot, identity);
    if (freshLockPath !== undefined) return { lockPath: freshLockPath };

    let existing: OwnershipRecord;
    try {
      existing = await readExistingOwner(lockPath);
    } catch (error) {
      if (
        (await pathIsMissing(lockPath)) ||
        (await pathIsMissing(join(lockPath, OWNER_FILE_NAME)))
      ) {
        continue;
      }
      throw error;
    }
    const liveness = await proveDaemonLiveness(existing.daemon);
    if (liveness.state === "alive") {
      throw new QueueDiagnosticError({
        code: "DAEMON_ALREADY_RUNNING",
        message: "Another Queue daemon owns this installation.",
        evidence: {
          ownerId: existing.daemon.ownerId,
          pid: existing.daemon.pid,
          startedAt: existing.daemon.startedAt,
          processStartEvidence: existing.daemon.processStartEvidence,
          liveness: liveness.evidence,
          ownershipPath: lockPath,
        },
        nextAction: `Stop daemon PID ${existing.daemon.pid} with 'kill -TERM ${existing.daemon.pid}', wait for it to exit, then rerun 'omqueue daemon run'.`,
      });
    }
    if (liveness.state === "unverified") {
      throw new QueueDiagnosticError({
        code: "DAEMON_OWNERSHIP_UNVERIFIED",
        message: "Existing Queue daemon liveness could not be verified.",
        evidence: {
          ownerId: existing.daemon.ownerId,
          pid: existing.daemon.pid,
          processStartEvidence: existing.daemon.processStartEvidence,
          liveness: liveness.evidence,
          ownershipPath: lockPath,
        },
        nextAction: `Verify process ${existing.daemon.pid} and ${JSON.stringify(lockPath)} manually; move the ownership directory aside only after proving that daemon identity dead, then rerun 'omqueue daemon run'.`,
      });
    }

    if (!(await claimStaleOwnership(lockPath, existing, identity))) continue;
    return {
      lockPath,
      previousOwner: {
        identity: existing.daemon,
        deathEvidence: liveness.evidence,
      },
    };
  }
}

async function releaseOwnership(
  lockPath: string,
  identity: DaemonIdentity,
): Promise<void> {
  let existing: OwnershipRecord;
  try {
    existing = await readExistingOwner(lockPath);
  } catch {
    return;
  }
  if (existing.daemon.ownerId !== identity.ownerId) return;
  await unlink(join(lockPath, OWNER_FILE_NAME)).catch(() => undefined);
  await rmdir(lockPath).catch(() => undefined);
}

async function ensureSocketAbsent(
  socketPath: string,
  previousOwner: AcquiredOwnership["previousOwner"],
): Promise<void> {
  let stat;
  try {
    stat = await lstat(socketPath);
  } catch (error) {
    if (isNodeError(error) && error.code === "ENOENT") return;
    throw error;
  }
  if (previousOwner === undefined) {
    throw new QueueDiagnosticError({
      code: "SOCKET_OWNERSHIP_UNVERIFIED",
      message: "Existing Queue socket ownership could not be verified.",
      evidence: { socketPath, ownershipEvidence: "no recorded prior owner" },
      nextAction: `Verify that no Queue daemon owns the installation, move ${JSON.stringify(socketPath)} aside for inspection, then rerun 'omqueue daemon run'.`,
    });
  }

  const uid = process.getuid?.();
  if (
    uid === undefined ||
    !stat.isSocket() ||
    stat.isSymbolicLink() ||
    stat.uid !== uid ||
    (stat.mode & 0o7777) !== 0o600
  ) {
    throw new QueueDiagnosticError({
      code: "PRIVATE_PATH_UNSAFE",
      message: "Stale Queue socket is not an owner-private Unix socket.",
      evidence: {
        socketPath,
        priorOwnerId: previousOwner.identity.ownerId,
        priorOwnerPid: previousOwner.identity.pid,
        deathEvidence: previousOwner.deathEvidence,
        expectedType: "socket",
        actualType: stat.isSocket() ? "socket" : "other",
        expectedUid: uid ?? "unavailable",
        actualUid: stat.uid,
        expectedMode: "0600",
        actualMode: (stat.mode & 0o7777).toString(8).padStart(4, "0"),
      },
      nextAction: `Move ${JSON.stringify(socketPath)} aside for inspection, repair the private runtime path, then rerun 'omqueue daemon run'.`,
    });
  }
  await unlink(socketPath);
}

interface PrivateSocketListener {
  readonly server: Server;
  readonly connections: ReadonlySet<Socket>;
}

interface IntervalRunner {
  stop(): void;
}

interface SchedulerRunner extends IntervalRunner {
  requestAccounting(): void;
}

interface SchedulerStatusTracker {
  heartbeatAt: string | null;
  heartbeatMonotonicAt: number | null;
  failureCode: string | null;
}

function startArtifactCollector(
  state: QueueState,
  intervalMs: number,
): IntervalRunner {
  let collecting = false;
  const timer = setInterval(() => {
    if (collecting) return;
    collecting = true;
    void state
      .collectExpiredArtifacts()
      .catch(() => undefined)
      .finally(() => (collecting = false));
  }, intervalMs);
  timer.unref();
  return { stop: () => clearInterval(timer) };
}

function startScheduler(
  state: QueueState,
  clock: QueueClock | undefined,
  tracker: SchedulerStatusTracker,
  tick: (state: QueueState) => void,
): SchedulerRunner {
  let lastSuccessfullyAccountedMinute: number | null = null;
  const runTick = (): void => {
    try {
      const accountingInstant = clock?.now() ?? new Date();
      const currentUtcMinute = Math.floor(accountingInstant.getTime() / 60_000);
      if (currentUtcMinute !== lastSuccessfullyAccountedMinute) {
        tick(state);
        lastSuccessfullyAccountedMinute = currentUtcMinute;
      }
      const instant = clock?.now() ?? new Date();
      tracker.heartbeatAt = instant.toISOString();
      tracker.heartbeatMonotonicAt =
        clock?.monotonicNow?.() ?? performance.now();
      tracker.failureCode = null;
    } catch (error) {
      tracker.failureCode =
        error instanceof QueueDiagnosticError
          ? error.diagnostic.code
          : "OMQUEUE_INTERNAL_ERROR";
    }
  };
  runTick();
  const timer = setInterval(runTick, 1_000);
  return {
    requestAccounting: () => {
      lastSuccessfullyAccountedMinute = null;
    },
    stop: () => clearInterval(timer),
  };
}

async function closePrivateSocketListener(
  listener: PrivateSocketListener,
): Promise<void> {
  for (const connection of listener.connections) connection.destroy();
  if (!listener.server.listening) return;
  await new Promise<void>((resolve) => listener.server.close(() => resolve()));
}

async function listenOnPrivateSocket(
  socketPath: string,
  readStatus: () => QueueStatus,
  readCheck: () => Promise<QueueCheckEvaluation>,
  readQueueState: () => QueueStatus["queue"],
  definitionState: QueueState,
  prepareStartupRemoval: () => void,
  cancelStartupRemoval: () => void,
  requestScheduleAccounting: () => void,
  wakeAttemptRunner: () => void,
  clock?: QueueClock,
): Promise<PrivateSocketListener> {
  const server = createQueueProtocolServer(
    readStatus,
    readQueueState,
    definitionState,
    {
      ...(clock === undefined ? {} : { clock }),
      readCheck,
      prepareStartupRemoval,
      cancelStartupRemoval,
      requestScheduleAccounting,
      wakeAttemptRunner,
    },
  );
  const connections = new Set<Socket>();
  const listener = { server, connections };
  server.on("connection", (connection) => {
    connections.add(connection);
    connection.once("close", () => connections.delete(connection));
  });

  try {
    const priorUmask = process.umask(0o177);
    try {
      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(socketPath, () => {
          server.off("error", reject);
          resolve();
        });
      });
    } finally {
      process.umask(priorUmask);
    }

    await chmod(socketPath, 0o600);
    const stat = await lstat(socketPath);
    const uid = process.getuid?.();
    if (
      !stat.isSocket() ||
      stat.isSymbolicLink() ||
      uid === undefined ||
      stat.uid !== uid ||
      (stat.mode & 0o7777) !== 0o600
    ) {
      throw new QueueDiagnosticError({
        code: "PRIVATE_PATH_UNSAFE",
        message: "Queue protocol socket is not owner-private.",
        evidence: {
          socketPath,
          expectedUid: uid ?? "unavailable",
          actualUid: stat.uid,
          expectedMode: "0600",
          actualMode: (stat.mode & 0o7777).toString(8).padStart(4, "0"),
        },
        nextAction: `Move or remove ${JSON.stringify(socketPath)}, verify the runtime root is owner-private, then rerun 'omqueue daemon run'.`,
      });
    }
    return listener;
  } catch (error) {
    await closePrivateSocketListener(listener);
    if (error instanceof QueueDiagnosticError) throw error;
    throw new QueueDiagnosticError(
      {
        code: "QUEUE_SOCKET_OPEN_FAILED",
        message: "Queue protocol socket could not be opened privately.",
        evidence: {
          socketPath,
          errorCode: isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN",
        },
        nextAction: `Inspect ${JSON.stringify(socketPath)} and its private runtime root, resolve the filesystem error, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  }
}

function commandIdentity(env: NodeJS.ProcessEnv): AttemptCommandIdentity {
  const owner = userInfo();
  return {
    home: env.HOME && env.HOME.length > 0 ? env.HOME : homedir(),
    user: env.USER && env.USER.length > 0 ? env.USER : owner.username,
    logname:
      env.LOGNAME && env.LOGNAME.length > 0 ? env.LOGNAME : owner.username,
  };
}

const STATUS_FILE_BYTE_LIMIT = 2 * 1024 * 1024;
const SCHEDULER_INTERVAL_MS = 1_000;
const SCHEDULER_STALE_AFTER_MS = 5_000;
const STARTUP_REMOVAL_ADMISSION_PAUSE_MS = 30_000;

interface QueueStatusRuntime {
  readonly loaded: LoadedHostConfiguration;
  readonly identity: DaemonIdentity;
  readonly socketPath: string;
  readonly migration: QueueMigrationGateResult;
  readonly state: QueueState;
  readonly scheduler: SchedulerStatusTracker;
  readonly clock?: QueueClock;
  readonly storageProbe: (databasePath: string) => number;
  readonly startupAdapter?: "launchd" | "systemd";
  readonly queue: {
    state: "ready" | "recovering";
    retryAfterMs?: number;
  };
}

function statusErrorCode(error: unknown): string {
  return isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN";
}

function statusDatabaseSize(path: string): number {
  const stat = lstatSync(path);
  const uid = process.getuid?.();
  if (
    !stat.isFile() ||
    stat.isSymbolicLink() ||
    uid === undefined ||
    stat.uid !== uid ||
    (stat.mode & 0o7777) !== 0o600
  ) {
    throw Object.assign(new Error("unsafe database file"), {
      code: "UNSAFE_FILE",
    });
  }
  return stat.size;
}

function readBoundedStatusFile(path: string): Buffer {
  const stat = lstatSync(path);
  const uid = process.getuid?.();
  if (
    !stat.isFile() ||
    stat.isSymbolicLink() ||
    uid === undefined ||
    stat.uid !== uid ||
    (stat.mode & 0o7777) !== 0o600
  ) {
    throw Object.assign(new Error("unsafe file type, owner, or mode"), {
      code: "UNSAFE_FILE",
    });
  }
  if (stat.size > STATUS_FILE_BYTE_LIMIT) {
    throw Object.assign(new Error("file exceeds status byte limit"), {
      code: "FILE_TOO_LARGE",
    });
  }
  const descriptor = openSync(
    path,
    fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW,
  );
  try {
    const opened = fstatSync(descriptor);
    if (
      !opened.isFile() ||
      opened.uid !== uid ||
      (opened.mode & 0o7777) !== 0o600 ||
      opened.size !== stat.size
    ) {
      throw Object.assign(new Error("file changed during observation"), {
        code: "FILE_CHANGED",
      });
    }
    const bytes = Buffer.alloc(opened.size);
    let offset = 0;
    while (offset < bytes.length) {
      const read = readSync(
        descriptor,
        bytes,
        offset,
        bytes.length - offset,
        offset,
      );
      if (read === 0) {
        throw Object.assign(new Error("short read"), { code: "SHORT_READ" });
      }
      offset += read;
    }
    return bytes;
  } finally {
    closeSync(descriptor);
  }
}

function statusDiagnostic(
  observedAt: string,
  code: string,
  message: string,
  evidence: Readonly<Record<string, string | number | boolean>>,
  references: readonly QueueStatusReference[],
  nextAction: string,
): QueueStatusDiagnostic {
  return { code, message, evidence, references, observedAt, nextAction };
}

function healthyDimension(observedAt: string): QueueStatusDimension {
  return { health: "healthy", observedAt, diagnostic: null };
}

function unavailableSummaryDimension(
  observedAt: string,
  code: string,
  subject: string,
  errorCode: string,
): QueueStatusDimension {
  return {
    health: "unavailable",
    observedAt,
    diagnostic: statusDiagnostic(
      observedAt,
      code,
      `${subject} could not be read from durable Queue state.`,
      { reason: "SQLite status query failed", errorCode },
      [{ kind: "database", id: "queue.sqlite3" }],
      "Stop external SQLite writers, verify Queue storage health, then retry 'omqueue status'.",
    ),
  };
}

function hostConfigurationDiskStatus(
  runtime: QueueStatusRuntime,
  observedAt: string,
): QueueStatus["hostConfiguration"]["disk"] {
  const file = runtime.loaded.roots.configFile;
  try {
    const disk = parseHostConfiguration(readBoundedStatusFile(file));
    const matchesLoaded =
      canonicalHostConfiguration(disk) ===
      canonicalHostConfiguration(runtime.loaded.configuration);
    if (matchesLoaded) {
      return {
        ...healthyDimension(observedAt),
        matchesLoaded: true,
        version: disk.configVersion,
      };
    }
    return {
      health: "degraded",
      observedAt,
      diagnostic: statusDiagnostic(
        observedAt,
        "HOST_CONFIGURATION_DRIFT",
        "Disk Host configuration differs from the configuration loaded by this daemon.",
        {
          file,
          loadedVersion: runtime.loaded.configuration.configVersion,
          diskVersion: disk.configVersion,
        },
        [{ kind: "host_configuration", id: file }],
        runtime.startupAdapter === undefined
          ? "Stop the foreground daemon and rerun 'omqueue daemon run' to load the disk Host configuration."
          : "Run 'omqueue startup restart' to restart the installed Queue daemon and load the disk Host configuration.",
      ),
      matchesLoaded: false,
      version: disk.configVersion,
    };
  } catch (error) {
    const invalid = error instanceof QueueDiagnosticError;
    const errorCode = invalid ? error.diagnostic.code : statusErrorCode(error);
    return {
      health: invalid ? "degraded" : "unavailable",
      observedAt,
      diagnostic: statusDiagnostic(
        observedAt,
        invalid
          ? "HOST_CONFIGURATION_DISK_INVALID"
          : "HOST_CONFIGURATION_DISK_UNAVAILABLE",
        invalid
          ? "Disk Host configuration is invalid and does not match the loaded configuration."
          : "Disk Host configuration could not be observed.",
        { file, errorCode },
        [{ kind: "host_configuration", id: file }],
        invalid
          ? runtime.startupAdapter === undefined
            ? "Correct the disk Host configuration, then stop the foreground daemon and rerun 'omqueue daemon run'."
            : "Correct the disk Host configuration, then run 'omqueue startup restart'."
          : `Make ${JSON.stringify(file)} readable as an owner-private regular file, then retry 'omqueue status'.`,
      ),
      matchesLoaded: null,
      version: null,
    };
  }
}

function schedulerStatus(
  runtime: QueueStatusRuntime,
  observedAt: string,
): QueueStatus["scheduler"] {
  if (runtime.queue.state === "recovering") {
    return {
      health: "recovering",
      observedAt,
      diagnostic: statusDiagnostic(
        observedAt,
        "QUEUE_RECOVERING",
        "Scheduler admission remains behind Startup recovery.",
        { retryAfterMs: runtime.queue.retryAfterMs ?? 1 },
        [{ kind: "daemon", id: runtime.identity.ownerId }],
        `Wait ${runtime.queue.retryAfterMs ?? 1} ms, then retry 'omqueue status'.`,
      ),
      heartbeatAt: null,
      intervalMs: SCHEDULER_INTERVAL_MS,
    };
  }
  if (
    runtime.scheduler.failureCode !== null ||
    runtime.scheduler.heartbeatAt === null ||
    runtime.scheduler.heartbeatMonotonicAt === null
  ) {
    return {
      health: "degraded",
      observedAt,
      diagnostic: statusDiagnostic(
        observedAt,
        "SCHEDULER_HEARTBEAT_UNAVAILABLE",
        "Scheduler did not complete its latest accounting heartbeat.",
        { failureCode: runtime.scheduler.failureCode ?? "NO_HEARTBEAT" },
        [{ kind: "daemon", id: runtime.identity.ownerId }],
        "Inspect Queue storage health, then restart the foreground daemon with 'omqueue daemon run' if the next status remains degraded.",
      ),
      heartbeatAt: runtime.scheduler.heartbeatAt,
      intervalMs: SCHEDULER_INTERVAL_MS,
    };
  }
  const monotonicNow = runtime.clock?.monotonicNow?.() ?? performance.now();
  const elapsedMs = Math.max(
    0,
    Math.floor(monotonicNow - runtime.scheduler.heartbeatMonotonicAt),
  );
  if (elapsedMs > SCHEDULER_STALE_AFTER_MS) {
    return {
      health: "degraded",
      observedAt,
      diagnostic: statusDiagnostic(
        observedAt,
        "SCHEDULER_HEARTBEAT_STALE",
        "Scheduler heartbeat is stale.",
        {
          heartbeatAt: runtime.scheduler.heartbeatAt,
          elapsedMs,
          staleAfterMs: SCHEDULER_STALE_AFTER_MS,
        },
        [{ kind: "daemon", id: runtime.identity.ownerId }],
        "Retry 'omqueue status'; if the heartbeat remains stale, stop the foreground daemon and rerun 'omqueue daemon run'.",
      ),
      heartbeatAt: runtime.scheduler.heartbeatAt,
      intervalMs: SCHEDULER_INTERVAL_MS,
    };
  }
  return {
    ...healthyDimension(observedAt),
    heartbeatAt: runtime.scheduler.heartbeatAt,
    intervalMs: SCHEDULER_INTERVAL_MS,
  };
}

function readQueueStatus(runtime: QueueStatusRuntime): QueueStatus {
  const observedAt = (runtime.clock?.now() ?? new Date()).toISOString();
  const summary = runtime.state.readStatusSummary();
  const recovery: QueueStatus["recovery"] =
    runtime.queue.state === "recovering"
      ? {
          health: "recovering",
          observedAt,
          diagnostic: statusDiagnostic(
            observedAt,
            "QUEUE_RECOVERING",
            "Queue Startup recovery is reconciling prior Attempts.",
            { retryAfterMs: runtime.queue.retryAfterMs ?? 1 },
            [{ kind: "daemon", id: runtime.identity.ownerId }],
            `Wait ${runtime.queue.retryAfterMs ?? 1} ms, then retry 'omqueue status'.`,
          ),
          phase: "reconciling_attempts",
          retryAfterMs: runtime.queue.retryAfterMs ?? 1,
        }
      : {
          ...healthyDimension(observedAt),
          phase: "complete",
          retryAfterMs: null,
        };

  const scheduler = schedulerStatus(runtime, observedAt);
  let storage: QueueStatus["storage"];
  try {
    const databaseSizeBytes = runtime.storageProbe(
      runtime.migration.databasePath,
    );
    const failedSummaryDimensions = [
      summary.durableRecords.available ? undefined : "durableRecords",
      summary.queueDepth.available ? undefined : "queueDepth",
      summary.deadLetters.available ? undefined : "deadLetters",
      summary.capacityUsage.available ? undefined : "capacity",
    ].filter((dimension): dimension is string => dimension !== undefined);
    storage =
      failedSummaryDimensions.length === 0
        ? {
            ...healthyDimension(observedAt),
            databaseSizeBytes,
          }
        : {
            health: "degraded",
            observedAt,
            diagnostic: statusDiagnostic(
              observedAt,
              "QUEUE_STORAGE_STATUS_DEGRADED",
              "Queue storage is available but one or more status queries failed.",
              {
                databaseSizeBytes,
                failedDimensions: failedSummaryDimensions.join(","),
              },
              [{ kind: "database", id: "queue.sqlite3" }],
              "Stop external SQLite writers, verify Queue storage health, then retry 'omqueue status'.",
            ),
            databaseSizeBytes,
          };
  } catch (error) {
    storage = {
      health: "unavailable",
      observedAt,
      diagnostic: statusDiagnostic(
        observedAt,
        "QUEUE_STORAGE_STATUS_UNAVAILABLE",
        "Queue database size could not be observed.",
        { errorCode: statusErrorCode(error) },
        [{ kind: "database", id: "queue.sqlite3" }],
        "Verify owner access and filesystem health for the Queue state root, then retry 'omqueue status'.",
      ),
      databaseSizeBytes: null,
    };
  }
  const migration: QueueStatus["migration"] = {
    ...healthyDimension(observedAt),
    schemaVersion: runtime.migration.schemaVersion,
    supportedSchemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
    migratedFrom: runtime.migration.migratedFrom ?? null,
    backupCreated: runtime.migration.backupPath !== undefined,
  };
  const disk = hostConfigurationDiskStatus(runtime, observedAt);
  const durableRecordsDimension = summary.durableRecords.available
    ? healthyDimension(observedAt)
    : unavailableSummaryDimension(
        observedAt,
        "QUEUE_DURABLE_RECORD_COUNTS_UNAVAILABLE",
        "Durable Queue record counts",
        summary.durableRecords.available
          ? "UNKNOWN"
          : summary.durableRecords.errorCode,
      );
  const durableRecords: QueueStatus["durableRecords"] = {
    ...durableRecordsDimension,
    counts: summary.durableRecords.available
      ? summary.durableRecords.value
      : null,
  };
  const nullDepth = {
    queued: null,
    running: null,
    retry_wait: null,
    succeeded: null,
    failed: null,
    cancel_requested: null,
    cancelled: null,
    unknown: null,
  } as const;
  const queueDepthDimension = summary.queueDepth.available
    ? healthyDimension(observedAt)
    : unavailableSummaryDimension(
        observedAt,
        "QUEUE_DEPTH_UNAVAILABLE",
        "Queue depth",
        summary.queueDepth.available ? "UNKNOWN" : summary.queueDepth.errorCode,
      );
  const queueDepth: QueueStatus["queueDepth"] = {
    ...queueDepthDimension,
    byState: summary.queueDepth.available
      ? summary.queueDepth.value
      : nullDepth,
  };
  const deadLetterDimension = summary.deadLetters.available
    ? healthyDimension(observedAt)
    : unavailableSummaryDimension(
        observedAt,
        "DEAD_LETTER_COUNT_UNAVAILABLE",
        "Dead Letter count",
        summary.deadLetters.available
          ? "UNKNOWN"
          : summary.deadLetters.errorCode,
      );
  const deadLetters: QueueStatus["deadLetters"] = {
    ...deadLetterDimension,
    count: summary.deadLetters.available ? summary.deadLetters.value : null,
  };

  let capacity: QueueStatus["capacity"];
  if (!summary.capacityUsage.available) {
    capacity = {
      ...unavailableSummaryDimension(
        observedAt,
        "DISPATCHER_CAPACITY_UNAVAILABLE",
        "Dispatcher capacity usage",
        summary.capacityUsage.errorCode,
      ),
      configured: runtime.loaded.configuration.dispatcher.capacity,
      activeAttempts: null,
      executionHolds: null,
      used: null,
      available: null,
      referencesTruncated: false,
    };
  } else {
    const usage = summary.capacityUsage.value;
    const configured = runtime.loaded.configuration.dispatcher.capacity;
    const used = usage.activeAttempts + usage.executionHolds;
    const references: QueueStatusReference[] = usage.references.map(
      (reference) =>
        reference.kind === "execution_hold"
          ? { kind: "job", id: reference.jobId }
          : { kind: "attempt", id: reference.attemptId },
    );
    const degraded = usage.executionHolds > 0 || used > configured;
    capacity = {
      ...(degraded
        ? {
            health: "degraded" as const,
            observedAt,
            diagnostic: statusDiagnostic(
              observedAt,
              usage.executionHolds > 0
                ? "EXECUTION_HOLDS_UNRESOLVED"
                : "DISPATCHER_CAPACITY_OVERCOMMITTED",
              usage.executionHolds > 0
                ? "Unresolved Execution holds consume Dispatcher capacity."
                : "Active capacity use exceeds the loaded Dispatcher capacity.",
              {
                configured,
                activeAttempts: usage.activeAttempts,
                executionHolds: usage.executionHolds,
                used,
                available: Math.max(0, configured - used),
                referencesTruncated: usage.referencesTruncated,
              },
              references,
              usage.executionHolds > 0
                ? "Inspect each referenced unknown Job and release its Execution hold only after late evidence or explicit duplicate-effect acknowledgement."
                : "Wait for active Attempts to finish or Execution holds to be released; the Dispatcher will not admit more work until usage is below capacity.",
            ),
          }
        : healthyDimension(observedAt)),
      configured,
      activeAttempts: usage.activeAttempts,
      executionHolds: usage.executionHolds,
      used,
      available: Math.max(0, configured - used),
      referencesTruncated: usage.referencesTruncated,
    };
  }

  const dimensions = [
    recovery,
    scheduler,
    storage,
    migration,
    disk,
    durableRecords,
    queueDepth,
    deadLetters,
    capacity,
  ];
  const overallHealth = dimensions.some(
    (dimension) => dimension.health === "unavailable",
  )
    ? "partial"
    : recovery.health === "recovering"
      ? "recovering"
      : dimensions.some((dimension) => dimension.health === "degraded")
        ? "degraded"
        : "healthy";

  return {
    overall: { health: overallHealth, observedAt },
    queue: { ...runtime.queue },
    recovery,
    protocol: { major: PROTOCOL_MAJOR },
    daemon: {
      version: DAEMON_VERSION,
      ownerId: runtime.identity.ownerId,
      pid: runtime.identity.pid,
      startedAt: runtime.identity.startedAt,
      processStartEvidence: runtime.identity.processStartEvidence,
    },
    scheduler,
    storage,
    migration,
    hostConfiguration: {
      version: runtime.loaded.configuration.configVersion,
      loadedAt: runtime.loaded.loadedAt,
      file: runtime.loaded.roots.configFile,
      disk,
    },
    socket: { path: runtime.socketPath, mode: "0600" },
    durableRecords,
    queueDepth,
    deadLetters,
    capacity,
  };
}

async function waitForTermination(
  server: Server,
  stopSignal?: AbortSignal,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const cleanUp = (): void => {
      process.off("SIGINT", stop);
      process.off("SIGTERM", stop);
      stopSignal?.removeEventListener("abort", stop);
      server.off("error", fail);
    };
    const stop = (): void => {
      cleanUp();
      resolve();
    };
    const fail = (error: Error): void => {
      cleanUp();
      reject(error);
    };
    process.once("SIGINT", stop);
    process.once("SIGTERM", stop);
    stopSignal?.addEventListener("abort", stop, { once: true });
    server.once("error", fail);
    if (stopSignal?.aborted) stop();
  });
}

export async function runForegroundDaemon(
  options: ForegroundDaemonOptions,
): Promise<void> {
  const roots = await prepareXdgRoots(options.env);
  const ownershipRoot = await prepareInstallationOwnershipRoot(roots);
  const identity = await currentDaemonIdentity();
  const ownership = await acquireOwnership(ownershipRoot, identity);
  const socketPath = join(roots.runtimeRoot, QUEUE_SOCKET_NAME);
  let listener: Awaited<ReturnType<typeof listenOnPrivateSocket>> | undefined;
  let definitionState: ReturnType<typeof openQueueState> | undefined;
  let scheduler: SchedulerRunner | undefined;
  let artifactCollector: IntervalRunner | undefined;
  let attemptRunner: AttemptRunner | undefined;
  let startupRemovalPauseTimer: NodeJS.Timeout | undefined;

  const cancelStartupRemoval = (): void => {
    if (startupRemovalPauseTimer !== undefined) {
      clearTimeout(startupRemovalPauseTimer);
      startupRemovalPauseTimer = undefined;
    }
    attemptRunner?.resumeAdmission();
  };
  const prepareStartupRemoval = (): void => {
    attemptRunner?.pauseAdmission();
    if (startupRemovalPauseTimer !== undefined) {
      clearTimeout(startupRemovalPauseTimer);
    }
    startupRemovalPauseTimer = setTimeout(
      cancelStartupRemoval,
      options.startupRemovalPauseMs ?? STARTUP_REMOVAL_ADMISSION_PAUSE_MS,
    );
    startupRemovalPauseTimer.unref();
  };

  try {
    const loaded = await loadHostConfigurationFromRoots(roots);
    const migration = (await (options.migrationGate ?? runQueueMigrationGate)(
      roots.stateRoot,
    )) as QueueMigrationGateResult | undefined;
    if (
      migration === undefined ||
      typeof migration.databasePath !== "string" ||
      migration.schemaVersion !== CURRENT_QUEUE_SCHEMA_VERSION
    ) {
      throw new QueueDiagnosticError({
        code: "QUEUE_DATABASE_OPEN_FAILED",
        message: "Queue migration did not return a usable database path.",
        evidence: {
          stateRoot: roots.stateRoot,
          migrationResultType:
            migration === undefined ? "undefined" : typeof migration,
        },
        nextAction:
          "Relaunch with the standard migration gate and verify the daemon integration.",
      });
    }
    const readinessContext = {
      hostConfiguration: loaded.configuration,
      hostConfigurationFile: loaded.roots.configFile,
    };
    definitionState = openQueueState(
      migration.databasePath,
      readinessContext,
      options.clock === undefined ? {} : { clock: options.clock },
    );
    await definitionState.reconcileInterruptedArtifactCollection();
    await ensureSocketAbsent(socketPath, ownership.previousOwner);
    const schedulerStatusTracker: SchedulerStatusTracker = {
      heartbeatAt: null,
      heartbeatMonotonicAt: null,
      failureCode: null,
    };
    const recoveryQueue: QueueStatusRuntime["queue"] = {
      state: "recovering",
      retryAfterMs: loaded.configuration.supervision.reconciliationWindowMs,
    };
    const startupAdapter = configuredStartupAdapter(options);
    const statusRuntime: QueueStatusRuntime = {
      loaded,
      identity,
      socketPath,
      migration,
      state: definitionState,
      scheduler: schedulerStatusTracker,
      ...(options.clock === undefined ? {} : { clock: options.clock }),
      storageProbe: options.statusStorageProbe ?? statusDatabaseSize,
      ...(startupAdapter === undefined ? {} : { startupAdapter }),
      queue: recoveryQueue,
    };
    const readStatus = (): QueueStatus => readQueueStatus(statusRuntime);
    const readCheck = async (): Promise<QueueCheckEvaluation> => {
      const { observeStartupIntegration } = await import("./startup.js");
      return await evaluateQueueCheck({
        loaded,
        socketPath,
        databasePath: migration.databasePath,
        state: statusRuntime.state,
        ...(startupAdapter === undefined ? {} : { startupAdapter }),
        readStatus,
        observeStartup: async () =>
          await observeStartupIntegration({
            env: options.env,
            ...(options.checkStartupPlatform === undefined
              ? {}
              : { platform: options.checkStartupPlatform }),
            ...(options.checkStartupService === undefined
              ? {}
              : { service: options.checkStartupService }),
            ...(options.checkStartupCommand === undefined
              ? {}
              : { command: options.checkStartupCommand }),
          }),
        ...(options.clock === undefined
          ? {}
          : { now: () => options.clock?.now() ?? new Date() }),
      });
    };
    listener = await listenOnPrivateSocket(
      socketPath,
      readStatus,
      readCheck,
      () => recoveryQueue,
      definitionState,
      prepareStartupRemoval,
      cancelStartupRemoval,
      () => scheduler?.requestAccounting(),
      () => attemptRunner?.wake(),
      options.clock,
    );
    const recoveryMonotonicNow = options.clock?.monotonicNow?.bind(
      options.clock,
    );
    await (options.recoverAttempts ?? recoverAttemptSupervisors)(
      definitionState,
      roots.stateRoot,
      loaded.configuration.supervision,
      {
        ...(recoveryMonotonicNow === undefined
          ? {}
          : { monotonicNow: recoveryMonotonicNow }),
        onProgress: (retryAfterMs) => {
          recoveryQueue.retryAfterMs = retryAfterMs;
        },
      },
    );
    await definitionState.collectExpiredArtifacts();
    artifactCollector = startArtifactCollector(
      definitionState,
      options.artifactCollectionIntervalMs ?? ARTIFACT_COLLECTION_INTERVAL_MS,
    );
    scheduler = startScheduler(
      definitionState,
      options.clock,
      schedulerStatusTracker,
      options.schedulerTick ?? ((state) => state.accountDueSchedules()),
    );
    recoveryQueue.state = "ready";
    delete recoveryQueue.retryAfterMs;
    attemptRunner = startAttemptRunner(
      definitionState,
      roots.stateRoot,
      commandIdentity(options.env),
      readinessContext,
      options.clock,
      options.attemptRunnerOptions,
    );
    options.onReady?.({ status: readStatus() });
    await waitForTermination(listener.server, options.stopSignal);
  } finally {
    if (startupRemovalPauseTimer !== undefined) {
      clearTimeout(startupRemovalPauseTimer);
    }
    attemptRunner?.stop();
    artifactCollector?.stop();
    scheduler?.stop();
    if (listener !== undefined) {
      await closePrivateSocketListener(listener);
      await unlink(socketPath).catch(() => undefined);
    }
    definitionState?.close();
    await releaseOwnership(ownership.lockPath, identity);
  }
}
