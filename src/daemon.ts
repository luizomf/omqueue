import { randomUUID } from "node:crypto";
import { homedir, userInfo } from "node:os";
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
import {
  recoverAttemptSupervisors,
  startAttemptRunner,
  type AttemptRunner,
  type AttemptRunnerOptions,
} from "./attempt-runner.js";
import { QueueDiagnosticError } from "./diagnostic.js";
import {
  loadHostConfigurationFromRoots,
  prepareInstallationOwnershipRoot,
  prepareXdgRoots,
  type LoadedHostConfiguration,
} from "./host-config.js";
import {
  createQueueProtocolServer,
  PROTOCOL_MAJOR,
  QUEUE_SOCKET_NAME,
  type QueueStatus,
} from "./protocol.js";
import { captureProcessIdentity } from "./process-identity.js";
import {
  runQueueMigrationGate,
  type QueueMigrationGateResult,
} from "./sqlite-state.js";
import {
  openQueueState,
  type QueueClock,
  type QueueState,
} from "./definition-store.js";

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
  readonly stopSignal?: AbortSignal;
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

interface SchedulerRunner {
  stop(): void;
}

function startArtifactCollector(
  state: QueueState,
  intervalMs: number,
): SchedulerRunner {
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
  onError: (error: Error) => void,
): SchedulerRunner {
  state.accountDueSchedules();
  const timer = setInterval(() => {
    try {
      state.accountDueSchedules();
    } catch (error) {
      onError(error instanceof Error ? error : new Error(String(error)));
    }
  }, 1_000);
  return { stop: () => clearInterval(timer) };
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
  status: QueueStatus,
  definitionState: QueueState,
  clock?: QueueClock,
): Promise<PrivateSocketListener> {
  const server = createQueueProtocolServer(
    status,
    definitionState,
    clock === undefined ? {} : { clock },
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

function makeStatus(
  loaded: LoadedHostConfiguration,
  identity: DaemonIdentity,
  socketPath: string,
): QueueStatus {
  return {
    queue: { state: "recovering" },
    protocol: { major: PROTOCOL_MAJOR },
    daemon: {
      version: DAEMON_VERSION,
      ownerId: identity.ownerId,
      pid: identity.pid,
      startedAt: identity.startedAt,
      processStartEvidence: identity.processStartEvidence,
    },
    hostConfiguration: {
      version: loaded.configuration.configVersion,
      loadedAt: loaded.loadedAt,
      file: loaded.roots.configFile,
    },
    socket: { path: socketPath, mode: "0600" },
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
  let artifactCollector: SchedulerRunner | undefined;
  let attemptRunner: AttemptRunner | undefined;

  try {
    const loaded = await loadHostConfigurationFromRoots(roots);
    const migration = (await (options.migrationGate ?? runQueueMigrationGate)(
      roots.stateRoot,
    )) as QueueMigrationGateResult | undefined;
    if (migration === undefined || typeof migration.databasePath !== "string") {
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
    const status = makeStatus(loaded, identity, socketPath);
    listener = await listenOnPrivateSocket(
      socketPath,
      status,
      definitionState,
      options.clock,
    );
    const recoveryQueue = status.queue as {
      state: "ready" | "recovering";
      retryAfterMs?: number;
    };
    recoveryQueue.retryAfterMs =
      loaded.configuration.supervision.reconciliationWindowMs;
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
    scheduler = startScheduler(definitionState, (error) => {
      listener?.server.emit("error", error);
    });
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
    options.onReady?.({ status });
    await waitForTermination(listener.server, options.stopSignal);
  } finally {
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
