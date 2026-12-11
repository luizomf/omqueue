import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { lstat, readdir, unlink } from "node:fs/promises";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";
import {
  attemptCancellationAcknowledgementPath,
  attemptCancellationRequestPath,
  attemptControlAcknowledgementPath,
  attemptControlRequestPath,
  attemptExecutionTimeoutAcknowledgementPath,
  attemptExecutionTimeoutRequestPath,
  attemptSupervisorPath,
  claimAttemptRuntimeEvidence,
  COMMAND_PATH,
  ensureAttemptRuntimeDirectory,
  isSupervisorRecordFileName,
  isTerminalPacketFileName,
  observeAttemptSupervisorRecord,
  observedAttemptRuntimeEvidenceCanonicalName,
  observeTerminalAttemptPacket,
  publishAttemptCancellationControlRequest,
  publishAttemptControlRequest,
  publishAttemptExecutionTimeoutControlRequest,
  readAttemptCancellationControlAcknowledgement,
  readAttemptCancellationControlRequest,
  readAttemptControlAcknowledgement,
  readAttemptExecutionTimeoutControlAcknowledgement,
  readAttemptExecutionTimeoutControlRequest,
  quarantineClaimedAttemptRuntimeEvidence,
  removeAttemptTemporaryDirectory,
  restoreClaimedAttemptRuntimeEvidence,
  writeAttemptLaunch,
  type AttemptCommandIdentity,
  type AttemptSupervisorRecord,
} from "./attempt-protocol.js";
import {
  resolveDefinitionCommand,
  type DefinitionReadinessContext,
} from "./definition-readiness.js";
import type { HostConfiguration } from "./host-config.js";
import {
  captureHostBootIdentity,
  hostBootTransitionProvesProcessTermination,
  inspectProcessIdentity,
  isHostBootIdentity,
  type ProcessIdentity,
} from "./process-identity.js";
import type {
  ActiveAttemptLease,
  ClaimedAttempt,
  QueueClock,
  QueueState,
} from "./definition-store.js";

const SUPERVISOR_PATH = fileURLToPath(
  new URL("./attempt-supervisor.js", import.meta.url),
);
const POLL_INTERVAL_MS = 100;
// With no active Attempt and nothing to claim, poll slowly; submit and cancel
// requests call wake() so admission stays immediate.
const IDLE_POLL_INTERVAL_MS = 1_000;
const RUNTIME_DIRECTORY_RESCAN_MS = 1_000;

export interface AttemptRunner {
  /** Run the next tick now instead of waiting out an idle poll. */
  wake(): void;
  pauseAdmission(): void;
  resumeAdmission(): void;
  stop(): void;
}

export interface AttemptRunnerOptions {
  /** Narrow observer for bounded runtime-directory enumeration. */
  readonly onRuntimeDirectoryRead?: () => void;
  /** Narrow deterministic seam for the atomic claim boundary. */
  readonly afterClaim?: (attempt: ClaimedAttempt) => Promise<void>;
  /** Narrow observer for the one-read-per-tick supervisor-record invariant. */
  readonly onSupervisorRecordRead?: (path: string) => void;
  /** Narrow deterministic seam for replacement races after atomic evidence claim. */
  readonly afterRuntimeEvidenceClaim?: (
    canonicalPath: string,
    observationPath: string,
  ) => Promise<void>;
}

interface ObservedHeartbeat {
  readonly sequence: number;
  readonly observedAt: number;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function terminalPacketPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}.terminal.json`);
}

async function collectTerminalPackets(
  state: QueueState,
  stateRoot: string,
  runtimeDirectory: string,
  names: readonly string[],
  afterClaim?: (
    canonicalPath: string,
    observationPath: string,
  ) => Promise<void>,
): Promise<void> {
  for (const name of names) {
    const observedCanonicalName =
      observedAttemptRuntimeEvidenceCanonicalName(name);
    const canonicalName = isTerminalPacketFileName(name)
      ? name
      : observedCanonicalName !== undefined &&
          isTerminalPacketFileName(observedCanonicalName)
        ? observedCanonicalName
        : undefined;
    if (canonicalName === undefined) continue;
    const canonicalPath = join(runtimeDirectory, canonicalName);
    const existingObservation = canonicalName !== name;
    const observationPath = existingObservation
      ? join(runtimeDirectory, name)
      : await claimAttemptRuntimeEvidence(canonicalPath);
    if (observationPath === undefined) continue;
    if (!existingObservation)
      await afterClaim?.(canonicalPath, observationPath);

    const observation = await observeTerminalAttemptPacket(observationPath);
    if (observation.status === "unavailable") continue;
    if (observation.status === "permanently-invalid") {
      await quarantineClaimedAttemptRuntimeEvidence(observationPath);
      continue;
    }
    const packet = observation.record;
    const finalization = state.finalizeAttempt(packet);
    if (finalization === "retryable") {
      await restoreClaimedAttemptRuntimeEvidence(
        observationPath,
        canonicalPath,
      );
      continue;
    }
    if (finalization === "ignored") {
      await quarantineClaimedAttemptRuntimeEvidence(observationPath);
      continue;
    }
    // Terminal evidence proves the process group ended, so its TMPDIR goes
    // now. The supervisor normally removed it already; this covers older
    // supervisors, and a crash before the unlinks replays as already-finalized.
    await removeAttemptTemporaryDirectory(stateRoot, packet.attemptId);
    await Promise.all([
      unlink(observationPath).catch(() => undefined),
      unlink(attemptSupervisorPath(runtimeDirectory, packet.attemptId)).catch(
        () => undefined,
      ),
      unlink(
        attemptControlRequestPath(runtimeDirectory, packet.attemptId),
      ).catch(() => undefined),
      unlink(
        attemptControlAcknowledgementPath(runtimeDirectory, packet.attemptId),
      ).catch(() => undefined),
      unlink(
        attemptCancellationRequestPath(runtimeDirectory, packet.attemptId),
      ).catch(() => undefined),
      unlink(
        attemptCancellationAcknowledgementPath(
          runtimeDirectory,
          packet.attemptId,
        ),
      ).catch(() => undefined),
      unlink(
        attemptExecutionTimeoutRequestPath(runtimeDirectory, packet.attemptId),
      ).catch(() => undefined),
      unlink(
        attemptExecutionTimeoutAcknowledgementPath(
          runtimeDirectory,
          packet.attemptId,
        ),
      ).catch(() => undefined),
    ]);
  }
}

async function collectCancellationAcknowledgements(
  state: QueueState,
  runtimeDirectory: string,
): Promise<void> {
  for (const cancellation of state.listActiveCancellations?.() ?? []) {
    const acknowledgementPath = attemptCancellationAcknowledgementPath(
      runtimeDirectory,
      cancellation.attemptId,
    );
    const acknowledgement =
      await readAttemptCancellationControlAcknowledgement(acknowledgementPath);
    if (acknowledgement === undefined) continue;
    if (state.reconcileCancellationUnknown(acknowledgement)) {
      await Promise.all([
        unlink(acknowledgementPath).catch(() => undefined),
        unlink(
          attemptCancellationRequestPath(
            runtimeDirectory,
            cancellation.attemptId,
          ),
        ).catch(() => undefined),
      ]);
    }
  }
}

async function collectExecutionTimeoutAcknowledgements(
  state: QueueState,
  runtimeDirectory: string,
): Promise<void> {
  for (const timeout of state.listActiveExecutionTimeouts?.() ?? []) {
    if (timeout.status !== "requested") continue;
    const acknowledgementPath = attemptExecutionTimeoutAcknowledgementPath(
      runtimeDirectory,
      timeout.attemptId,
    );
    const acknowledgement =
      await readAttemptExecutionTimeoutControlAcknowledgement(
        acknowledgementPath,
      );
    if (acknowledgement === undefined) continue;
    if (state.reconcileExecutionTimeoutUnknown?.(acknowledgement)) {
      await Promise.all([
        unlink(acknowledgementPath).catch(() => undefined),
        unlink(
          attemptExecutionTimeoutRequestPath(
            runtimeDirectory,
            timeout.attemptId,
          ),
        ).catch(() => undefined),
      ]);
    }
  }
}

async function signalActiveCancellations(
  state: QueueState,
  runtimeDirectory: string,
  records: ReadonlyMap<string, AttemptSupervisorRecord>,
): Promise<void> {
  for (const cancellation of state.listActiveCancellations?.() ?? []) {
    const record = records.get(cancellation.attemptId);
    if (
      record === undefined ||
      record.jobId !== cancellation.jobId ||
      record.ownershipFence !== cancellation.ownershipFence ||
      !(await supervisorIsAlive(record))
    ) {
      continue;
    }
    const path = attemptCancellationRequestPath(
      runtimeDirectory,
      cancellation.attemptId,
    );
    const existing = await readAttemptCancellationControlRequest(path);
    if (existing?.requestId === cancellation.requestId) continue;
    await publishAttemptCancellationControlRequest(path, {
      formatVersion: 1,
      operation: "cancel",
      requestId: cancellation.requestId,
      attemptId: cancellation.attemptId,
      jobId: cancellation.jobId,
      ownershipFence: cancellation.ownershipFence,
      requestedAt: cancellation.requestedAt,
    });
  }
}

async function signalActiveExecutionTimeouts(
  state: QueueState,
  runtimeDirectory: string,
  records: ReadonlyMap<string, AttemptSupervisorRecord>,
): Promise<void> {
  for (const timeout of state.listActiveExecutionTimeouts?.() ?? []) {
    if (timeout.status !== "requested" || timeout.requestedAt === null)
      continue;
    const record = records.get(timeout.attemptId);
    if (
      record === undefined ||
      record.jobId !== timeout.jobId ||
      record.ownershipFence !== timeout.ownershipFence ||
      !(await supervisorIsAlive(record))
    ) {
      continue;
    }
    const path = attemptExecutionTimeoutRequestPath(
      runtimeDirectory,
      timeout.attemptId,
    );
    const existing = await readAttemptExecutionTimeoutControlRequest(path);
    if (existing?.requestId === timeout.requestId) continue;
    await publishAttemptExecutionTimeoutControlRequest(path, {
      formatVersion: 1,
      operation: "execution-timeout",
      requestId: timeout.requestId,
      attemptId: timeout.attemptId,
      jobId: timeout.jobId,
      ownershipFence: timeout.ownershipFence,
      timeoutMs: timeout.timeoutMs,
      requestedAt: timeout.requestedAt,
    });
  }
}

async function readSupervisorRecords(
  runtimeDirectory: string,
  names: readonly string[],
  activeAttempts: readonly ActiveAttemptLease[],
  onRead?: (path: string) => void,
  afterClaim?: (
    canonicalPath: string,
    observationPath: string,
  ) => Promise<void>,
): Promise<ReadonlyMap<string, AttemptSupervisorRecord>> {
  const records = new Map<string, AttemptSupervisorRecord>();
  const recordPaths = new Map<string, string>();
  const activeById = new Map(
    activeAttempts.map((attempt) => [attempt.attemptId, attempt]),
  );
  for (const name of names) {
    const observedCanonicalName =
      observedAttemptRuntimeEvidenceCanonicalName(name);
    const canonicalName = isSupervisorRecordFileName(name)
      ? name
      : observedCanonicalName !== undefined &&
          isSupervisorRecordFileName(observedCanonicalName)
        ? observedCanonicalName
        : undefined;
    if (canonicalName === undefined) continue;
    const canonicalPath = join(runtimeDirectory, canonicalName);
    const existingObservation = canonicalName !== name;
    const observationPath = existingObservation
      ? join(runtimeDirectory, name)
      : await claimAttemptRuntimeEvidence(canonicalPath);
    if (observationPath === undefined) continue;
    if (!existingObservation)
      await afterClaim?.(canonicalPath, observationPath);

    onRead?.(canonicalPath);
    const observation = await observeAttemptSupervisorRecord(observationPath);
    if (observation.status === "unavailable") continue;
    if (observation.status === "permanently-invalid") {
      await quarantineClaimedAttemptRuntimeEvidence(observationPath);
      continue;
    }
    const record = observation.record;
    const active = activeById.get(record.attemptId);
    if (
      active === undefined ||
      canonicalName !== `${record.attemptId}.supervisor.json` ||
      record.terminalPacketPath !==
        terminalPacketPath(runtimeDirectory, record.attemptId) ||
      !matchingSupervisor(active, record)
    ) {
      await quarantineClaimedAttemptRuntimeEvidence(observationPath);
      continue;
    }

    const previous = records.get(record.attemptId);
    if (
      previous !== undefined &&
      previous.heartbeatSequence >= record.heartbeatSequence
    ) {
      await unlink(observationPath).catch(() => undefined);
      continue;
    }
    const previousPath = recordPaths.get(record.attemptId);
    if (previousPath !== undefined) {
      await unlink(previousPath).catch(() => undefined);
    }
    records.set(record.attemptId, record);
    recordPaths.set(record.attemptId, observationPath);
  }
  for (const [attemptId, observationPath] of recordPaths) {
    await restoreClaimedAttemptRuntimeEvidence(
      observationPath,
      attemptSupervisorPath(runtimeDirectory, attemptId),
    );
  }
  return records;
}

function matchingSupervisor(
  attempt: ActiveAttemptLease,
  record: AttemptSupervisorRecord | undefined,
): record is AttemptSupervisorRecord {
  return (
    record !== undefined &&
    record.jobId === attempt.jobId &&
    record.ownershipFence === attempt.ownershipFence
  );
}

async function supervisorIsAlive(
  record: AttemptSupervisorRecord,
): Promise<boolean> {
  const identity: ProcessIdentity = {
    pid: record.supervisorPid,
    startEvidence: record.supervisorStartEvidence,
  };
  return (await inspectProcessIdentity(identity)).state === "alive";
}

interface PendingReconnect {
  readonly requestId: string;
  readonly attempt: ActiveAttemptLease;
  readonly identity: ProcessIdentity;
}

async function requestReconnect(
  runtimeDirectory: string,
  attempt: ActiveAttemptLease,
  record: AttemptSupervisorRecord,
): Promise<PendingReconnect> {
  const requestId = randomUUID();
  const acknowledgementPath = attemptControlAcknowledgementPath(
    runtimeDirectory,
    attempt.attemptId,
  );
  await unlink(acknowledgementPath).catch(() => undefined);
  await publishAttemptControlRequest(
    attemptControlRequestPath(runtimeDirectory, attempt.attemptId),
    {
      formatVersion: 1,
      operation: "reconnect",
      requestId,
      attemptId: attempt.attemptId,
      jobId: attempt.jobId,
      ownershipFence: attempt.ownershipFence,
    },
  );
  return {
    requestId,
    attempt,
    identity: {
      pid: record.supervisorPid,
      startEvidence: record.supervisorStartEvidence,
    },
  };
}

async function reconnectAcknowledged(
  runtimeDirectory: string,
  pending: PendingReconnect,
): Promise<boolean> {
  const acknowledgement = await readAttemptControlAcknowledgement(
    attemptControlAcknowledgementPath(
      runtimeDirectory,
      pending.attempt.attemptId,
    ),
  );
  if (
    acknowledgement === undefined ||
    acknowledgement.requestId !== pending.requestId ||
    acknowledgement.attemptId !== pending.attempt.attemptId ||
    acknowledgement.jobId !== pending.attempt.jobId ||
    acknowledgement.ownershipFence !== pending.attempt.ownershipFence ||
    acknowledgement.supervisorPid !== pending.identity.pid ||
    acknowledgement.supervisorStartEvidence !== pending.identity.startEvidence
  ) {
    return false;
  }
  return (await inspectProcessIdentity(pending.identity)).state === "alive";
}

export interface AttemptRecoveryOptions {
  readonly monotonicNow?: () => number;
  readonly wait?: (milliseconds: number) => Promise<void>;
  readonly onProgress?: (retryAfterMs: number) => void;
  readonly currentHostBootIdentity?: () => Promise<string>;
}

export async function recoverAttemptSupervisors(
  state: QueueState,
  stateRoot: string,
  supervision: HostConfiguration["supervision"],
  options: AttemptRecoveryOptions = {},
): Promise<void> {
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  const monotonicNow = options.monotonicNow ?? (() => performance.now());
  const wait = options.wait ?? delay;
  let currentHostBootIdentity: string | undefined;
  try {
    const observedHostBootIdentity = await (
      options.currentHostBootIdentity ?? captureHostBootIdentity
    )();
    if (isHostBootIdentity(observedHostBootIdentity)) {
      currentHostBootIdentity = observedHostBootIdentity;
    }
  } catch {
    // Missing host-boot evidence must preserve uncertain execution fencing.
  }
  const initialNames = await readdir(runtimeDirectory);
  await collectTerminalPackets(
    state,
    stateRoot,
    runtimeDirectory,
    initialNames,
  );
  await collectCancellationAcknowledgements(state, runtimeDirectory);
  await collectExecutionTimeoutAcknowledgements(state, runtimeDirectory);
  const deadline = monotonicNow() + supervision.reconciliationWindowMs;
  const pending = new Map<string, PendingReconnect>();
  const reconnected = new Set<string>();

  for (;;) {
    const names = await readdir(runtimeDirectory);
    await collectTerminalPackets(state, stateRoot, runtimeDirectory, names);
    await collectCancellationAcknowledgements(state, runtimeDirectory);
    await collectExecutionTimeoutAcknowledgements(state, runtimeDirectory);
    const active = state.listActiveAttemptLeases();
    if (active.length === 0) return;
    const currentActiveIds = new Set(
      active.map((attempt) => attempt.attemptId),
    );
    for (const attemptId of pending.keys()) {
      if (!currentActiveIds.has(attemptId)) pending.delete(attemptId);
    }
    for (const attemptId of reconnected) {
      if (!currentActiveIds.has(attemptId)) reconnected.delete(attemptId);
    }
    const activeIds = new Set(
      active
        .map((attempt) => attempt.attemptId)
        .filter((attemptId) => !reconnected.has(attemptId)),
    );

    const records = await readSupervisorRecords(
      runtimeDirectory,
      names,
      active,
    );
    for (const attempt of active) {
      if (reconnected.has(attempt.attemptId)) continue;
      const existing = pending.get(attempt.attemptId);
      if (existing !== undefined) {
        if (await reconnectAcknowledged(runtimeDirectory, existing)) {
          state.heartbeatAttemptLease(
            attempt.attemptId,
            attempt.ownershipFence,
          );
          pending.delete(attempt.attemptId);
          reconnected.add(attempt.attemptId);
          activeIds.delete(attempt.attemptId);
        }
        continue;
      }
      const record = records.get(attempt.attemptId);
      if (
        matchingSupervisor(attempt, record) &&
        record.hostBootIdentity !== undefined &&
        currentHostBootIdentity !== undefined &&
        hostBootTransitionProvesProcessTermination(
          record.hostBootIdentity,
          record.supervisorStartEvidence,
          currentHostBootIdentity,
        )
      ) {
        if (
          state.reconcileAttemptUnknown(
            attempt.attemptId,
            attempt.ownershipFence,
            "host_reboot",
          )
        ) {
          // The reboot proves the process tree ended; no Execution hold.
          await removeAttemptTemporaryDirectory(stateRoot, attempt.attemptId);
        }
        activeIds.delete(attempt.attemptId);
        continue;
      }
      if (
        matchingSupervisor(attempt, record) &&
        (await supervisorIsAlive(record))
      ) {
        pending.set(
          attempt.attemptId,
          await requestReconnect(runtimeDirectory, attempt, record),
        );
      }
    }

    if (activeIds.size === 0) return;
    const remaining = Math.max(0, Math.ceil(deadline - monotonicNow()));
    options.onProgress?.(remaining);
    if (remaining === 0) {
      await collectTerminalPackets(
        state,
        stateRoot,
        runtimeDirectory,
        await readdir(runtimeDirectory),
      );
      await collectCancellationAcknowledgements(state, runtimeDirectory);
      await collectExecutionTimeoutAcknowledgements(state, runtimeDirectory);
      const unresolved = state.listActiveAttemptLeases();
      for (const attempt of unresolved) {
        if (activeIds.has(attempt.attemptId)) {
          state.reconcileAttemptUnknown(
            attempt.attemptId,
            attempt.ownershipFence,
          );
        }
      }
      return;
    }
    await wait(Math.min(POLL_INTERVAL_MS, remaining));
  }
}

export function startAttemptRunner(
  state: QueueState,
  stateRoot: string,
  commandIdentity: AttemptCommandIdentity,
  readinessContext: DefinitionReadinessContext,
  clock?: QueueClock,
  options: AttemptRunnerOptions = {},
): AttemptRunner {
  let stopped = false;
  let admissionPaused = false;
  let ticking = false;
  const monotonicNow =
    clock?.monotonicNow?.bind(clock) ?? (() => performance.now());
  const observedHeartbeats = new Map<string, ObservedHeartbeat>();
  const pendingReconnects = new Map<string, PendingReconnect>();
  const reconciliationDeadlines = new Map<string, number>();
  const executionTimeoutDeadlines = new Map<string, number>();
  let runtimeDirectoryFingerprint: string | undefined;
  let runtimeDirectoryScannedAt = -Infinity;
  let runtimeEvidenceNames: string[] = [];

  const readRuntimeEvidenceNames = async (
    runtimeDirectory: string,
  ): Promise<readonly string[]> => {
    // Observe before enumerating so a concurrent publication invalidates the
    // next tick. The periodic scan also covers coarse filesystem timestamps.
    const metadata = await lstat(runtimeDirectory, { bigint: true });
    const fingerprint = `${metadata.dev}:${metadata.ino}:${metadata.mtimeNs}:${metadata.ctimeNs}`;
    const now = monotonicNow();
    if (
      fingerprint !== runtimeDirectoryFingerprint ||
      now - runtimeDirectoryScannedAt >= RUNTIME_DIRECTORY_RESCAN_MS
    ) {
      const names = await readdir(runtimeDirectory);
      runtimeEvidenceNames = names.filter((name) => {
        const canonicalName =
          observedAttemptRuntimeEvidenceCanonicalName(name) ?? name;
        return (
          isTerminalPacketFileName(canonicalName) ||
          isSupervisorRecordFileName(canonicalName)
        );
      });
      runtimeDirectoryFingerprint = fingerprint;
      runtimeDirectoryScannedAt = now;
      options.onRuntimeDirectoryRead?.();
    }
    return runtimeEvidenceNames;
  };

  const requestElapsedExecutionTimeouts = (): void => {
    const active = state.listActiveExecutionTimeouts?.() ?? [];
    const activeIds = new Set(active.map((timeout) => timeout.attemptId));
    for (const attemptId of executionTimeoutDeadlines.keys()) {
      if (!activeIds.has(attemptId))
        executionTimeoutDeadlines.delete(attemptId);
    }
    const monotonic = monotonicNow();
    const utcNow = (clock?.now() ?? new Date()).getTime();
    for (const timeout of active) {
      if (timeout.status === "requested") continue;
      const elapsedBeforeThisRunner = Math.max(
        0,
        utcNow - Date.parse(timeout.startedAt),
      );
      const deadline =
        executionTimeoutDeadlines.get(timeout.attemptId) ??
        monotonic + Math.max(0, timeout.timeoutMs - elapsedBeforeThisRunner);
      executionTimeoutDeadlines.set(timeout.attemptId, deadline);
      if (monotonic < deadline) continue;
      if (
        state.requestExecutionTimeout?.(
          timeout.attemptId,
          timeout.ownershipFence,
        )
      ) {
        executionTimeoutDeadlines.delete(timeout.attemptId);
      }
    }
  };

  const reconcileSupervisors = async (
    runtimeDirectory: string,
    records: ReadonlyMap<string, AttemptSupervisorRecord>,
    active: readonly ActiveAttemptLease[],
  ): Promise<void> => {
    const activeIds = new Set(active.map((attempt) => attempt.attemptId));
    for (const attemptId of observedHeartbeats.keys()) {
      if (activeIds.has(attemptId)) continue;
      observedHeartbeats.delete(attemptId);
      pendingReconnects.delete(attemptId);
      reconciliationDeadlines.delete(attemptId);
    }
    const now = monotonicNow();
    const supervision = readinessContext.hostConfiguration.supervision;
    for (const attempt of active) {
      const record = records.get(attempt.attemptId);
      const observed = observedHeartbeats.get(attempt.attemptId) ?? {
        sequence: 0,
        observedAt: now,
      };
      observedHeartbeats.set(attempt.attemptId, observed);

      if (
        matchingSupervisor(attempt, record) &&
        record.heartbeatSequence !== observed.sequence &&
        (await supervisorIsAlive(record))
      ) {
        state.heartbeatAttemptLease(attempt.attemptId, attempt.ownershipFence);
        observedHeartbeats.set(attempt.attemptId, {
          sequence: record.heartbeatSequence,
          observedAt: now,
        });
        pendingReconnects.delete(attempt.attemptId);
        reconciliationDeadlines.delete(attempt.attemptId);
        continue;
      }

      if (now - observed.observedAt < supervision.leaseStaleAfterMs) continue;
      const deadline =
        reconciliationDeadlines.get(attempt.attemptId) ??
        now + supervision.reconciliationWindowMs;
      reconciliationDeadlines.set(attempt.attemptId, deadline);
      const pending = pendingReconnects.get(attempt.attemptId);
      if (pending !== undefined) {
        if (await reconnectAcknowledged(runtimeDirectory, pending)) {
          state.heartbeatAttemptLease(
            attempt.attemptId,
            attempt.ownershipFence,
          );
          observedHeartbeats.set(attempt.attemptId, {
            sequence: record?.heartbeatSequence ?? observed.sequence,
            observedAt: now,
          });
          pendingReconnects.delete(attempt.attemptId);
          reconciliationDeadlines.delete(attempt.attemptId);
          continue;
        }
        if (now < deadline) continue;
        pendingReconnects.delete(attempt.attemptId);
      }
      if (
        now < deadline &&
        matchingSupervisor(attempt, record) &&
        (await supervisorIsAlive(record))
      ) {
        pendingReconnects.set(
          attempt.attemptId,
          await requestReconnect(runtimeDirectory, attempt, record),
        );
      }
      if (now >= deadline) {
        state.reconcileAttemptUnknown(
          attempt.attemptId,
          attempt.ownershipFence,
        );
        pendingReconnects.delete(attempt.attemptId);
        reconciliationDeadlines.delete(attempt.attemptId);
      }
    }
  };

  const launchOne = async (): Promise<boolean> => {
    const claimed = state.claimNextQueuedJob();
    if (claimed === undefined) return false;
    await options.afterClaim?.(claimed);
    if (typeof claimed.executionTimeoutMs === "number") {
      executionTimeoutDeadlines.set(
        claimed.attemptId,
        monotonicNow() + claimed.executionTimeoutMs,
      );
    }
    const resolution = resolveDefinitionCommand(
      claimed.command,
      readinessContext,
    );
    const { launchPath } = await writeAttemptLaunch(
      stateRoot,
      {
        ...claimed,
        command: resolution.resolved ? resolution.command : null,
        startFailureDiagnostic: resolution.resolved
          ? null
          : resolution.diagnostic,
      },
      commandIdentity,
    );
    await new Promise<void>((resolve, reject) => {
      const supervisor = spawn(
        process.execPath,
        [SUPERVISOR_PATH, launchPath],
        {
          detached: true,
          env: { PATH: COMMAND_PATH },
          stdio: "ignore",
        },
      );
      supervisor.once("error", reject);
      supervisor.once("spawn", () => {
        supervisor.unref();
        resolve();
      });
    });
    return true;
  };

  // Returns whether the runner had work: an active Attempt, a launch, or an
  // error (retry quickly). Idle ticks back off to IDLE_POLL_INTERVAL_MS.
  const tick = async (): Promise<boolean> => {
    if (stopped || ticking) return true;
    ticking = true;
    let busy = true;
    try {
      const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
      const names = await readRuntimeEvidenceNames(runtimeDirectory);
      await collectTerminalPackets(
        state,
        stateRoot,
        runtimeDirectory,
        names,
        options.afterRuntimeEvidenceClaim,
      );
      await collectCancellationAcknowledgements(state, runtimeDirectory);
      await collectExecutionTimeoutAcknowledgements(state, runtimeDirectory);
      const active = state.listActiveAttemptLeases();
      const records = await readSupervisorRecords(
        runtimeDirectory,
        names,
        active,
        options.onSupervisorRecordRead,
        options.afterRuntimeEvidenceClaim,
      );
      await reconcileSupervisors(runtimeDirectory, records, active);
      requestElapsedExecutionTimeouts();
      await signalActiveCancellations(state, runtimeDirectory, records);
      await signalActiveExecutionTimeouts(state, runtimeDirectory, records);
      const launched = !stopped && !admissionPaused && (await launchOne());
      busy = launched || active.length > 0;
    } catch {
      // A claimed Job remains running and fenced. A later tick or daemon
      // restart retries evidence collection without launching it again.
    } finally {
      ticking = false;
    }
    return busy;
  };

  let timer: NodeJS.Timeout | undefined;
  let wakeRequested = false;
  const schedule = (delayMs: number): void => {
    if (stopped) return;
    clearTimeout(timer);
    timer = setTimeout(() => {
      void tick().then((busy) =>
        schedule(
          wakeRequested ? 0 : busy ? POLL_INTERVAL_MS : IDLE_POLL_INTERVAL_MS,
        ),
      );
      wakeRequested = false;
    }, delayMs);
    timer.unref();
  };
  schedule(0);

  const wake = (): void => {
    // A tick in flight may already have read state before this request.
    if (ticking) wakeRequested = true;
    else schedule(0);
  };

  return {
    wake,
    pauseAdmission(): void {
      admissionPaused = true;
    },
    resumeAdmission(): void {
      admissionPaused = false;
      wake();
    },
    stop(): void {
      stopped = true;
      clearTimeout(timer);
    },
  };
}
