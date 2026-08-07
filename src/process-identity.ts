import { spawn } from "node:child_process";
import { channel } from "node:diagnostics_channel";
import { readFile } from "node:fs/promises";
import { performance } from "node:perf_hooks";

const PROCESS_GROUP_POLL_INTERVAL_MS = 50;
const PROCESS_GROUP_AUTHORITATIVE_INSPECTION_INTERVAL_MS = 1_000;
const processGroupInspectionChannel = channel(
  "omqueue.process-group.authoritative-inspection",
);

export interface ProcessIdentity {
  readonly pid: number;
  readonly startEvidence: string;
}

export interface ProcessSnapshot extends ProcessIdentity {
  readonly processGroupId: number;
  readonly state: string;
}

export type ProcessIdentityInspection =
  | { readonly state: "alive"; readonly snapshot: ProcessSnapshot }
  | { readonly state: "dead" }
  | { readonly state: "reused"; readonly snapshot: ProcessSnapshot }
  | { readonly state: "unverified" };

export interface ExclusiveProcessGroup {
  readonly processGroupId: number;
}

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

function positiveInteger(value: string, description: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`Invalid ${description}`);
  }
  return parsed;
}

function linuxStatFields(stat: string): readonly string[] {
  const commandEnd = stat.lastIndexOf(")");
  if (commandEnd < 0) throw new Error("Linux process stat is malformed");
  return stat
    .slice(commandEnd + 2)
    .trim()
    .split(/\s+/u);
}

let linuxBootId: Promise<string> | undefined;

async function readLinuxBootId(): Promise<string> {
  linuxBootId ??= readFile("/proc/sys/kernel/random/boot_id", "utf8").then(
    (value) => value.trim(),
  );
  return linuxBootId;
}

async function readLinuxProcessSnapshot(pid: number): Promise<ProcessSnapshot> {
  const [stat, bootId] = await Promise.all([
    readFile(`/proc/${pid}/stat`, "utf8"),
    readLinuxBootId(),
  ]);
  const fields = linuxStatFields(stat);
  const state = fields[0];
  const processGroup = fields[2];
  const startTicks = fields[19];
  if (
    state === undefined ||
    state.length === 0 ||
    processGroup === undefined ||
    startTicks === undefined
  ) {
    throw new Error("Linux process identity is unavailable");
  }
  return {
    pid,
    processGroupId: positiveInteger(processGroup, "Linux process group"),
    state,
    startEvidence: `linux:${bootId}:${startTicks}`,
  };
}

async function runPs(arguments_: readonly string[]): Promise<string> {
  return await new Promise<string>((resolve, reject) => {
    const child = spawn("/bin/ps", arguments_, {
      detached: true,
      env: { LC_ALL: "C", TZ: "UTC0", PATH: "/usr/bin:/bin" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => (stdout += chunk));
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => {
      if (code === 0) {
        resolve(stdout);
      } else {
        reject(
          new Error(
            `ps could not inspect process state (${code ?? "signal"}): ${stderr.trim()}`,
          ),
        );
      }
    });
  });
}

async function readDarwinProcessSnapshot(
  pid: number,
): Promise<ProcessSnapshot> {
  const output = (
    await runPs(["-o", "pid=,pgid=,state=,lstart=", "-p", String(pid)])
  ).trim();
  const fields = output.split(/\s+/u);
  const observedPid = fields[0];
  const processGroup = fields[1];
  const state = fields[2];
  const start = fields.slice(3).join(" ");
  if (
    fields.length !== 8 ||
    observedPid === undefined ||
    processGroup === undefined ||
    state === undefined ||
    state.length === 0 ||
    start.length === 0
  ) {
    throw new Error("macOS process identity is unavailable");
  }
  const parsedPid = positiveInteger(observedPid, "macOS process PID");
  if (parsedPid !== pid) throw new Error("macOS process PID changed");
  return {
    pid,
    processGroupId: positiveInteger(processGroup, "macOS process group"),
    state,
    startEvidence: `darwin:${start}`,
  };
}

async function readProcessSnapshot(pid: number): Promise<ProcessSnapshot> {
  if (!Number.isSafeInteger(pid) || pid <= 0) {
    throw new Error("Process PID must be a positive safe integer");
  }
  if (process.platform === "linux") return readLinuxProcessSnapshot(pid);
  if (process.platform === "darwin") return readDarwinProcessSnapshot(pid);
  throw new Error(`unsupported platform ${process.platform}`);
}

export async function captureProcessIdentity(
  pid: number,
): Promise<ProcessIdentity> {
  const snapshot = await readProcessSnapshot(pid);
  return { pid: snapshot.pid, startEvidence: snapshot.startEvidence };
}

export async function inspectProcessIdentity(
  identity: ProcessIdentity,
): Promise<ProcessIdentityInspection> {
  try {
    const snapshot = await readProcessSnapshot(identity.pid);
    return snapshot.startEvidence === identity.startEvidence
      ? { state: "alive", snapshot }
      : { state: "reused", snapshot };
  } catch {
    try {
      process.kill(identity.pid, 0);
      return { state: "unverified" };
    } catch (error) {
      return isNodeError(error) && error.code === "ESRCH"
        ? { state: "dead" }
        : { state: "unverified" };
    }
  }
}

async function listProcessGroupCandidates(
  processGroupId: number,
): Promise<readonly number[]> {
  processGroupInspectionChannel.publish({ processGroupId });
  const output = await runPs(["-axo", "pid=,pgid=,state="]);
  const candidates: number[] = [];
  for (const line of output.split("\n")) {
    const fields = line.trim().split(/\s+/u);
    if (fields.length !== 3) continue;
    const [pidText, groupText, state] = fields;
    if (pidText === undefined || groupText === undefined || state === undefined)
      continue;
    const pid = Number(pidText);
    const group = Number(groupText);
    if (
      Number.isSafeInteger(pid) &&
      pid > 0 &&
      group === processGroupId &&
      !state.startsWith("Z")
    ) {
      candidates.push(pid);
    }
  }
  return candidates;
}

async function hasVerifiedLiveGroupMember(
  group: ExclusiveProcessGroup,
): Promise<boolean> {
  const candidates = await listProcessGroupCandidates(group.processGroupId);
  for (const pid of candidates) {
    let identity: ProcessIdentity;
    try {
      identity = await captureProcessIdentity(pid);
    } catch {
      try {
        process.kill(pid, 0);
      } catch (error) {
        if (isNodeError(error) && error.code === "ESRCH") continue;
      }
      throw new Error("Attempt process identity could not be verified");
    }
    const inspection = await inspectProcessIdentity(identity);
    if (inspection.state === "dead" || inspection.state === "reused") continue;
    if (inspection.state === "unverified") {
      throw new Error("Attempt process identity could not be verified");
    }
    if (
      inspection.snapshot.processGroupId === group.processGroupId &&
      !inspection.snapshot.state.startsWith("Z")
    ) {
      return true;
    }
  }
  // A member observed in the group may have forked immediately before exiting.
  // Require a later empty snapshot before declaring the Runner tree complete.
  return candidates.length > 0;
}

export function captureExclusiveProcessGroup(
  processGroupId: number,
): ExclusiveProcessGroup {
  if (!Number.isSafeInteger(processGroupId) || processGroupId <= 0) {
    throw new Error("Attempt process group must be a positive integer");
  }
  return { processGroupId };
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

type CheapProcessGroupObservation = "present" | "absent" | "unverified";

function observeProcessGroupCheaply(
  group: ExclusiveProcessGroup,
): CheapProcessGroupObservation {
  try {
    process.kill(-group.processGroupId, 0);
    return "present";
  } catch (error) {
    if (isNodeError(error) && error.code === "ESRCH") return "absent";
    return "unverified";
  }
}

interface AuthoritativeProcessGroupEmptyWait {
  readonly requiredEmptyObservations: 1 | 2;
  readonly deadline?: number;
  readonly authoritativeLiveObservedAt?: number;
}

async function waitForAuthoritativeProcessGroupEmpty(
  group: ExclusiveProcessGroup,
  options: AuthoritativeProcessGroupEmptyWait,
): Promise<boolean> {
  const { requiredEmptyObservations, deadline, authoritativeLiveObservedAt } =
    options;
  let emptyObservations = 0;
  let inspectionAllowedAt = authoritativeLiveObservedAt ?? performance.now();
  let periodicInspectionAt =
    authoritativeLiveObservedAt === undefined
      ? inspectionAllowedAt
      : authoritativeLiveObservedAt +
        PROCESS_GROUP_AUTHORITATIVE_INSPECTION_INTERVAL_MS;

  for (;;) {
    const now = performance.now();
    if (deadline !== undefined && now >= deadline) return false;

    const cheapObservation = observeProcessGroupCheaply(group);
    const inspectionDue =
      now >= periodicInspectionAt ||
      (cheapObservation === "absent" && now >= inspectionAllowedAt);
    if (inspectionDue) {
      if (await hasVerifiedLiveGroupMember(group)) {
        emptyObservations = 0;
        const inspectedAt = performance.now();
        inspectionAllowedAt = inspectedAt + PROCESS_GROUP_POLL_INTERVAL_MS;
        periodicInspectionAt =
          inspectedAt + PROCESS_GROUP_AUTHORITATIVE_INSPECTION_INTERVAL_MS;
      } else {
        emptyObservations += 1;
        if (emptyObservations >= requiredEmptyObservations) return true;
        const inspectedAt = performance.now();
        inspectionAllowedAt = inspectedAt + PROCESS_GROUP_POLL_INTERVAL_MS;
        periodicInspectionAt = inspectionAllowedAt;
      }
      continue;
    }

    const remaining =
      deadline === undefined
        ? PROCESS_GROUP_POLL_INTERVAL_MS
        : Math.min(PROCESS_GROUP_POLL_INTERVAL_MS, deadline - now);
    await delay(Math.max(0, remaining));
  }
}

type VerifiedProcessGroupSignal =
  "delivered" | "authoritatively-empty" | "disappeared-before-signal";

async function signalVerifiedProcessGroup(
  group: ExclusiveProcessGroup,
  signal: "SIGTERM" | "SIGKILL",
): Promise<VerifiedProcessGroupSignal> {
  if (!(await hasVerifiedLiveGroupMember(group))) {
    return "authoritatively-empty";
  }
  try {
    // The command is the leader of a detached Runner-only process group, so
    // one group-scoped signal reaches every current non-escaped member without
    // a verify-then-signal operation on individually reusable PIDs.
    process.kill(-group.processGroupId, signal);
    return "delivered";
  } catch (error) {
    if (!isNodeError(error) || error.code !== "ESRCH") throw error;
    return "disappeared-before-signal";
  }
}

export interface ProcessGroupCancellationResult {
  readonly status: "late" | "terminated";
}

export class ProcessGroupTerminationUnconfirmedError extends Error {
  readonly signalDelivered: boolean;

  constructor(signalDelivered: boolean, options?: ErrorOptions) {
    super("Attempt process-group termination could not be confirmed", options);
    this.name = "ProcessGroupTerminationUnconfirmedError";
    this.signalDelivered = signalDelivered;
  }
}

export async function cancelExclusiveProcessGroup(
  group: ExclusiveProcessGroup,
  graceMilliseconds: number,
  onGracefulSignalDelivered?: () => void,
): Promise<ProcessGroupCancellationResult> {
  if (!Number.isSafeInteger(graceMilliseconds) || graceMilliseconds <= 0) {
    throw new Error("Attempt termination grace must be a positive integer");
  }
  let signalDelivered = false;
  try {
    const gracefulSignal = await signalVerifiedProcessGroup(group, "SIGTERM");
    if (gracefulSignal !== "delivered") {
      return { status: "late" };
    }
    signalDelivered = true;
    onGracefulSignalDelivered?.();
    const gracefulSignalAt = performance.now();
    const forceAt = gracefulSignalAt + graceMilliseconds;
    if (
      await waitForAuthoritativeProcessGroupEmpty(group, {
        requiredEmptyObservations: 1,
        deadline: forceAt,
        authoritativeLiveObservedAt: gracefulSignalAt,
      })
    ) {
      return { status: "terminated" };
    }

    const forcedSignal = await signalVerifiedProcessGroup(group, "SIGKILL");
    if (forcedSignal === "authoritatively-empty") {
      return { status: "terminated" };
    }
    const forcedSignalAt = performance.now();
    await waitForAuthoritativeProcessGroupEmpty(group, {
      requiredEmptyObservations: 1,
      authoritativeLiveObservedAt: forcedSignalAt,
    });
    return { status: "terminated" };
  } catch (error) {
    throw new ProcessGroupTerminationUnconfirmedError(signalDelivered, {
      cause: error,
    });
  }
}

export async function terminateExclusiveProcessGroup(
  group: ExclusiveProcessGroup,
  graceMilliseconds: number,
): Promise<void> {
  await cancelExclusiveProcessGroup(group, graceMilliseconds);
}

export async function waitForExclusiveProcessGroupCompletion(
  group: ExclusiveProcessGroup,
): Promise<void> {
  // Cheap positive liveness can only defer another authoritative inspection.
  // Completion still requires the same two later authoritative empty
  // observations, so a candidate that forks immediately before exit cannot
  // authorize completion by disappearing from one process-table snapshot.
  await waitForAuthoritativeProcessGroupEmpty(group, {
    requiredEmptyObservations: 2,
  });
}
