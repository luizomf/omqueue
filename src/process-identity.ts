import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import { performance } from "node:perf_hooks";

const PROCESS_GROUP_POLL_INTERVAL_MS = 50;
const PROCESS_GROUP_AUTHORITATIVE_INSPECTION_INTERVAL_MS = 1_000;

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
let darwinBootIdentity: Promise<string> | undefined;

async function readLinuxBootId(): Promise<string> {
  linuxBootId ??= readFile("/proc/sys/kernel/random/boot_id", "utf8").then(
    (value) => value.trim(),
  );
  return linuxBootId;
}

export function parseDarwinBootIdentity(value: unknown): string | undefined {
  if (typeof value !== "string" || value.length > 1152) return undefined;
  const match =
    /^([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\n\{\s*sec\s*=\s*(\d+)\s*,\s*usec\s*=\s*(\d+)\s*\}\s+((?:Sun|Mon|Tue|Wed|Thu|Fri|Sat)\s+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(?:[1-9]|[12]\d|3[01])\s+(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d\s+\d{4})$/u.exec(
      value,
    );
  if (
    match?.[1] === undefined ||
    match[2] === undefined ||
    match[3] === undefined ||
    match[4] === undefined
  ) {
    return undefined;
  }
  const identity = `darwin:${match[1].toLowerCase()}:${match[2]}:${match[3]}`;
  const renderedBootAt = darwinProcessStartMilliseconds(
    `darwin:${match[4].trim().split(/\s+/u).join(" ")}`,
  );
  const bootAt = darwinBootMilliseconds(identity);
  return isHostBootIdentity(identity) &&
    renderedBootAt !== undefined &&
    bootAt !== undefined &&
    renderedBootAt === Math.floor(bootAt / 1_000) * 1_000
    ? identity
    : undefined;
}

async function queryDarwinSysctl(name: string): Promise<string> {
  return await new Promise<string>((resolve, reject) => {
    const child = spawn("/usr/sbin/sysctl", ["-n", name], {
      detached: true,
      env: {
        LC_ALL: "C",
        TZ: "UTC0",
        PATH: "/usr/bin:/bin:/usr/sbin:/sbin",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let exceeded = false;
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    const append = (current: string, chunk: string): string => {
      if (current.length + chunk.length > 1024) {
        exceeded = true;
        child.kill("SIGKILL");
        return current;
      }
      return current + chunk;
    };
    child.stdout.on(
      "data",
      (chunk: string) => (stdout = append(stdout, chunk)),
    );
    child.stderr.on(
      "data",
      (chunk: string) => (stderr = append(stderr, chunk)),
    );
    child.once("error", reject);
    child.once("close", (code) => {
      if (code === 0 && !exceeded) resolve(stdout.trim());
      else
        reject(
          new Error(
            `macOS boot identity is unavailable (${code ?? "signal"}): ${stderr.trim()}`,
          ),
        );
    });
  });
}

async function queryDarwinBootIdentity(): Promise<string> {
  const [bootSessionUuid, bootTime] = await Promise.all([
    queryDarwinSysctl("kern.bootsessionuuid"),
    queryDarwinSysctl("kern.boottime"),
  ]);
  const identity = parseDarwinBootIdentity(`${bootSessionUuid}\n${bootTime}`);
  if (identity === undefined)
    throw new Error("macOS boot identity is malformed");
  return identity;
}

async function readDarwinBootIdentity(): Promise<string> {
  darwinBootIdentity ??= queryDarwinBootIdentity();
  return darwinBootIdentity;
}

export function isHostBootIdentity(value: unknown): value is string {
  if (typeof value !== "string" || value.length > 512) return false;
  if (
    /^linux:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u.test(
      value,
    )
  ) {
    return true;
  }
  const darwin =
    /^darwin:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:([1-9]\d*):(\d{1,6})$/u.exec(
      value,
    );
  return darwin !== null && Number(darwin[2]) <= 999_999;
}

function darwinProcessStartMilliseconds(
  processStartEvidence: string,
): number | undefined {
  const match =
    /^darwin:(Sun|Mon|Tue|Wed|Thu|Fri|Sat) (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) ([1-9]|[12]\d|3[01]) ((?:[01]\d|2[0-3])):([0-5]\d):([0-5]\d) (\d{4})$/u.exec(
      processStartEvidence,
    );
  if (match === null) return undefined;
  const month = [
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
  ].indexOf(match[2] ?? "");
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  const year = Number(match[7]);
  const milliseconds = Date.UTC(year, month, day, hour, minute, second);
  const date = new Date(milliseconds);
  return Number.isFinite(milliseconds) &&
    date.getUTCFullYear() === year &&
    date.getUTCMonth() === month &&
    date.getUTCDate() === day &&
    date.getUTCHours() === hour &&
    date.getUTCMinutes() === minute &&
    date.getUTCSeconds() === second &&
    ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][date.getUTCDay()] ===
      match[1]
    ? milliseconds
    : undefined;
}

function darwinBootMilliseconds(hostBootIdentity: string): number | undefined {
  const match =
    /^darwin:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:([1-9]\d*):(\d{1,6})$/u.exec(
      hostBootIdentity,
    );
  if (match?.[1] === undefined || match[2] === undefined) return undefined;
  const seconds = Number(match[1]);
  const microseconds = Number(match[2]);
  const milliseconds = seconds * 1_000 + microseconds / 1_000;
  return Number.isSafeInteger(seconds) && Number.isFinite(milliseconds)
    ? milliseconds
    : undefined;
}

export function hostBootIdentityMatchesProcessStartEvidence(
  hostBootIdentity: unknown,
  processStartEvidence: unknown,
): boolean {
  if (
    !isHostBootIdentity(hostBootIdentity) ||
    typeof processStartEvidence !== "string" ||
    processStartEvidence.length > 512
  ) {
    return false;
  }
  if (hostBootIdentity.startsWith("linux:")) {
    const linux =
      /^(linux:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}):([1-9]\d{0,19})$/u.exec(
        processStartEvidence,
      );
    return linux?.[1] === hostBootIdentity;
  }
  const processStartedAt = darwinProcessStartMilliseconds(processStartEvidence);
  const bootStartedAt = darwinBootMilliseconds(hostBootIdentity);
  return (
    processStartedAt !== undefined &&
    bootStartedAt !== undefined &&
    processStartedAt >= bootStartedAt
  );
}

export function hostBootTransitionProvesProcessTermination(
  recordedHostBootIdentity: unknown,
  processStartEvidence: unknown,
  currentHostBootIdentity: unknown,
): boolean {
  if (
    !isHostBootIdentity(recordedHostBootIdentity) ||
    !isHostBootIdentity(currentHostBootIdentity) ||
    recordedHostBootIdentity === currentHostBootIdentity ||
    recordedHostBootIdentity.split(":", 1)[0] !==
      currentHostBootIdentity.split(":", 1)[0] ||
    !hostBootIdentityMatchesProcessStartEvidence(
      recordedHostBootIdentity,
      processStartEvidence,
    )
  ) {
    return false;
  }
  if (recordedHostBootIdentity.startsWith("linux:")) return true;
  const recordedBootSession = recordedHostBootIdentity.split(":")[1];
  const currentBootSession = currentHostBootIdentity.split(":")[1];
  if (
    recordedBootSession === undefined ||
    currentBootSession === undefined ||
    recordedBootSession === currentBootSession
  ) {
    return false;
  }
  const processStartedAt = darwinProcessStartMilliseconds(
    processStartEvidence as string,
  );
  const currentBootStartedAt = darwinBootMilliseconds(currentHostBootIdentity);
  return (
    processStartedAt !== undefined &&
    currentBootStartedAt !== undefined &&
    processStartedAt < currentBootStartedAt
  );
}

export async function captureHostBootIdentity(): Promise<string> {
  const identity =
    process.platform === "linux"
      ? `linux:${await readLinuxBootId()}`
      : process.platform === "darwin"
        ? await readDarwinBootIdentity()
        : undefined;
  if (identity === undefined) {
    throw new Error(`unsupported platform ${process.platform}`);
  }
  if (!isHostBootIdentity(identity)) {
    throw new Error("Host boot identity is malformed");
  }
  return identity;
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
