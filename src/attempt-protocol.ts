import { randomUUID } from "node:crypto";
import { chmod, mkdir, open, readFile, rename } from "node:fs/promises";
import { dirname, join } from "node:path";
import { canonicalJson } from "./canonical-json.js";
import type { DefinitionCommand } from "./definition.js";
import {
  prepareOutputArtifactPaths,
  type AttemptOutputArtifactIds,
  type AttemptOutputArtifactPaths,
  type TerminalAttemptOutput,
} from "./output.js";

export const COMMAND_PATH =
  "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
export const ATTEMPT_RUNTIME_DIRECTORY_NAME = "attempts";
const LAUNCH_FILE_SUFFIX = ".launch.json";
const TERMINAL_FILE_SUFFIX = ".terminal.json";

export type AttemptOutcomeCode =
  | "COMMAND_SUCCEEDED"
  | "COMMAND_EXITED_NONZERO"
  | "COMMAND_TERMINATED_BY_SIGNAL"
  | "COMMAND_START_FAILED";

export interface AttemptCommandIdentity {
  readonly home: string;
  readonly user: string;
  readonly logname: string;
}

export interface AttemptLaunch {
  readonly formatVersion: 1;
  readonly attemptId: string;
  readonly jobId: string;
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly ownershipFence: string;
  readonly command: DefinitionCommand | null;
  readonly startFailureDiagnostic: string | null;
  readonly canonicalTriggerInput: string;
  readonly environment: Readonly<Record<string, string>>;
  readonly output: AttemptOutputArtifactPaths;
  readonly terminalPacketPath: string;
}

export interface TerminalAttemptPacket {
  readonly formatVersion: 1;
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
  readonly finishedAt: string;
  readonly outcomeCode: AttemptOutcomeCode;
  readonly exitCode: number | null;
  readonly exitSignal: string | null;
  readonly diagnostic: string;
  /** Absent only for a terminal packet published by a pre-Output supervisor. */
  readonly output?: TerminalAttemptOutput;
}

export interface ClaimedAttemptLaunchInput {
  readonly attemptId: string;
  readonly jobId: string;
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly ownershipFence: string;
  readonly command: DefinitionCommand | null;
  readonly startFailureDiagnostic: string | null;
  readonly canonicalTriggerInput: string;
  readonly outputArtifacts: AttemptOutputArtifactIds;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isExactUtcInstant(value: unknown): value is string {
  return (
    typeof value === "string" &&
    !Number.isNaN(Date.parse(value)) &&
    new Date(value).toISOString() === value
  );
}

function isUuid(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u.test(
      value,
    )
  );
}

function isCommand(value: unknown): value is DefinitionCommand {
  if (!isRecord(value)) return false;
  const fields = ["executable", "arguments", "workingDirectory"];
  return (
    Object.keys(value).length === fields.length &&
    Object.keys(value).every((field) => fields.includes(field)) &&
    typeof value.executable === "string" &&
    value.executable.length > 0 &&
    Array.isArray(value.arguments) &&
    value.arguments.every((argument) => typeof argument === "string") &&
    typeof value.workingDirectory === "string" &&
    value.workingDirectory.length > 0
  );
}

function isCanonicalTriggerInput(value: unknown): value is string {
  if (typeof value !== "string") return false;
  try {
    return canonicalJson(JSON.parse(value)) === value;
  } catch {
    return false;
  }
}

function isCommandEnvironment(
  value: unknown,
  attempt: Pick<
    AttemptLaunch,
    "attemptId" | "jobId" | "definitionId" | "definitionRevision"
  >,
): value is Readonly<Record<string, string>> {
  if (!isRecord(value)) return false;
  const expectedFields = [
    "HOME",
    "USER",
    "LOGNAME",
    "PATH",
    "OMQUEUE_JOB_ID",
    "OMQUEUE_ATTEMPT_ID",
    "OMQUEUE_DEFINITION_ID",
    "OMQUEUE_DEFINITION_REVISION",
    "OMQUEUE_TEMP_DIR",
    "TMPDIR",
    "TMP",
    "TEMP",
  ];
  if (
    Object.keys(value).length !== expectedFields.length ||
    Object.keys(value).some((field) => !expectedFields.includes(field)) ||
    Object.values(value).some((entry) => typeof entry !== "string")
  ) {
    return false;
  }
  const environment = value as Readonly<Record<string, string>>;
  const home = environment.HOME;
  const user = environment.USER;
  const logname = environment.LOGNAME;
  const temporaryDirectory = environment.OMQUEUE_TEMP_DIR;
  return (
    home !== undefined &&
    home.length > 0 &&
    user !== undefined &&
    user.length > 0 &&
    logname !== undefined &&
    logname.length > 0 &&
    environment.PATH === COMMAND_PATH &&
    environment.OMQUEUE_JOB_ID === attempt.jobId &&
    environment.OMQUEUE_ATTEMPT_ID === attempt.attemptId &&
    environment.OMQUEUE_DEFINITION_ID === attempt.definitionId &&
    environment.OMQUEUE_DEFINITION_REVISION ===
      String(attempt.definitionRevision) &&
    temporaryDirectory !== undefined &&
    temporaryDirectory.length > 0 &&
    environment.TMPDIR === temporaryDirectory &&
    environment.TMP === temporaryDirectory &&
    environment.TEMP === temporaryDirectory
  );
}

function isArtifactId(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length > 0 &&
    Buffer.byteLength(value, "utf8") <= 256
  );
}

function isOutputArtifactPaths(
  value: unknown,
): value is AttemptOutputArtifactPaths {
  if (!isRecord(value) || !isRecord(value.stdout) || !isRecord(value.stderr)) {
    return false;
  }
  const validStream = (stream: Record<string, unknown>): boolean =>
    Object.keys(stream).length === 2 &&
    isArtifactId(stream.artifactId) &&
    typeof stream.path === "string" &&
    stream.path.length > 0;
  return (
    Object.keys(value).length === 2 &&
    validStream(value.stdout) &&
    validStream(value.stderr) &&
    value.stdout.artifactId !== value.stderr.artifactId
  );
}

function isTerminalAttemptOutput(
  value: unknown,
): value is TerminalAttemptOutput {
  if (!isRecord(value) || !isRecord(value.stdout) || !isRecord(value.stderr)) {
    return false;
  }
  const validStream = (stream: Record<string, unknown>): boolean =>
    Object.keys(stream).length === 2 &&
    isArtifactId(stream.artifactId) &&
    Number.isSafeInteger(stream.totalBytes) &&
    (stream.totalBytes as number) >= 0;
  return (
    Object.keys(value).length === 2 &&
    validStream(value.stdout) &&
    validStream(value.stderr) &&
    value.stdout.artifactId !== value.stderr.artifactId
  );
}

function terminalOutcomeCode(value: unknown): value is AttemptOutcomeCode {
  return (
    value === "COMMAND_SUCCEEDED" ||
    value === "COMMAND_EXITED_NONZERO" ||
    value === "COMMAND_TERMINATED_BY_SIGNAL" ||
    value === "COMMAND_START_FAILED"
  );
}

function terminalPacketPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${TERMINAL_FILE_SUFFIX}`);
}

export function attemptRuntimeDirectory(stateRoot: string): string {
  return join(stateRoot, ATTEMPT_RUNTIME_DIRECTORY_NAME);
}

export async function ensureAttemptRuntimeDirectory(
  stateRoot: string,
): Promise<string> {
  const path = attemptRuntimeDirectory(stateRoot);
  await mkdir(path, { recursive: true, mode: 0o700 });
  await chmod(path, 0o700);
  return path;
}

async function writePrivateAtomic(
  path: string,
  contents: string,
): Promise<void> {
  const temporaryPath = join(
    dirname(path),
    `.${path.split("/").at(-1) ?? "attempt"}.${randomUUID()}.tmp`,
  );
  const handle = await open(temporaryPath, "wx", 0o600);
  try {
    await handle.chmod(0o600);
    await handle.writeFile(contents, "utf8");
    await handle.sync();
  } finally {
    await handle.close();
  }
  await rename(temporaryPath, path);
  await chmod(path, 0o600);
}

export function commandEnvironment(
  identity: AttemptCommandIdentity,
  launch: Pick<
    ClaimedAttemptLaunchInput,
    "attemptId" | "jobId" | "definitionId" | "definitionRevision"
  >,
  temporaryDirectory: string,
): Readonly<Record<string, string>> {
  return {
    HOME: identity.home,
    USER: identity.user,
    LOGNAME: identity.logname,
    PATH: COMMAND_PATH,
    OMQUEUE_JOB_ID: launch.jobId,
    OMQUEUE_ATTEMPT_ID: launch.attemptId,
    OMQUEUE_DEFINITION_ID: launch.definitionId,
    OMQUEUE_DEFINITION_REVISION: String(launch.definitionRevision),
    OMQUEUE_TEMP_DIR: temporaryDirectory,
    TMPDIR: temporaryDirectory,
    TMP: temporaryDirectory,
    TEMP: temporaryDirectory,
  };
}

export async function writeAttemptLaunch(
  stateRoot: string,
  attempt: ClaimedAttemptLaunchInput,
  identity: AttemptCommandIdentity,
): Promise<{ readonly launchPath: string; readonly terminalPath: string }> {
  const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
  const temporaryDirectory = join(runtimeDirectory, `${attempt.attemptId}.tmp`);
  await mkdir(temporaryDirectory, { mode: 0o700 });
  await chmod(temporaryDirectory, 0o700);
  const terminalPath = terminalPacketPath(runtimeDirectory, attempt.attemptId);
  const output = await prepareOutputArtifactPaths(
    stateRoot,
    attempt.outputArtifacts,
  );
  const launch: AttemptLaunch = {
    formatVersion: 1,
    attemptId: attempt.attemptId,
    jobId: attempt.jobId,
    definitionId: attempt.definitionId,
    definitionRevision: attempt.definitionRevision,
    ownershipFence: attempt.ownershipFence,
    command: attempt.command,
    startFailureDiagnostic: attempt.startFailureDiagnostic,
    canonicalTriggerInput: attempt.canonicalTriggerInput,
    environment: commandEnvironment(identity, attempt, temporaryDirectory),
    output,
    terminalPacketPath: terminalPath,
  };
  const launchPath = join(
    runtimeDirectory,
    `${attempt.attemptId}${LAUNCH_FILE_SUFFIX}`,
  );
  await writePrivateAtomic(launchPath, JSON.stringify(launch));
  return { launchPath, terminalPath };
}

export function parseAttemptLaunch(value: unknown): AttemptLaunch | undefined {
  if (!isRecord(value)) return undefined;
  const expectedFields = [
    "formatVersion",
    "attemptId",
    "jobId",
    "definitionId",
    "definitionRevision",
    "ownershipFence",
    "command",
    "startFailureDiagnostic",
    "canonicalTriggerInput",
    "environment",
    "output",
    "terminalPacketPath",
  ];
  if (
    Object.keys(value).length !== expectedFields.length ||
    Object.keys(value).some((field) => !expectedFields.includes(field)) ||
    value.formatVersion !== 1 ||
    !isUuid(value.attemptId) ||
    !isUuid(value.jobId) ||
    !isUuid(value.definitionId) ||
    !Number.isSafeInteger(value.definitionRevision) ||
    (value.definitionRevision as number) <= 0 ||
    !isUuid(value.ownershipFence) ||
    !(
      (isCommand(value.command) && value.startFailureDiagnostic === null) ||
      (value.command === null &&
        typeof value.startFailureDiagnostic === "string" &&
        value.startFailureDiagnostic.length > 0 &&
        value.startFailureDiagnostic.length <= 1024)
    ) ||
    !isCanonicalTriggerInput(value.canonicalTriggerInput) ||
    !isCommandEnvironment(value.environment, {
      attemptId: value.attemptId,
      jobId: value.jobId,
      definitionId: value.definitionId,
      definitionRevision: value.definitionRevision as number,
    }) ||
    !isOutputArtifactPaths(value.output) ||
    typeof value.terminalPacketPath !== "string" ||
    value.terminalPacketPath.length === 0
  ) {
    return undefined;
  }
  return {
    formatVersion: 1,
    attemptId: value.attemptId,
    jobId: value.jobId,
    definitionId: value.definitionId,
    definitionRevision: value.definitionRevision as number,
    ownershipFence: value.ownershipFence,
    command: value.command,
    startFailureDiagnostic: value.startFailureDiagnostic as string | null,
    canonicalTriggerInput: value.canonicalTriggerInput,
    environment: value.environment,
    output: value.output,
    terminalPacketPath: value.terminalPacketPath,
  };
}

export function parseTerminalAttemptPacket(
  value: unknown,
): TerminalAttemptPacket | undefined {
  if (!isRecord(value)) return undefined;
  const expectedFields = [
    "formatVersion",
    "attemptId",
    "jobId",
    "ownershipFence",
    "finishedAt",
    "outcomeCode",
    "exitCode",
    "exitSignal",
    "diagnostic",
  ];
  const hasOutput = Object.hasOwn(value, "output");
  if (
    Object.keys(value).length !== expectedFields.length + (hasOutput ? 1 : 0) ||
    Object.keys(value).some(
      (field) => field !== "output" && !expectedFields.includes(field),
    ) ||
    value.formatVersion !== 1 ||
    !isUuid(value.attemptId) ||
    !isUuid(value.jobId) ||
    !isUuid(value.ownershipFence) ||
    !isExactUtcInstant(value.finishedAt) ||
    !terminalOutcomeCode(value.outcomeCode) ||
    (value.exitCode !== null &&
      (!Number.isSafeInteger(value.exitCode) ||
        (value.exitCode as number) < 0)) ||
    (value.exitSignal !== null &&
      (typeof value.exitSignal !== "string" ||
        value.exitSignal.length === 0)) ||
    typeof value.diagnostic !== "string" ||
    value.diagnostic.length === 0 ||
    value.diagnostic.length > 1024 ||
    (hasOutput && !isTerminalAttemptOutput(value.output))
  ) {
    return undefined;
  }
  if (
    (value.outcomeCode === "COMMAND_SUCCEEDED" &&
      (value.exitCode !== 0 || value.exitSignal !== null)) ||
    (value.outcomeCode === "COMMAND_EXITED_NONZERO" &&
      (value.exitCode === null ||
        value.exitCode === 0 ||
        value.exitSignal !== null)) ||
    (value.outcomeCode === "COMMAND_TERMINATED_BY_SIGNAL" &&
      (value.exitCode !== null || value.exitSignal === null)) ||
    (value.outcomeCode === "COMMAND_START_FAILED" &&
      (value.exitCode !== null || value.exitSignal !== null))
  ) {
    return undefined;
  }
  return {
    formatVersion: 1,
    attemptId: value.attemptId,
    jobId: value.jobId,
    ownershipFence: value.ownershipFence,
    finishedAt: value.finishedAt,
    outcomeCode: value.outcomeCode,
    exitCode: value.exitCode as number | null,
    exitSignal: value.exitSignal as string | null,
    diagnostic: value.diagnostic,
    ...(hasOutput ? { output: value.output as TerminalAttemptOutput } : {}),
  };
}

export async function publishTerminalAttemptPacket(
  path: string,
  packet: TerminalAttemptPacket,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(packet));
}

export async function readTerminalAttemptPacket(
  path: string,
): Promise<TerminalAttemptPacket | undefined> {
  try {
    return parseTerminalAttemptPacket(JSON.parse(await readFile(path, "utf8")));
  } catch {
    return undefined;
  }
}

export function isTerminalPacketFileName(name: string): boolean {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.terminal\.json$/u.test(
    name,
  );
}
