import { randomUUID } from "node:crypto";
import { constants as fsConstants } from "node:fs";
import {
  chmod,
  copyFile,
  lstat,
  mkdir,
  open,
  readFile,
  rename,
  rm,
  unlink,
} from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { TextDecoder } from "node:util";
import { canonicalJson } from "./canonical-json.js";
import type { DefinitionCommand } from "./definition.js";
import { QueueDiagnosticError } from "./diagnostic.js";
import {
  hostBootIdentityMatchesProcessStartEvidence,
  isHostBootIdentity,
} from "./process-identity.js";
import {
  prepareOutputArtifactPaths,
  type AttemptOutputArtifactIds,
  type AttemptOutputArtifactPaths,
  type TerminalAttemptOutput,
} from "./output.js";
import {
  prepareResultArtifactPath,
  type AttemptResultArtifactPath,
  type ResultArtifactReference,
} from "./result.js";

export const COMMAND_PATH =
  "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
export const ATTEMPT_RUNTIME_DIRECTORY_NAME = "attempts";
const LAUNCH_FILE_SUFFIX = ".launch.json";
const TERMINAL_FILE_SUFFIX = ".terminal.json";
const SUPERVISOR_FILE_SUFFIX = ".supervisor.json";
const CONTROL_FILE_SUFFIX = ".control.json";
const CONTROL_ACK_FILE_SUFFIX = ".control-ack.json";
const CANCELLATION_FILE_SUFFIX = ".cancel.json";
const CANCELLATION_ACK_FILE_SUFFIX = ".cancel-ack.json";
const EXECUTION_TIMEOUT_FILE_SUFFIX = ".timeout.json";
const EXECUTION_TIMEOUT_ACK_FILE_SUFFIX = ".timeout-ack.json";
const PRIVATE_ATTEMPT_RECORD_MAX_BYTES = 64 * 1024;
const ATTEMPT_RECORD_OBSERVING_SUFFIX = ".observing";
const ATTEMPT_RECORD_QUARANTINED_SUFFIX = ".quarantined";
const observedAttemptRecordPattern =
  /^\.([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.(?:terminal|supervisor)\.json)\.[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.observing$/u;
const privateRecordDecoder = new TextDecoder("utf-8", { fatal: true });

export type AttemptOutcomeCode =
  | "COMMAND_SUCCEEDED"
  | "COMMAND_EXITED_NONZERO"
  | "COMMAND_TERMINATED_BY_SIGNAL"
  | "COMMAND_START_FAILED"
  | "OUTPUT_LIMIT_EXCEEDED"
  | "RESULT_LIMIT_EXCEEDED"
  | "RESULT_PUBLICATION_INVALID";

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
  readonly attemptOutputByteLimit: number;
  readonly resultArtifactByteLimit: number;
  readonly cancellationGraceMs: number;
  readonly leaseHeartbeatMs: number;
  readonly output: AttemptOutputArtifactPaths;
  readonly result: AttemptResultArtifactPath;
  readonly terminalPacketPath: string;
}

interface AttemptSupervisorRecordFields {
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
  readonly supervisorPid: number;
  readonly supervisorStartEvidence: string;
  readonly heartbeatSequence: number;
  readonly heartbeatAt: string;
  readonly terminalPacketPath: string;
}

export type AttemptSupervisorRecord = AttemptSupervisorRecordFields &
  (
    | { readonly formatVersion: 1; readonly hostBootIdentity?: never }
    | { readonly formatVersion: 2; readonly hostBootIdentity: string }
  );

export interface AttemptControlRequest {
  readonly formatVersion: 1;
  readonly operation: "reconnect";
  readonly requestId: string;
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
}

export interface AttemptControlAcknowledgement extends AttemptControlRequest {
  readonly supervisorPid: number;
  readonly supervisorStartEvidence: string;
  readonly heartbeatSequence: number;
}

export interface AttemptCancellationControlRequest {
  readonly formatVersion: 1;
  readonly operation: "cancel";
  readonly requestId: string;
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
  readonly requestedAt: string;
}

export interface AttemptCancellationControlAcknowledgement extends AttemptCancellationControlRequest {
  readonly outcome: "termination_unconfirmed";
  readonly signalDeliveredAt: string | null;
  readonly observedAt: string;
}

export interface TerminalAttemptCancellation {
  readonly requestId: string;
  readonly status: "late" | "cancelled" | "superseded";
  readonly signalDeliveredAt: string | null;
}

export interface AttemptExecutionTimeoutControlRequest {
  readonly formatVersion: 1;
  readonly operation: "execution-timeout";
  readonly requestId: string;
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
  readonly timeoutMs: number;
  readonly requestedAt: string;
}

export interface AttemptExecutionTimeoutControlAcknowledgement extends AttemptExecutionTimeoutControlRequest {
  readonly outcome: "termination_unconfirmed";
  readonly signalDeliveredAt: string | null;
  readonly observedAt: string;
}

export interface TerminalAttemptExecutionTimeout {
  readonly requestId: string;
  readonly status: "late" | "timed_out" | "superseded";
  readonly signalDeliveredAt: string | null;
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
  /** Absent only for a terminal packet published by a pre-Result supervisor. */
  readonly result?: ResultArtifactReference | null;
  /** Present when this packet resolves a durable active Cancellation request. */
  readonly cancellation?: TerminalAttemptCancellation;
  /** Present when this packet resolves a durable elapsed Execution timeout. */
  readonly executionTimeout?: TerminalAttemptExecutionTimeout;
}

export type AttemptRuntimeRecordObservation<T> =
  | { readonly status: "valid"; readonly record: T }
  | { readonly status: "permanently-invalid" }
  | { readonly status: "unavailable" };

export interface ClaimedAttemptLaunchInput {
  readonly attemptId: string;
  readonly jobId: string;
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly ownershipFence: string;
  readonly command: DefinitionCommand | null;
  readonly startFailureDiagnostic: string | null;
  readonly canonicalTriggerInput: string;
  readonly attemptOutputByteLimit: number;
  readonly resultArtifactByteLimit: number;
  readonly cancellationGraceMs: number;
  readonly leaseHeartbeatMs: number;
  readonly outputArtifacts: AttemptOutputArtifactIds;
  readonly resultArtifact: string;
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
    "OMQUEUE_RESULT_PATH",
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
    typeof environment.OMQUEUE_RESULT_PATH === "string" &&
    environment.OMQUEUE_RESULT_PATH.length > 0 &&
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
    (Object.keys(stream).length === 2 || Object.keys(stream).length === 3) &&
    Object.keys(stream).every((field) =>
      ["artifactId", "totalBytes", "sha256"].includes(field),
    ) &&
    isArtifactId(stream.artifactId) &&
    Number.isSafeInteger(stream.totalBytes) &&
    (stream.totalBytes as number) >= 0 &&
    (stream.sha256 === undefined ||
      (typeof stream.sha256 === "string" &&
        /^[0-9a-f]{64}$/u.test(stream.sha256)));
  return (
    Object.keys(value).length === 2 &&
    validStream(value.stdout) &&
    validStream(value.stderr) &&
    value.stdout.artifactId !== value.stderr.artifactId
  );
}

function isResultArtifactPath(
  value: unknown,
): value is AttemptResultArtifactPath {
  return (
    isRecord(value) &&
    Object.keys(value).length === 6 &&
    isArtifactId(value.artifactId) &&
    typeof value.path === "string" &&
    value.path.length > 0 &&
    typeof value.stagingPath === "string" &&
    value.stagingPath === `${value.path}.atomic` &&
    typeof value.publicationDirectory === "string" &&
    value.publicationDirectory.length > 0 &&
    dirname(value.path) === value.publicationDirectory &&
    isRecord(value.placeholder) &&
    isRecord(value.staging) &&
    Object.keys(value.placeholder).length === 4 &&
    Object.keys(value.staging).length === 4 &&
    [value.placeholder, value.staging].every((identity) =>
      [
        identity.device,
        identity.inode,
        identity.changedAtNanoseconds,
        identity.modifiedAtNanoseconds,
      ].every((entry) => typeof entry === "string" && /^\d+$/u.test(entry)),
    )
  );
}

function isResultArtifactReference(
  value: unknown,
): value is ResultArtifactReference {
  return (
    isRecord(value) &&
    Object.keys(value).length === 3 &&
    isArtifactId(value.artifactId) &&
    Number.isSafeInteger(value.totalBytes) &&
    (value.totalBytes as number) >= 0 &&
    typeof value.sha256 === "string" &&
    /^[0-9a-f]{64}$/u.test(value.sha256)
  );
}

function terminalOutcomeCode(value: unknown): value is AttemptOutcomeCode {
  return (
    value === "COMMAND_SUCCEEDED" ||
    value === "COMMAND_EXITED_NONZERO" ||
    value === "COMMAND_TERMINATED_BY_SIGNAL" ||
    value === "COMMAND_START_FAILED" ||
    value === "OUTPUT_LIMIT_EXCEEDED" ||
    value === "RESULT_LIMIT_EXCEEDED" ||
    value === "RESULT_PUBLICATION_INVALID"
  );
}

function terminalPacketPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${TERMINAL_FILE_SUFFIX}`);
}

export function attemptSupervisorPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${SUPERVISOR_FILE_SUFFIX}`);
}

export function attemptControlRequestPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${CONTROL_FILE_SUFFIX}`);
}

export function attemptControlAcknowledgementPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${CONTROL_ACK_FILE_SUFFIX}`);
}

export function attemptCancellationRequestPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${CANCELLATION_FILE_SUFFIX}`);
}

export function attemptCancellationAcknowledgementPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${CANCELLATION_ACK_FILE_SUFFIX}`);
}

export function attemptExecutionTimeoutRequestPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(runtimeDirectory, `${attemptId}${EXECUTION_TIMEOUT_FILE_SUFFIX}`);
}

export function attemptExecutionTimeoutAcknowledgementPath(
  runtimeDirectory: string,
  attemptId: string,
): string {
  return join(
    runtimeDirectory,
    `${attemptId}${EXECUTION_TIMEOUT_ACK_FILE_SUFFIX}`,
  );
}

export function attemptRuntimeDirectory(stateRoot: string): string {
  return join(stateRoot, ATTEMPT_RUNTIME_DIRECTORY_NAME);
}

const ATTEMPT_ID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;

/**
 * A Command's TMPDIR must stay short: macOS limits Unix socket paths to 104
 * bytes, and the Queue state root is far too deep for that. The name derives
 * from the Attempt id; mkdir fails rather than reuse an existing entry.
 */
export function attemptTemporaryDirectory(attemptId: string): string {
  return join("/tmp", `omq-${attemptId.replaceAll("-", "").slice(0, 12)}`);
}

async function removeOwnedDirectory(path: string): Promise<boolean> {
  try {
    const metadata = await lstat(path);
    if (
      !metadata.isDirectory() ||
      metadata.uid !== (process.getuid?.() ?? -1)
    ) {
      return false;
    }
    await rm(path, { recursive: true });
    return true;
  } catch (error) {
    return errorCode(error) === "ENOENT";
  }
}

/**
 * Remove a terminal Attempt's private temporary directory (its Command's
 * TMPDIR), including the legacy location inside the runtime directory used
 * before the short path. Returns true when nothing remains. A symlink, foreign
 * owner or non-directory is left untouched and reported as false. Recursive
 * removal unlinks links inside the tree without following them.
 */
export async function removeAttemptTemporaryDirectory(
  stateRoot: string,
  attemptId: string,
): Promise<boolean> {
  if (!ATTEMPT_ID_PATTERN.test(attemptId)) return false;
  const legacy = await removeOwnedDirectory(
    join(attemptRuntimeDirectory(stateRoot), `${attemptId}.tmp`),
  );
  const current = await removeOwnedDirectory(
    attemptTemporaryDirectory(attemptId),
  );
  return legacy && current;
}

export async function ensureAttemptRuntimeDirectory(
  stateRoot: string,
): Promise<string> {
  const path = attemptRuntimeDirectory(stateRoot);
  await mkdir(path, { recursive: true, mode: 0o700 });
  const metadata = await lstat(path);
  const expectedOwner = process.getuid?.();
  const reason = metadata.isSymbolicLink()
    ? "symbolic-link"
    : !metadata.isDirectory()
      ? "not-directory"
      : (metadata.mode & 0o777) !== 0o700
        ? "unsafe-mode"
        : expectedOwner !== undefined && metadata.uid !== expectedOwner
          ? "wrong-owner"
          : undefined;
  if (reason !== undefined) {
    throw new QueueDiagnosticError({
      code: "QUEUE_ATTEMPT_RUNTIME_UNSAFE",
      message: "Attempt runtime storage is not owner-private and safe.",
      evidence: { reason },
      nextAction:
        "Stop OMQueue, move the unsafe 'attempts' entry out of the Queue state root for inspection, recreate it as an owner-only directory with mode 0700, then restart the daemon.",
    });
  }
  return path;
}

function errorCode(error: unknown): string | undefined {
  return error instanceof Error && "code" in error
    ? (error as NodeJS.ErrnoException).code
    : undefined;
}

async function readBoundedPrivateRecord<T>(
  path: string,
  parse: (value: unknown) => T | undefined,
): Promise<AttemptRuntimeRecordObservation<T>> {
  let pathMetadata: Awaited<ReturnType<typeof lstat>>;
  try {
    pathMetadata = await lstat(path);
  } catch {
    return { status: "unavailable" };
  }
  const expectedOwner = process.getuid?.();
  if (
    pathMetadata.isSymbolicLink() ||
    !pathMetadata.isFile() ||
    (pathMetadata.mode & 0o7777) !== 0o600 ||
    (expectedOwner !== undefined && pathMetadata.uid !== expectedOwner) ||
    pathMetadata.nlink !== 1 ||
    !Number.isSafeInteger(pathMetadata.size) ||
    pathMetadata.size > PRIVATE_ATTEMPT_RECORD_MAX_BYTES
  ) {
    return { status: "permanently-invalid" };
  }

  let handle: Awaited<ReturnType<typeof open>>;
  try {
    handle = await open(
      path,
      fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK,
    );
  } catch (error) {
    return {
      status:
        errorCode(error) === "ELOOP" ? "permanently-invalid" : "unavailable",
    };
  }

  try {
    const before = await handle.stat({ bigint: true });
    if (
      !before.isFile() ||
      (before.mode & 0o7777n) !== 0o600n ||
      (expectedOwner !== undefined && before.uid !== BigInt(expectedOwner)) ||
      before.nlink !== 1n ||
      before.size > BigInt(PRIVATE_ATTEMPT_RECORD_MAX_BYTES)
    ) {
      return { status: "permanently-invalid" };
    }

    const bytes = Buffer.alloc(PRIVATE_ATTEMPT_RECORD_MAX_BYTES + 1);
    let offset = 0;
    for (;;) {
      if (offset === bytes.length) {
        return { status: "permanently-invalid" };
      }
      const read = await handle.read(
        bytes,
        offset,
        bytes.length - offset,
        offset,
      );
      if (read.bytesRead === 0) break;
      offset += read.bytesRead;
    }
    const after = await handle.stat({ bigint: true });
    if (
      before.dev !== after.dev ||
      before.ino !== after.ino ||
      before.size !== after.size ||
      before.ctimeNs !== after.ctimeNs ||
      before.mtimeNs !== after.mtimeNs ||
      after.size !== BigInt(offset)
    ) {
      return { status: "permanently-invalid" };
    }

    let value: unknown;
    try {
      value = JSON.parse(
        privateRecordDecoder.decode(bytes.subarray(0, offset)),
      );
    } catch {
      return { status: "permanently-invalid" };
    }
    const record = parse(value);
    return record === undefined
      ? { status: "permanently-invalid" }
      : { status: "valid", record };
  } catch {
    return { status: "unavailable" };
  } finally {
    await handle.close().catch(() => undefined);
  }
}

export function observedAttemptRuntimeEvidenceCanonicalName(
  name: string,
): string | undefined {
  return observedAttemptRecordPattern.exec(name)?.[1];
}

export async function claimAttemptRuntimeEvidence(
  path: string,
): Promise<string | undefined> {
  const observationPath = join(
    dirname(path),
    `.${basename(path)}.${randomUUID()}${ATTEMPT_RECORD_OBSERVING_SUFFIX}`,
  );
  try {
    await rename(path, observationPath);
    return observationPath;
  } catch (error) {
    if (errorCode(error) === "ENOENT") return undefined;
    throw error;
  }
}

export async function quarantineClaimedAttemptRuntimeEvidence(
  observationPath: string,
): Promise<string | undefined> {
  if (!observationPath.endsWith(ATTEMPT_RECORD_OBSERVING_SUFFIX)) {
    throw new Error("Attempt runtime evidence was not claimed for observation");
  }
  const quarantinePath = `${observationPath.slice(
    0,
    -ATTEMPT_RECORD_OBSERVING_SUFFIX.length,
  )}${ATTEMPT_RECORD_QUARANTINED_SUFFIX}`;
  try {
    await rename(observationPath, quarantinePath);
    return quarantinePath;
  } catch (error) {
    if (errorCode(error) === "ENOENT") return undefined;
    throw error;
  }
}

export async function restoreClaimedAttemptRuntimeEvidence(
  observationPath: string,
  canonicalPath: string,
): Promise<boolean> {
  try {
    await copyFile(observationPath, canonicalPath, fsConstants.COPYFILE_EXCL);
  } catch (error) {
    if (errorCode(error) === "EEXIST" || errorCode(error) === "ENOENT") {
      return false;
    }
    throw error;
  }
  await unlink(observationPath).catch(() => undefined);
  return true;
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
}

export function commandEnvironment(
  identity: AttemptCommandIdentity,
  launch: Pick<
    ClaimedAttemptLaunchInput,
    "attemptId" | "jobId" | "definitionId" | "definitionRevision"
  >,
  temporaryDirectory: string,
  resultPath: string,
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
    OMQUEUE_RESULT_PATH: resultPath,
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
  const temporaryDirectory = attemptTemporaryDirectory(attempt.attemptId);
  await mkdir(temporaryDirectory, { mode: 0o700 });
  await chmod(temporaryDirectory, 0o700);
  const terminalPath = terminalPacketPath(runtimeDirectory, attempt.attemptId);
  const output = await prepareOutputArtifactPaths(
    stateRoot,
    attempt.outputArtifacts,
  );
  const result = await prepareResultArtifactPath(
    stateRoot,
    attempt.resultArtifact,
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
    environment: commandEnvironment(
      identity,
      attempt,
      temporaryDirectory,
      result.path,
    ),
    attemptOutputByteLimit: attempt.attemptOutputByteLimit,
    resultArtifactByteLimit: attempt.resultArtifactByteLimit,
    cancellationGraceMs: attempt.cancellationGraceMs,
    leaseHeartbeatMs: attempt.leaseHeartbeatMs,
    output,
    result,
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
    "attemptOutputByteLimit",
    "resultArtifactByteLimit",
    "cancellationGraceMs",
    "leaseHeartbeatMs",
    "output",
    "result",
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
    !Number.isSafeInteger(value.attemptOutputByteLimit) ||
    (value.attemptOutputByteLimit as number) <= 0 ||
    !Number.isSafeInteger(value.resultArtifactByteLimit) ||
    (value.resultArtifactByteLimit as number) <= 0 ||
    !Number.isSafeInteger(value.cancellationGraceMs) ||
    (value.cancellationGraceMs as number) <= 0 ||
    !Number.isSafeInteger(value.leaseHeartbeatMs) ||
    (value.leaseHeartbeatMs as number) <= 0 ||
    !isOutputArtifactPaths(value.output) ||
    !isResultArtifactPath(value.result) ||
    value.environment.OMQUEUE_RESULT_PATH !== value.result.path ||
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
    attemptOutputByteLimit: value.attemptOutputByteLimit as number,
    resultArtifactByteLimit: value.resultArtifactByteLimit as number,
    cancellationGraceMs: value.cancellationGraceMs as number,
    leaseHeartbeatMs: value.leaseHeartbeatMs as number,
    output: value.output,
    result: value.result,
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
  const hasResult = Object.hasOwn(value, "result");
  const hasCancellation = Object.hasOwn(value, "cancellation");
  const hasExecutionTimeout = Object.hasOwn(value, "executionTimeout");
  if (
    Object.keys(value).length !==
      expectedFields.length +
        (hasOutput ? 1 : 0) +
        (hasResult ? 1 : 0) +
        (hasCancellation ? 1 : 0) +
        (hasExecutionTimeout ? 1 : 0) ||
    Object.keys(value).some(
      (field) =>
        field !== "output" &&
        field !== "result" &&
        field !== "cancellation" &&
        field !== "executionTimeout" &&
        !expectedFields.includes(field),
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
    (hasOutput && !isTerminalAttemptOutput(value.output)) ||
    (hasResult &&
      value.result !== null &&
      !isResultArtifactReference(value.result)) ||
    (hasCancellation &&
      (!isRecord(value.cancellation) ||
        Object.keys(value.cancellation).length !== 3 ||
        !isUuid(value.cancellation.requestId) ||
        (value.cancellation.status !== "late" &&
          value.cancellation.status !== "cancelled" &&
          value.cancellation.status !== "superseded") ||
        (value.cancellation.signalDeliveredAt !== null &&
          !isExactUtcInstant(value.cancellation.signalDeliveredAt)) ||
        (value.cancellation.status === "late" &&
          value.cancellation.signalDeliveredAt !== null) ||
        ((value.cancellation.status === "cancelled" ||
          value.cancellation.status === "superseded") &&
          (value.cancellation.signalDeliveredAt === null ||
            value.outcomeCode === "COMMAND_START_FAILED")) ||
        (value.cancellation.status === "cancelled" &&
          (value.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" ||
            value.outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
            value.outcomeCode === "RESULT_PUBLICATION_INVALID")) ||
        (value.cancellation.status === "superseded" &&
          value.outcomeCode !== "OUTPUT_LIMIT_EXCEEDED" &&
          value.outcomeCode !== "RESULT_LIMIT_EXCEEDED" &&
          value.outcomeCode !== "RESULT_PUBLICATION_INVALID"))) ||
    (hasExecutionTimeout &&
      (!isRecord(value.executionTimeout) ||
        Object.keys(value.executionTimeout).length !== 3 ||
        !isUuid(value.executionTimeout.requestId) ||
        (value.executionTimeout.status !== "late" &&
          value.executionTimeout.status !== "timed_out" &&
          value.executionTimeout.status !== "superseded") ||
        (value.executionTimeout.signalDeliveredAt !== null &&
          !isExactUtcInstant(value.executionTimeout.signalDeliveredAt)) ||
        (value.executionTimeout.status === "late" &&
          value.executionTimeout.signalDeliveredAt !== null) ||
        ((value.executionTimeout.status === "timed_out" ||
          value.executionTimeout.status === "superseded") &&
          (value.executionTimeout.signalDeliveredAt === null ||
            value.outcomeCode === "COMMAND_START_FAILED")) ||
        (value.executionTimeout.status === "timed_out" &&
          (value.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" ||
            value.outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
            value.outcomeCode === "RESULT_PUBLICATION_INVALID")) ||
        (value.executionTimeout.status === "superseded" &&
          value.outcomeCode !== "OUTPUT_LIMIT_EXCEEDED" &&
          value.outcomeCode !== "RESULT_LIMIT_EXCEEDED" &&
          value.outcomeCode !== "RESULT_PUBLICATION_INVALID"))) ||
    (hasCancellation && hasExecutionTimeout) ||
    ((value.outcomeCode === "RESULT_PUBLICATION_INVALID" ||
      value.outcomeCode === "RESULT_LIMIT_EXCEEDED") &&
      (!hasResult || value.result !== null)) ||
    (value.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" && !hasOutput)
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
      (value.exitCode !== null || value.exitSignal !== null)) ||
    ((value.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" ||
      value.outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
      value.outcomeCode === "RESULT_PUBLICATION_INVALID") &&
      value.exitCode !== null &&
      value.exitSignal !== null)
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
    ...(hasResult
      ? { result: value.result as ResultArtifactReference | null }
      : {}),
    ...(hasCancellation
      ? { cancellation: value.cancellation as TerminalAttemptCancellation }
      : {}),
    ...(hasExecutionTimeout
      ? {
          executionTimeout:
            value.executionTimeout as TerminalAttemptExecutionTimeout,
        }
      : {}),
  };
}

export function parseAttemptSupervisorRecord(
  value: unknown,
): AttemptSupervisorRecord | undefined {
  if (
    !isRecord(value) ||
    (value.formatVersion !== 1 && value.formatVersion !== 2) ||
    Object.keys(value).length !== (value.formatVersion === 2 ? 10 : 9) ||
    (value.formatVersion === 2 &&
      (!isHostBootIdentity(value.hostBootIdentity) ||
        !hostBootIdentityMatchesProcessStartEvidence(
          value.hostBootIdentity,
          value.supervisorStartEvidence,
        ))) ||
    !isUuid(value.attemptId) ||
    !isUuid(value.jobId) ||
    !isUuid(value.ownershipFence) ||
    !Number.isSafeInteger(value.supervisorPid) ||
    (value.supervisorPid as number) <= 0 ||
    typeof value.supervisorStartEvidence !== "string" ||
    value.supervisorStartEvidence.length === 0 ||
    value.supervisorStartEvidence.length > 512 ||
    !Number.isSafeInteger(value.heartbeatSequence) ||
    (value.heartbeatSequence as number) <= 0 ||
    !isExactUtcInstant(value.heartbeatAt) ||
    typeof value.terminalPacketPath !== "string" ||
    value.terminalPacketPath.length === 0
  ) {
    return undefined;
  }
  return value as unknown as AttemptSupervisorRecord;
}

export async function publishAttemptSupervisorRecord(
  path: string,
  record: AttemptSupervisorRecord,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(record));
}

export async function observeAttemptSupervisorRecord(
  path: string,
): Promise<AttemptRuntimeRecordObservation<AttemptSupervisorRecord>> {
  return readBoundedPrivateRecord(path, parseAttemptSupervisorRecord);
}

export async function readAttemptSupervisorRecord(
  path: string,
): Promise<AttemptSupervisorRecord | undefined> {
  const observation = await observeAttemptSupervisorRecord(path);
  return observation.status === "valid" ? observation.record : undefined;
}

export function isSupervisorRecordFileName(name: string): boolean {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.supervisor\.json$/u.test(
    name,
  );
}

function parseAttemptControlRequest(
  value: unknown,
): AttemptControlRequest | undefined {
  if (
    !isRecord(value) ||
    Object.keys(value).length !== 6 ||
    value.formatVersion !== 1 ||
    value.operation !== "reconnect" ||
    !isUuid(value.requestId) ||
    !isUuid(value.attemptId) ||
    !isUuid(value.jobId) ||
    !isUuid(value.ownershipFence)
  ) {
    return undefined;
  }
  return value as unknown as AttemptControlRequest;
}

function parseAttemptControlAcknowledgement(
  value: unknown,
): AttemptControlAcknowledgement | undefined {
  if (
    !isRecord(value) ||
    Object.keys(value).length !== 9 ||
    parseAttemptControlRequest({
      formatVersion: value.formatVersion,
      operation: value.operation,
      requestId: value.requestId,
      attemptId: value.attemptId,
      jobId: value.jobId,
      ownershipFence: value.ownershipFence,
    }) === undefined ||
    !Number.isSafeInteger(value.supervisorPid) ||
    (value.supervisorPid as number) <= 0 ||
    typeof value.supervisorStartEvidence !== "string" ||
    value.supervisorStartEvidence.length === 0 ||
    value.supervisorStartEvidence.length > 512 ||
    !Number.isSafeInteger(value.heartbeatSequence) ||
    (value.heartbeatSequence as number) <= 0
  ) {
    return undefined;
  }
  return value as unknown as AttemptControlAcknowledgement;
}

export async function publishAttemptControlRequest(
  path: string,
  request: AttemptControlRequest,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(request));
}

export async function readAttemptControlRequest(
  path: string,
): Promise<AttemptControlRequest | undefined> {
  try {
    return parseAttemptControlRequest(JSON.parse(await readFile(path, "utf8")));
  } catch {
    return undefined;
  }
}

export async function publishAttemptControlAcknowledgement(
  path: string,
  acknowledgement: AttemptControlAcknowledgement,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(acknowledgement));
}

export async function readAttemptControlAcknowledgement(
  path: string,
): Promise<AttemptControlAcknowledgement | undefined> {
  try {
    return parseAttemptControlAcknowledgement(
      JSON.parse(await readFile(path, "utf8")),
    );
  } catch {
    return undefined;
  }
}

function parseAttemptCancellationControlRequest(
  value: unknown,
): AttemptCancellationControlRequest | undefined {
  if (
    !isRecord(value) ||
    Object.keys(value).length !== 7 ||
    value.formatVersion !== 1 ||
    value.operation !== "cancel" ||
    !isUuid(value.requestId) ||
    !isUuid(value.attemptId) ||
    !isUuid(value.jobId) ||
    !isUuid(value.ownershipFence) ||
    !isExactUtcInstant(value.requestedAt)
  ) {
    return undefined;
  }
  return value as unknown as AttemptCancellationControlRequest;
}

function parseAttemptCancellationControlAcknowledgement(
  value: unknown,
): AttemptCancellationControlAcknowledgement | undefined {
  if (
    !isRecord(value) ||
    Object.keys(value).length !== 10 ||
    parseAttemptCancellationControlRequest({
      formatVersion: value.formatVersion,
      operation: value.operation,
      requestId: value.requestId,
      attemptId: value.attemptId,
      jobId: value.jobId,
      ownershipFence: value.ownershipFence,
      requestedAt: value.requestedAt,
    }) === undefined ||
    value.outcome !== "termination_unconfirmed" ||
    (value.signalDeliveredAt !== null &&
      !isExactUtcInstant(value.signalDeliveredAt)) ||
    !isExactUtcInstant(value.observedAt)
  ) {
    return undefined;
  }
  return value as unknown as AttemptCancellationControlAcknowledgement;
}

export async function publishAttemptCancellationControlRequest(
  path: string,
  request: AttemptCancellationControlRequest,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(request));
}

export async function readAttemptCancellationControlRequest(
  path: string,
): Promise<AttemptCancellationControlRequest | undefined> {
  try {
    return parseAttemptCancellationControlRequest(
      JSON.parse(await readFile(path, "utf8")),
    );
  } catch {
    return undefined;
  }
}

export async function publishAttemptCancellationControlAcknowledgement(
  path: string,
  acknowledgement: AttemptCancellationControlAcknowledgement,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(acknowledgement));
}

function parseAttemptExecutionTimeoutControlRequest(
  value: unknown,
): AttemptExecutionTimeoutControlRequest | undefined {
  if (
    !isRecord(value) ||
    Object.keys(value).length !== 8 ||
    value.formatVersion !== 1 ||
    value.operation !== "execution-timeout" ||
    !isUuid(value.requestId) ||
    !isUuid(value.attemptId) ||
    !isUuid(value.jobId) ||
    !isUuid(value.ownershipFence) ||
    !Number.isSafeInteger(value.timeoutMs) ||
    (value.timeoutMs as number) <= 0 ||
    !isExactUtcInstant(value.requestedAt)
  ) {
    return undefined;
  }
  return value as unknown as AttemptExecutionTimeoutControlRequest;
}

function parseAttemptExecutionTimeoutControlAcknowledgement(
  value: unknown,
): AttemptExecutionTimeoutControlAcknowledgement | undefined {
  if (
    !isRecord(value) ||
    Object.keys(value).length !== 11 ||
    parseAttemptExecutionTimeoutControlRequest({
      formatVersion: value.formatVersion,
      operation: value.operation,
      requestId: value.requestId,
      attemptId: value.attemptId,
      jobId: value.jobId,
      ownershipFence: value.ownershipFence,
      timeoutMs: value.timeoutMs,
      requestedAt: value.requestedAt,
    }) === undefined ||
    value.outcome !== "termination_unconfirmed" ||
    (value.signalDeliveredAt !== null &&
      !isExactUtcInstant(value.signalDeliveredAt)) ||
    !isExactUtcInstant(value.observedAt)
  ) {
    return undefined;
  }
  return value as unknown as AttemptExecutionTimeoutControlAcknowledgement;
}

export async function publishAttemptExecutionTimeoutControlRequest(
  path: string,
  request: AttemptExecutionTimeoutControlRequest,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(request));
}

export async function readAttemptExecutionTimeoutControlRequest(
  path: string,
): Promise<AttemptExecutionTimeoutControlRequest | undefined> {
  try {
    return parseAttemptExecutionTimeoutControlRequest(
      JSON.parse(await readFile(path, "utf8")),
    );
  } catch {
    return undefined;
  }
}

export async function publishAttemptExecutionTimeoutControlAcknowledgement(
  path: string,
  acknowledgement: AttemptExecutionTimeoutControlAcknowledgement,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(acknowledgement));
}

export async function readAttemptExecutionTimeoutControlAcknowledgement(
  path: string,
): Promise<AttemptExecutionTimeoutControlAcknowledgement | undefined> {
  try {
    return parseAttemptExecutionTimeoutControlAcknowledgement(
      JSON.parse(await readFile(path, "utf8")),
    );
  } catch {
    return undefined;
  }
}

export async function readAttemptCancellationControlAcknowledgement(
  path: string,
): Promise<AttemptCancellationControlAcknowledgement | undefined> {
  try {
    return parseAttemptCancellationControlAcknowledgement(
      JSON.parse(await readFile(path, "utf8")),
    );
  } catch {
    return undefined;
  }
}

export async function publishTerminalAttemptPacket(
  path: string,
  packet: TerminalAttemptPacket,
): Promise<void> {
  await writePrivateAtomic(path, JSON.stringify(packet));
}

export async function observeTerminalAttemptPacket(
  path: string,
): Promise<AttemptRuntimeRecordObservation<TerminalAttemptPacket>> {
  return readBoundedPrivateRecord(path, parseTerminalAttemptPacket);
}

export async function readTerminalAttemptPacket(
  path: string,
): Promise<TerminalAttemptPacket | undefined> {
  const observation = await observeTerminalAttemptPacket(path);
  return observation.status === "valid" ? observation.record : undefined;
}

export function isTerminalPacketFileName(name: string): boolean {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.terminal\.json$/u.test(
    name,
  );
}
