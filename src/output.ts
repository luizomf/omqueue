import { createHash } from "node:crypto";
import { chmod, mkdir, open, unlink } from "node:fs/promises";
import {
  closeSync,
  constants as fsConstants,
  fstatSync,
  lstatSync,
  openSync,
  readSync,
  unlinkSync,
  type BigIntStats,
  type WriteStream,
} from "node:fs";
import { join } from "node:path";
import { TextDecoder } from "node:util";
import { QueueDiagnosticError } from "./diagnostic.js";

export const OUTPUT_FIRST_BYTES = 2 * 1024;
export const OUTPUT_TAIL_BYTES = 6 * 1024;
export const OUTPUT_READ_CHUNK_BYTES = 64 * 1024;
export const OUTPUT_ARTIFACT_DIRECTORY_NAME = "artifacts";

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });

export type LosslessOutputPayload =
  | { readonly encoding: "utf8"; readonly text: string }
  | { readonly encoding: "base64"; readonly base64: string };

export interface ArtifactRetentionView {
  readonly availability: "available" | "expired";
  readonly sha256: string | null;
  readonly expiresAt: string | null;
  readonly expiredAt: string | null;
}

export interface OutputView extends ArtifactRetentionView {
  readonly artifactId: string;
  readonly totalBytes: number;
  readonly omittedBytes: number;
  readonly first: LosslessOutputPayload;
  readonly tail: LosslessOutputPayload;
}

export interface AttemptOutput {
  readonly stdout: OutputView;
  readonly stderr: OutputView;
}

export interface OutputReadResult extends ArtifactRetentionView {
  readonly artifactId: string;
  readonly startByte: number;
  /** The exclusive byte end of payload and the next zero-based cursor. */
  readonly endByte: number;
  readonly totalBytes: number;
  readonly nextCursor: number;
  readonly payload: LosslessOutputPayload;
  readonly nextAction: string;
}

export interface AttemptOutputArtifactIds {
  readonly stdout: string;
  readonly stderr: string;
}

export interface AttemptOutputArtifactPaths {
  readonly stdout: { readonly artifactId: string; readonly path: string };
  readonly stderr: { readonly artifactId: string; readonly path: string };
}

export interface TerminalOutputArtifact {
  readonly artifactId: string;
  readonly totalBytes: number;
  readonly sha256?: string;
}

export interface TerminalAttemptOutput {
  readonly stdout: TerminalOutputArtifact;
  readonly stderr: TerminalOutputArtifact;
}

export interface OutputArtifactMetadata {
  readonly totalBytes: number;
  readonly sha256: string;
}

export type TerminalOutputArtifactInspection =
  | { readonly status: "valid"; readonly metadata: OutputArtifactMetadata }
  | { readonly status: "retryable" }
  | { readonly status: "permanently-invalid" };

function artifactUnavailable(
  artifactId: string,
  reason: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "OUTPUT_ARTIFACT_UNAVAILABLE",
    message: "Output artifact bytes are not safely readable.",
    evidence: { artifactId, reason },
    nextAction:
      "Inspect the owning Job through 'omqueue job inspect' and retry the Output read after repairing Queue-owned artifact state.",
  });
}

function artifactFileName(artifactId: string): string {
  return `${createHash("sha256").update(artifactId, "utf8").digest("hex")}.output`;
}

export function outputArtifactDirectory(stateRoot: string): string {
  return join(stateRoot, OUTPUT_ARTIFACT_DIRECTORY_NAME);
}

export function outputArtifactPath(
  stateRoot: string,
  artifactId: string,
): string {
  return join(outputArtifactDirectory(stateRoot), artifactFileName(artifactId));
}

export async function ensureOutputArtifactDirectory(
  stateRoot: string,
): Promise<string> {
  const directory = outputArtifactDirectory(stateRoot);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  await chmod(directory, 0o700);
  return directory;
}

export async function prepareOutputArtifactPaths(
  stateRoot: string,
  artifacts: AttemptOutputArtifactIds,
): Promise<AttemptOutputArtifactPaths> {
  await ensureOutputArtifactDirectory(stateRoot);
  const paths: AttemptOutputArtifactPaths = {
    stdout: {
      artifactId: artifacts.stdout,
      path: outputArtifactPath(stateRoot, artifacts.stdout),
    },
    stderr: {
      artifactId: artifacts.stderr,
      path: outputArtifactPath(stateRoot, artifacts.stderr),
    },
  };
  return paths;
}

export async function createPrivateOutputCapture(
  path: string,
): Promise<WriteStream> {
  const handle = await open(path, "wx", 0o600);
  try {
    await handle.chmod(0o600);
    return handle.createWriteStream({ autoClose: true });
  } catch (error) {
    await handle.close().catch(() => undefined);
    throw error;
  }
}

export function encodeLosslessOutput(bytes: Uint8Array): LosslessOutputPayload {
  try {
    return { encoding: "utf8", text: utf8Decoder.decode(bytes) };
  } catch {
    return {
      encoding: "base64",
      base64: Buffer.from(bytes).toString("base64"),
    };
  }
}

function openReadableArtifact(
  stateRoot: string,
  artifactId: string,
  terminalBytes: number | null,
  allowMissingEmpty: boolean,
): { readonly descriptor?: number; readonly totalBytes: number } {
  const path = outputArtifactPath(stateRoot, artifactId);
  let descriptor: number;
  try {
    descriptor = openSync(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch (error) {
    const code =
      error instanceof Error && "code" in error
        ? (error as NodeJS.ErrnoException).code
        : undefined;
    if (
      code === "ENOENT" &&
      (terminalBytes === null || (allowMissingEmpty && terminalBytes === 0))
    ) {
      return { totalBytes: terminalBytes ?? 0 };
    }
    throw artifactUnavailable(artifactId, code ?? "artifact open failed");
  }

  let metadata: ReturnType<typeof fstatSync>;
  try {
    metadata = fstatSync(descriptor);
  } catch (error) {
    closeSync(descriptor);
    const code =
      error instanceof Error && "code" in error
        ? (error as NodeJS.ErrnoException).code
        : undefined;
    throw artifactUnavailable(artifactId, code ?? "artifact stat failed");
  }
  const actualMode = metadata.mode & 0o7777;
  if (
    !metadata.isFile() ||
    metadata.uid !== process.getuid?.() ||
    actualMode !== 0o600 ||
    !Number.isSafeInteger(metadata.size)
  ) {
    closeSync(descriptor);
    throw artifactUnavailable(
      artifactId,
      "artifact is not a private regular file",
    );
  }
  if (terminalBytes !== null && metadata.size !== terminalBytes) {
    closeSync(descriptor);
    throw artifactUnavailable(
      artifactId,
      "artifact size differs from terminal evidence",
    );
  }
  return { descriptor, totalBytes: metadata.size };
}

export function inspectOutputArtifact(
  stateRoot: string,
  artifactId: string,
  terminalBytes: number | null,
  allowMissingEmpty = false,
): OutputArtifactMetadata {
  const opened = openReadableArtifact(
    stateRoot,
    artifactId,
    terminalBytes,
    allowMissingEmpty,
  );
  try {
    const hash = createHash("sha256");
    if (opened.descriptor !== undefined) {
      const before = fstatSync(opened.descriptor, { bigint: true });
      const buffer = Buffer.allocUnsafe(64 * 1024);
      let position = 0;
      while (position < opened.totalBytes) {
        const length = Math.min(buffer.length, opened.totalBytes - position);
        const bytesRead = readSync(
          opened.descriptor,
          buffer,
          0,
          length,
          position,
        );
        if (bytesRead === 0) {
          throw artifactUnavailable(artifactId, "artifact ended during digest");
        }
        hash.update(buffer.subarray(0, bytesRead));
        position += bytesRead;
      }
      const after = fstatSync(opened.descriptor, { bigint: true });
      if (
        before.dev !== after.dev ||
        before.ino !== after.ino ||
        before.size !== after.size ||
        before.ctimeNs !== after.ctimeNs ||
        before.mtimeNs !== after.mtimeNs ||
        after.size !== BigInt(opened.totalBytes)
      ) {
        throw artifactUnavailable(artifactId, "artifact changed during digest");
      }
    }
    return { totalBytes: opened.totalBytes, sha256: hash.digest("hex") };
  } finally {
    if (opened.descriptor !== undefined) closeSync(opened.descriptor);
  }
}

export function inspectTerminalOutputArtifact(
  stateRoot: string,
  artifactId: string,
  expectedBytes: number,
  expectedSha256?: string,
): TerminalOutputArtifactInspection {
  const path = outputArtifactPath(stateRoot, artifactId);
  let descriptor: number | undefined;
  try {
    const expectedOwner = process.getuid?.();
    let initialPath: BigIntStats;
    try {
      initialPath = lstatSync(path, { bigint: true });
    } catch {
      return { status: "retryable" };
    }
    if (
      !initialPath.isFile() ||
      initialPath.isSymbolicLink() ||
      (initialPath.mode & 0o7777n) !== 0o600n ||
      (expectedOwner !== undefined &&
        initialPath.uid !== BigInt(expectedOwner)) ||
      initialPath.nlink !== 1n ||
      initialPath.size > BigInt(Number.MAX_SAFE_INTEGER)
    ) {
      return { status: "permanently-invalid" };
    }
    if (initialPath.size !== BigInt(expectedBytes)) {
      return {
        status:
          initialPath.size < BigInt(expectedBytes)
            ? "retryable"
            : "permanently-invalid",
      };
    }

    try {
      descriptor = openSync(
        path,
        fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW,
      );
    } catch (error) {
      const code =
        error instanceof Error && "code" in error
          ? (error as NodeJS.ErrnoException).code
          : undefined;
      return {
        status: code === "ELOOP" ? "permanently-invalid" : "retryable",
      };
    }

    const before = fstatSync(descriptor, { bigint: true });
    if (
      !before.isFile() ||
      (before.mode & 0o7777n) !== 0o600n ||
      (expectedOwner !== undefined && before.uid !== BigInt(expectedOwner)) ||
      before.nlink !== 1n ||
      before.size > BigInt(Number.MAX_SAFE_INTEGER)
    ) {
      return { status: "permanently-invalid" };
    }
    if (
      before.dev !== initialPath.dev ||
      before.ino !== initialPath.ino ||
      before.size !== initialPath.size ||
      before.ctimeNs !== initialPath.ctimeNs ||
      before.mtimeNs !== initialPath.mtimeNs
    ) {
      return { status: "retryable" };
    }

    const hash = createHash("sha256");
    const buffer = Buffer.allocUnsafe(64 * 1024);
    let position = 0;
    while (position < expectedBytes) {
      const bytesRead = readSync(
        descriptor,
        buffer,
        0,
        Math.min(buffer.length, expectedBytes - position),
        position,
      );
      if (bytesRead === 0) return { status: "retryable" };
      hash.update(buffer.subarray(0, bytesRead));
      position += bytesRead;
    }

    const after = fstatSync(descriptor, { bigint: true });
    const pathAfter = lstatSync(path, { bigint: true });
    if (
      !pathAfter.isFile() ||
      pathAfter.isSymbolicLink() ||
      (pathAfter.mode & 0o7777n) !== 0o600n ||
      (expectedOwner !== undefined &&
        pathAfter.uid !== BigInt(expectedOwner)) ||
      pathAfter.nlink !== 1n
    ) {
      return { status: "permanently-invalid" };
    }
    if (
      before.dev !== after.dev ||
      before.ino !== after.ino ||
      after.dev !== pathAfter.dev ||
      after.ino !== pathAfter.ino ||
      before.size !== after.size ||
      before.ctimeNs !== after.ctimeNs ||
      before.mtimeNs !== after.mtimeNs ||
      after.size !== BigInt(position)
    ) {
      return { status: "retryable" };
    }

    const sha256 = hash.digest("hex");
    if (expectedSha256 !== undefined && expectedSha256 !== sha256) {
      return { status: "permanently-invalid" };
    }
    return {
      status: "valid",
      metadata: { totalBytes: position, sha256 },
    };
  } catch {
    return { status: "retryable" };
  } finally {
    if (descriptor !== undefined) closeSync(descriptor);
  }
}

export async function removeOutputArtifactBytes(
  stateRoot: string,
  artifactId: string,
): Promise<void> {
  try {
    await unlink(outputArtifactPath(stateRoot, artifactId));
  } catch (error) {
    if (!(
      error instanceof Error &&
      "code" in error &&
      error.code === "ENOENT"
    )) {
      throw error;
    }
  }
}

export function removeOutputArtifactBytesSync(
  stateRoot: string,
  artifactId: string,
): void {
  try {
    unlinkSync(outputArtifactPath(stateRoot, artifactId));
  } catch (error) {
    if (!(
      error instanceof Error &&
      "code" in error &&
      error.code === "ENOENT"
    )) {
      throw error;
    }
  }
}

function readExact(
  descriptor: number,
  artifactId: string,
  position: number,
  length: number,
): Buffer {
  const bytes = Buffer.alloc(length);
  let offset = 0;
  while (offset < length) {
    const bytesRead = readSync(
      descriptor,
      bytes,
      offset,
      length - offset,
      position + offset,
    );
    if (bytesRead === 0) {
      throw artifactUnavailable(artifactId, "artifact ended during read");
    }
    offset += bytesRead;
  }
  return bytes;
}

export function readOutputView(
  stateRoot: string,
  artifactId: string,
  terminalBytes: number | null,
  allowMissingEmpty = false,
  retention: ArtifactRetentionView = {
    availability: "available",
    sha256: null,
    expiresAt: null,
    expiredAt: null,
  },
): OutputView {
  const opened = openReadableArtifact(
    stateRoot,
    artifactId,
    terminalBytes,
    allowMissingEmpty,
  );
  try {
    const firstBytes = Math.min(opened.totalBytes, OUTPUT_FIRST_BYTES);
    const tailStart = Math.max(
      firstBytes,
      opened.totalBytes - OUTPUT_TAIL_BYTES,
    );
    const tailBytes = opened.totalBytes - tailStart;
    const first =
      opened.descriptor === undefined
        ? Buffer.alloc(0)
        : readExact(opened.descriptor, artifactId, 0, firstBytes);
    const tail =
      opened.descriptor === undefined
        ? Buffer.alloc(0)
        : readExact(opened.descriptor, artifactId, tailStart, tailBytes);
    return {
      artifactId,
      totalBytes: opened.totalBytes,
      omittedBytes: tailStart - firstBytes,
      first: encodeLosslessOutput(first),
      tail: encodeLosslessOutput(tail),
      ...retention,
    };
  } finally {
    if (opened.descriptor !== undefined) closeSync(opened.descriptor);
  }
}

export function expiredOutputView(
  artifactId: string,
  totalBytes: number,
  sha256: string,
  expiresAt: string,
  expiredAt: string,
): OutputView {
  const empty = encodeLosslessOutput(Buffer.alloc(0));
  return {
    artifactId,
    totalBytes,
    omittedBytes: totalBytes,
    first: empty,
    tail: empty,
    availability: "expired",
    sha256,
    expiresAt,
    expiredAt,
  };
}

export function readOutputChunk(
  stateRoot: string,
  artifactId: string,
  cursor: number,
  terminalBytes: number | null,
  allowMissingEmpty = false,
  retention: ArtifactRetentionView = {
    availability: "available",
    sha256: null,
    expiresAt: null,
    expiredAt: null,
  },
): OutputReadResult {
  const opened = openReadableArtifact(
    stateRoot,
    artifactId,
    terminalBytes,
    allowMissingEmpty,
  );
  try {
    if (cursor > opened.totalBytes) {
      throw new QueueDiagnosticError({
        code: "OUTPUT_CURSOR_OUT_OF_RANGE",
        message: "Output byte cursor is beyond the currently available bytes.",
        evidence: {
          artifactId,
          cursor,
          totalBytes: opened.totalBytes,
        },
        nextAction: `Retry 'omqueue output read ${artifactId} --cursor ${opened.totalBytes}' from the currently available byte endpoint.`,
      });
    }
    const endByte = Math.min(
      cursor + OUTPUT_READ_CHUNK_BYTES,
      opened.totalBytes,
    );
    const bytes =
      opened.descriptor === undefined
        ? Buffer.alloc(0)
        : readExact(opened.descriptor, artifactId, cursor, endByte - cursor);
    const nextRequest = {
      protocolVersion: 1,
      operation: "output read",
      artifactId,
      cursor: endByte,
    };
    return {
      artifactId,
      startByte: cursor,
      endByte,
      totalBytes: opened.totalBytes,
      nextCursor: endByte,
      payload: encodeLosslessOutput(bytes),
      ...retention,
      nextAction:
        endByte < opened.totalBytes
          ? `Send ${JSON.stringify(nextRequest)} on a new connection to read the next Output chunk.`
          : `The read reached the currently available byte endpoint; repeat ${JSON.stringify(nextRequest)} later to check for additional bytes.`,
    };
  } finally {
    if (opened.descriptor !== undefined) closeSync(opened.descriptor);
  }
}
