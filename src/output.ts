import { createHash } from "node:crypto";
import { chmod, mkdir, open, stat } from "node:fs/promises";
import {
  closeSync,
  constants as fsConstants,
  fstatSync,
  openSync,
  readSync,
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

export interface OutputView {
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

export interface OutputReadResult {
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

export interface TerminalAttemptOutput {
  readonly stdout: { readonly artifactId: string; readonly totalBytes: number };
  readonly stderr: { readonly artifactId: string; readonly totalBytes: number };
}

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

export async function outputFileByteLength(path: string): Promise<number> {
  const metadata = await stat(path);
  if (!metadata.isFile() || !Number.isSafeInteger(metadata.size)) {
    throw new Error("Output artifact size is not a safe integer file size");
  }
  return metadata.size;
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
    };
  } finally {
    if (opened.descriptor !== undefined) closeSync(opened.descriptor);
  }
}

export function readOutputChunk(
  stateRoot: string,
  artifactId: string,
  cursor: number,
  terminalBytes: number | null,
  allowMissingEmpty = false,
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
      nextAction:
        endByte < opened.totalBytes
          ? `Send ${JSON.stringify(nextRequest)} on a new connection to read the next Output chunk.`
          : `The read reached the currently available byte endpoint; repeat ${JSON.stringify(nextRequest)} later to check for additional bytes.`,
    };
  } finally {
    if (opened.descriptor !== undefined) closeSync(opened.descriptor);
  }
}
