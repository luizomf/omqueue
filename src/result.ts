import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import {
  closeSync,
  constants as fsConstants,
  fstatSync,
  lstatSync,
  openSync,
  readSync,
  rmdirSync,
  unlinkSync,
  type BigIntStats,
  type Stats,
} from "node:fs";
import {
  chmod,
  lstat,
  mkdir,
  open,
  opendir,
  rmdir,
  unlink,
  type FileHandle,
} from "node:fs/promises";
import { join } from "node:path";
import { outputArtifactDirectory } from "./output.js";

const RESULT_FILE_NAME = "result";
const RESULT_STAGING_FILE_NAME = `${RESULT_FILE_NAME}.atomic`;
const MAX_VALID_RESULT_PUBLICATION_ENTRIES = 2;
// Runs with the publication directory as cwd and the parent's descriptor for
// it as fd 3. Refusing unless both name the same directory pins removal to the
// opened directory, like unlinkat, even if its path is replaced meanwhile.
const REMOVE_RESULT_PUBLICATION_SCRIPT = String.raw`
const fs = require("node:fs");
const pinned = fs.fstatSync(3, { bigint: true });
const current = fs.lstatSync(".", { bigint: true });
if (!pinned.isDirectory() || pinned.dev !== current.dev || pinned.ino !== current.ino) process.exit(2);
const names = fs.readdirSync(".");
if (names.length > 2 || names.some((name) => name !== "result" && name !== "result.atomic")) process.exit(2);
for (const name of names) {
  const metadata = fs.lstatSync(name, { bigint: true });
  if (!metadata.isFile() || metadata.isSymbolicLink() || metadata.uid !== BigInt(process.getuid?.() ?? -1) || (metadata.mode & 0o7777n) !== 0o600n || metadata.nlink !== 1n) process.exit(2);
}
for (const name of names) fs.unlinkSync(name);
`;

export interface ResultArtifactReference {
  readonly artifactId: string;
  readonly totalBytes: number;
  readonly sha256: string;
}

export type DurableResultArtifactInspection =
  | { readonly status: "valid" }
  | { readonly status: "retryable" }
  | { readonly status: "permanently-invalid" };

export interface ResultArtifactView extends ResultArtifactReference {
  readonly availability: "available" | "expired";
  readonly expiresAt: string;
  readonly expiredAt: string | null;
}

export interface ResultPlaceholderIdentity {
  readonly device: string;
  readonly inode: string;
  readonly changedAtNanoseconds: string;
  readonly modifiedAtNanoseconds: string;
}

export interface AttemptResultArtifactPath {
  readonly artifactId: string;
  readonly path: string;
  readonly stagingPath: string;
  readonly publicationDirectory: string;
  readonly placeholder: ResultPlaceholderIdentity;
  readonly staging: ResultPlaceholderIdentity;
}

export type ResultPublicationValidation =
  | { readonly valid: true; readonly result: ResultArtifactReference | null }
  | { readonly valid: false; readonly reason: "limit_exceeded" }
  | {
      readonly valid: false;
      readonly reason: "invalid";
      readonly diagnostic: string;
    };

type PrivateResultValidation =
  | { readonly status: "valid"; readonly result: ResultArtifactReference }
  | { readonly status: "limit_exceeded" }
  | { readonly status: "invalid" };

type ResultPublicationDirectoryState = "absent" | "published" | "invalid";

function resultArtifactDirectoryName(artifactId: string): string {
  return `${createHash("sha256").update(artifactId, "utf8").digest("hex")}.result`;
}

export function resultArtifactDirectory(
  stateRoot: string,
  artifactId: string,
): string {
  return join(
    outputArtifactDirectory(stateRoot),
    resultArtifactDirectoryName(artifactId),
  );
}

export function resultArtifactPath(
  stateRoot: string,
  artifactId: string,
): string {
  return join(resultArtifactDirectory(stateRoot, artifactId), RESULT_FILE_NAME);
}

function placeholderIdentity(metadata: BigIntStats): ResultPlaceholderIdentity {
  return {
    device: metadata.dev.toString(),
    inode: metadata.ino.toString(),
    changedAtNanoseconds: metadata.ctimeNs.toString(),
    modifiedAtNanoseconds: metadata.mtimeNs.toString(),
  };
}

function isPrivateDirectory(metadata: Stats): boolean {
  const uid = process.getuid?.();
  return (
    uid !== undefined &&
    metadata.isDirectory() &&
    !metadata.isSymbolicLink() &&
    metadata.uid === uid &&
    (metadata.mode & 0o7777) === 0o700
  );
}

function isPrivateRegularFile(metadata: BigIntStats): boolean {
  const uid = process.getuid?.();
  return (
    uid !== undefined &&
    metadata.isFile() &&
    !metadata.isSymbolicLink() &&
    metadata.uid === BigInt(uid) &&
    (metadata.mode & 0o7777n) === 0o600n &&
    metadata.nlink === 1n &&
    metadata.size <= BigInt(Number.MAX_SAFE_INTEGER)
  );
}

function sameFile(
  left: { readonly dev: bigint; readonly ino: bigint },
  right: { readonly dev: bigint; readonly ino: bigint },
): boolean {
  return left.dev === right.dev && left.ino === right.ino;
}

function unchangedPlaceholder(
  metadata: BigIntStats,
  expected: ResultPlaceholderIdentity,
): boolean {
  return (
    metadata.dev.toString() === expected.device &&
    metadata.ino.toString() === expected.inode &&
    metadata.ctimeNs.toString() === expected.changedAtNanoseconds &&
    metadata.mtimeNs.toString() === expected.modifiedAtNanoseconds &&
    metadata.size === 0n &&
    metadata.isFile() &&
    !metadata.isSymbolicLink() &&
    metadata.uid === BigInt(process.getuid?.() ?? -1) &&
    (metadata.mode & 0o7777n) === 0o600n &&
    metadata.nlink === 1n
  );
}

async function inspectResultPublicationDirectory(
  publicationDirectory: string,
): Promise<ResultPublicationDirectoryState> {
  const directory = await opendir(publicationDirectory, {
    bufferSize: MAX_VALID_RESULT_PUBLICATION_ENTRIES + 1,
  });
  let hasResult = false;
  let hasStaging = false;
  let entryCount = 0;
  try {
    for (;;) {
      const entry = await directory.read();
      if (entry === null) break;
      entryCount += 1;
      if (entryCount > MAX_VALID_RESULT_PUBLICATION_ENTRIES) return "invalid";
      if (entry.name === RESULT_FILE_NAME && !hasResult) {
        hasResult = true;
      } else if (entry.name === RESULT_STAGING_FILE_NAME && !hasStaging) {
        hasStaging = true;
      } else {
        return "invalid";
      }
    }
  } finally {
    await directory.close();
  }
  if (hasResult && hasStaging) return "absent";
  if (hasResult) return "published";
  return "invalid";
}

async function readPrivateResult(
  publicationDirectory: string,
  path: string,
  artifactId: string,
  resultArtifactByteLimit: number,
): Promise<PrivateResultValidation> {
  const directoryMetadata = await lstat(publicationDirectory);
  if (!isPrivateDirectory(directoryMetadata)) return { status: "invalid" };

  let handle;
  try {
    handle = await open(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch {
    return { status: "invalid" };
  }
  try {
    const before = await handle.stat({ bigint: true });
    if (!isPrivateRegularFile(before)) return { status: "invalid" };
    const pathBefore = await lstat(path, { bigint: true });
    if (!sameFile(before, pathBefore)) return { status: "invalid" };

    if (before.size > BigInt(resultArtifactByteLimit)) {
      const after = await handle.stat({ bigint: true });
      const pathAfter = await lstat(path, { bigint: true });
      if (
        !sameFile(before, after) ||
        !sameFile(after, pathAfter) ||
        before.size !== after.size ||
        before.ctimeNs !== after.ctimeNs ||
        before.mtimeNs !== after.mtimeNs ||
        after.size > BigInt(Number.MAX_SAFE_INTEGER)
      ) {
        return { status: "invalid" };
      }
      return { status: "limit_exceeded" };
    }

    const hash = createHash("sha256");
    const buffer = Buffer.allocUnsafe(64 * 1024);
    let position = 0;
    for (;;) {
      const { bytesRead } = await handle.read(
        buffer,
        0,
        buffer.length,
        position,
      );
      if (bytesRead === 0) break;
      hash.update(buffer.subarray(0, bytesRead));
      position += bytesRead;
    }

    const after = await handle.stat({ bigint: true });
    const pathAfter = await lstat(path, { bigint: true });
    if (
      !sameFile(before, after) ||
      !sameFile(after, pathAfter) ||
      before.size !== after.size ||
      before.ctimeNs !== after.ctimeNs ||
      before.mtimeNs !== after.mtimeNs ||
      BigInt(position) !== after.size ||
      after.size > BigInt(Number.MAX_SAFE_INTEGER)
    ) {
      return { status: "invalid" };
    }
    return {
      status: "valid",
      result: {
        artifactId,
        totalBytes: Number(after.size),
        sha256: hash.digest("hex"),
      },
    };
  } finally {
    await handle.close();
  }
}

export async function prepareResultArtifactPath(
  stateRoot: string,
  artifactId: string,
): Promise<AttemptResultArtifactPath> {
  const artifactRoot = outputArtifactDirectory(stateRoot);
  await mkdir(artifactRoot, { recursive: true, mode: 0o700 });
  await chmod(artifactRoot, 0o700);
  const publicationDirectory = resultArtifactDirectory(stateRoot, artifactId);
  await mkdir(publicationDirectory, { mode: 0o700 });
  await chmod(publicationDirectory, 0o700);
  const path = resultArtifactPath(stateRoot, artifactId);
  const stagingPath = join(publicationDirectory, RESULT_STAGING_FILE_NAME);
  const createPlaceholder = async (placeholderPath: string): Promise<void> => {
    const handle = await open(placeholderPath, "wx", 0o600);
    try {
      await handle.chmod(0o600);
      await handle.sync();
    } finally {
      await handle.close();
    }
  };
  await createPlaceholder(path);
  await createPlaceholder(stagingPath);
  const [placeholder, staging] = await Promise.all([
    lstat(path, { bigint: true }),
    lstat(stagingPath, { bigint: true }),
  ]);
  return {
    artifactId,
    path,
    stagingPath,
    publicationDirectory,
    placeholder: placeholderIdentity(placeholder),
    staging: placeholderIdentity(staging),
  };
}

export async function validateResultPublication(
  publication: AttemptResultArtifactPath,
  resultArtifactByteLimit: number,
): Promise<ResultPublicationValidation> {
  try {
    const directoryMetadata = await lstat(publication.publicationDirectory);
    if (!isPrivateDirectory(directoryMetadata)) {
      return {
        valid: false,
        reason: "invalid",
        diagnostic: "Result publication directory is not owner-private.",
      };
    }
    const directoryState = await inspectResultPublicationDirectory(
      publication.publicationDirectory,
    );
    if (directoryState === "absent") {
      const [placeholder, staging] = await Promise.all([
        lstat(publication.path, { bigint: true }),
        lstat(publication.stagingPath, { bigint: true }),
      ]);
      if (
        unchangedPlaceholder(placeholder, publication.placeholder) &&
        unchangedPlaceholder(staging, publication.staging)
      ) {
        return { valid: true, result: null };
      }
      return {
        valid: false,
        reason: "invalid",
        diagnostic:
          "Result publication left a partial or non-atomic artifact entry.",
      };
    }
    if (directoryState !== "published") {
      return {
        valid: false,
        reason: "invalid",
        diagnostic:
          "Result publication left a partial or misplaced artifact entry.",
      };
    }
    const metadata = await lstat(publication.path, { bigint: true });
    if (
      metadata.dev.toString() !== publication.staging.device ||
      metadata.ino.toString() !== publication.staging.inode
    ) {
      return {
        valid: false,
        reason: "invalid",
        diagnostic:
          "Result artifact did not atomically replace the publication path from its supervisor-owned staging file.",
      };
    }
    const validation = await readPrivateResult(
      publication.publicationDirectory,
      publication.path,
      publication.artifactId,
      resultArtifactByteLimit,
    );
    if (validation.status === "invalid") {
      return {
        valid: false,
        reason: "invalid",
        diagnostic:
          "Result artifact is not a stable owner-private regular file.",
      };
    }
    if (validation.status === "limit_exceeded") {
      return { valid: false, reason: "limit_exceeded" };
    }
    return { valid: true, result: validation.result };
  } catch {
    return {
      valid: false,
      reason: "invalid",
      diagnostic: "Result publication path is missing or mechanically unsafe.",
    };
  }
}

export async function inspectUnattachedResultPublication(
  stateRoot: string,
  artifactId: string,
  resultArtifactByteLimit: number,
): Promise<ResultPublicationValidation> {
  const publicationDirectory = resultArtifactDirectory(stateRoot, artifactId);
  const path = resultArtifactPath(stateRoot, artifactId);
  const stagingPath = join(publicationDirectory, RESULT_STAGING_FILE_NAME);
  try {
    const directoryMetadata = await lstat(publicationDirectory);
    if (!isPrivateDirectory(directoryMetadata)) {
      return {
        valid: false,
        reason: "invalid",
        diagnostic: "Result publication directory is not owner-private.",
      };
    }
    const directoryState =
      await inspectResultPublicationDirectory(publicationDirectory);
    if (directoryState === "published") {
      const validation = await readPrivateResult(
        publicationDirectory,
        path,
        artifactId,
        resultArtifactByteLimit,
      );
      if (validation.status === "valid") {
        return { valid: true, result: validation.result };
      }
      return validation.status === "limit_exceeded"
        ? { valid: false, reason: "limit_exceeded" }
        : {
            valid: false,
            reason: "invalid",
            diagnostic:
              "Unattached Result artifact is not a stable owner-private regular file.",
          };
    }
    if (directoryState === "absent") {
      const [placeholder, staging] = await Promise.all([
        lstat(path, { bigint: true }),
        lstat(stagingPath, { bigint: true }),
      ]);
      if (
        isPrivateRegularFile(placeholder) &&
        isPrivateRegularFile(staging) &&
        placeholder.size === 0n &&
        staging.size === 0n
      ) {
        return { valid: true, result: null };
      }
    }
    return {
      valid: false,
      reason: "invalid",
      diagnostic: "Unattached Result publication is mechanically unsafe.",
    };
  } catch {
    return {
      valid: false,
      reason: "invalid",
      diagnostic: "Unattached Result publication is missing or unsafe.",
    };
  }
}

export async function removeUnattachedResultPublicationIfSafe(
  stateRoot: string,
  artifactId: string,
): Promise<boolean> {
  const publicationDirectory = resultArtifactDirectory(stateRoot, artifactId);
  let handle: FileHandle | undefined;
  try {
    handle = await open(
      publicationDirectory,
      fsConstants.O_RDONLY | fsConstants.O_DIRECTORY | fsConstants.O_NOFOLLOW,
    );
    const directoryMetadata = await handle.stat({ bigint: true });
    if (
      !directoryMetadata.isDirectory() ||
      directoryMetadata.uid !== BigInt(process.getuid?.() ?? -1) ||
      (directoryMetadata.mode & 0o7777n) !== 0o700n
    ) {
      return false;
    }
    const directoryDescriptor = handle.fd;
    const removed = await new Promise<boolean>((resolve) => {
      const child = spawn(
        process.execPath,
        ["-e", REMOVE_RESULT_PUBLICATION_SCRIPT],
        {
          cwd: publicationDirectory,
          env: {},
          stdio: ["ignore", "ignore", "ignore", directoryDescriptor],
        },
      );
      child.once("error", () => resolve(false));
      child.once("close", (code) => resolve(code === 0));
    });
    if (!removed) return false;
    const currentDirectory = await lstat(publicationDirectory, {
      bigint: true,
    }).catch(() => undefined);
    if (
      currentDirectory !== undefined &&
      sameFile(directoryMetadata, currentDirectory)
    ) {
      await rmdir(publicationDirectory);
    }
    return true;
  } catch (error) {
    // Nothing remains to remove when the publication directory is absent.
    return (
      handle === undefined && (error as { code?: unknown }).code === "ENOENT"
    );
  } finally {
    await handle?.close().catch(() => undefined);
  }
}

export async function removeAbsentResultPublication(
  publication: AttemptResultArtifactPath,
): Promise<void> {
  if (
    (await inspectResultPublicationDirectory(
      publication.publicationDirectory,
    )) !== "absent"
  ) {
    return;
  }
  const [placeholder, staging] = await Promise.all([
    lstat(publication.path, { bigint: true }),
    lstat(publication.stagingPath, { bigint: true }),
  ]);
  if (
    !unchangedPlaceholder(placeholder, publication.placeholder) ||
    !unchangedPlaceholder(staging, publication.staging)
  ) {
    return;
  }
  await Promise.all([
    unlink(publication.path),
    unlink(publication.stagingPath),
  ]);
  await rmdir(publication.publicationDirectory);
}

export async function removeResultArtifactBytes(
  stateRoot: string,
  artifactId: string,
): Promise<void> {
  const directory = resultArtifactDirectory(stateRoot, artifactId);
  for (const path of [
    resultArtifactPath(stateRoot, artifactId),
    join(directory, RESULT_STAGING_FILE_NAME),
  ]) {
    try {
      await unlink(path);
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
  await rmdir(directory).catch(() => undefined);
}

export function removeResultArtifactBytesSync(
  stateRoot: string,
  artifactId: string,
): void {
  const directory = resultArtifactDirectory(stateRoot, artifactId);
  for (const path of [
    resultArtifactPath(stateRoot, artifactId),
    join(directory, RESULT_STAGING_FILE_NAME),
  ]) {
    try {
      unlinkSync(path);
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
  try {
    rmdirSync(directory);
  } catch {
    // Empty publication-directory cleanup is best effort after bytes are gone.
  }
}

export function inspectDurableResultArtifact(
  stateRoot: string,
  expected: ResultArtifactReference,
): DurableResultArtifactInspection {
  const directory = resultArtifactDirectory(stateRoot, expected.artifactId);
  const path = resultArtifactPath(stateRoot, expected.artifactId);
  let descriptor: number | undefined;
  try {
    let directoryMetadata: Stats;
    try {
      directoryMetadata = lstatSync(directory);
    } catch {
      return { status: "retryable" };
    }
    if (!isPrivateDirectory(directoryMetadata)) {
      return { status: "permanently-invalid" };
    }

    let initialPath: BigIntStats;
    try {
      initialPath = lstatSync(path, { bigint: true });
    } catch {
      return { status: "retryable" };
    }
    if (!isPrivateRegularFile(initialPath)) {
      return { status: "permanently-invalid" };
    }
    if (initialPath.size !== BigInt(expected.totalBytes)) {
      return {
        status:
          initialPath.size < BigInt(expected.totalBytes)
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
    if (!isPrivateRegularFile(before)) {
      return { status: "permanently-invalid" };
    }
    if (
      !sameFile(before, initialPath) ||
      before.size !== initialPath.size ||
      before.ctimeNs !== initialPath.ctimeNs ||
      before.mtimeNs !== initialPath.mtimeNs
    ) {
      return { status: "retryable" };
    }

    const hash = createHash("sha256");
    const buffer = Buffer.allocUnsafe(64 * 1024);
    let position = 0;
    while (position < expected.totalBytes) {
      const bytesRead = readSync(
        descriptor,
        buffer,
        0,
        Math.min(buffer.length, expected.totalBytes - position),
        position,
      );
      if (bytesRead === 0) return { status: "retryable" };
      hash.update(buffer.subarray(0, bytesRead));
      position += bytesRead;
    }

    const after = fstatSync(descriptor, { bigint: true });
    const pathAfter = lstatSync(path, { bigint: true });
    if (!isPrivateRegularFile(after) || !isPrivateRegularFile(pathAfter)) {
      return { status: "permanently-invalid" };
    }
    if (
      !sameFile(before, after) ||
      !sameFile(after, pathAfter) ||
      before.size !== after.size ||
      before.ctimeNs !== after.ctimeNs ||
      before.mtimeNs !== after.mtimeNs ||
      position !== expected.totalBytes
    ) {
      return { status: "retryable" };
    }
    return {
      status:
        hash.digest("hex") === expected.sha256
          ? "valid"
          : "permanently-invalid",
    };
  } catch {
    return { status: "retryable" };
  } finally {
    if (descriptor !== undefined) closeSync(descriptor);
  }
}
