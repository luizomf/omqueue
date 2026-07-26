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
  readdir,
  rmdir,
  unlink,
} from "node:fs/promises";
import { join } from "node:path";
import { outputArtifactDirectory } from "./output.js";

const RESULT_FILE_NAME = "result";
const RESULT_STAGING_FILE_NAME = `${RESULT_FILE_NAME}.atomic`;

export interface ResultArtifactReference {
  readonly artifactId: string;
  readonly totalBytes: number;
  readonly sha256: string;
}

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
  | { readonly valid: false; readonly diagnostic: string };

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

async function readPrivateResult(
  publicationDirectory: string,
  path: string,
  artifactId: string,
): Promise<ResultArtifactReference | undefined> {
  const directoryMetadata = await lstat(publicationDirectory);
  if (!isPrivateDirectory(directoryMetadata)) return undefined;

  let handle;
  try {
    handle = await open(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
  } catch {
    return undefined;
  }
  try {
    const before = await handle.stat({ bigint: true });
    if (!isPrivateRegularFile(before)) return undefined;
    const pathBefore = await lstat(path, { bigint: true });
    if (!sameFile(before, pathBefore)) return undefined;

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
      return undefined;
    }
    return {
      artifactId,
      totalBytes: Number(after.size),
      sha256: hash.digest("hex"),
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
): Promise<ResultPublicationValidation> {
  try {
    const directoryMetadata = await lstat(publication.publicationDirectory);
    if (!isPrivateDirectory(directoryMetadata)) {
      return {
        valid: false,
        diagnostic: "Result publication directory is not owner-private.",
      };
    }
    const entries = (await readdir(publication.publicationDirectory)).sort();
    if (
      entries.length === 2 &&
      entries[0] === RESULT_FILE_NAME &&
      entries[1] === RESULT_STAGING_FILE_NAME
    ) {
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
        diagnostic:
          "Result publication left a partial or non-atomic artifact entry.",
      };
    }
    if (entries.length !== 1 || entries[0] !== RESULT_FILE_NAME) {
      return {
        valid: false,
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
        diagnostic:
          "Result artifact did not atomically replace the publication path from its supervisor-owned staging file.",
      };
    }
    const result = await readPrivateResult(
      publication.publicationDirectory,
      publication.path,
      publication.artifactId,
    );
    if (result === undefined) {
      return {
        valid: false,
        diagnostic:
          "Result artifact is not a stable owner-private regular file.",
      };
    }
    return { valid: true, result };
  } catch {
    return {
      valid: false,
      diagnostic: "Result publication path is missing or mechanically unsafe.",
    };
  }
}

export async function removeAbsentResultPublication(
  publication: AttemptResultArtifactPath,
): Promise<void> {
  const entries = (await readdir(publication.publicationDirectory)).sort();
  if (
    entries.length !== 2 ||
    entries[0] !== RESULT_FILE_NAME ||
    entries[1] !== RESULT_STAGING_FILE_NAME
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
  try {
    await unlink(resultArtifactPath(stateRoot, artifactId));
  } catch (error) {
    if (!(
      error instanceof Error &&
      "code" in error &&
      error.code === "ENOENT"
    )) {
      throw error;
    }
  }
  await rmdir(directory).catch(() => undefined);
}

export function removeResultArtifactBytesSync(
  stateRoot: string,
  artifactId: string,
): void {
  const directory = resultArtifactDirectory(stateRoot, artifactId);
  try {
    unlinkSync(resultArtifactPath(stateRoot, artifactId));
  } catch (error) {
    if (!(
      error instanceof Error &&
      "code" in error &&
      error.code === "ENOENT"
    )) {
      throw error;
    }
  }
  try {
    rmdirSync(directory);
  } catch {
    // Empty publication-directory cleanup is best effort after bytes are gone.
  }
}

export function validateDurableResultArtifact(
  stateRoot: string,
  expected: ResultArtifactReference,
): boolean {
  const directory = resultArtifactDirectory(stateRoot, expected.artifactId);
  const path = resultArtifactPath(stateRoot, expected.artifactId);
  let descriptor: number | undefined;
  try {
    if (!isPrivateDirectory(lstatSync(directory))) return false;
    descriptor = openSync(path, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW);
    const before = fstatSync(descriptor, { bigint: true });
    const pathBefore = lstatSync(path, { bigint: true });
    if (
      !isPrivateRegularFile(before) ||
      !sameFile(before, pathBefore) ||
      before.size !== BigInt(expected.totalBytes)
    ) {
      return false;
    }
    const hash = createHash("sha256");
    const buffer = Buffer.allocUnsafe(64 * 1024);
    let position = 0;
    for (;;) {
      const bytesRead = readSync(
        descriptor,
        buffer,
        0,
        buffer.length,
        position,
      );
      if (bytesRead === 0) break;
      hash.update(buffer.subarray(0, bytesRead));
      position += bytesRead;
    }
    const after = fstatSync(descriptor, { bigint: true });
    const pathAfter = lstatSync(path, { bigint: true });
    return (
      sameFile(before, after) &&
      sameFile(after, pathAfter) &&
      before.size === after.size &&
      before.ctimeNs === after.ctimeNs &&
      before.mtimeNs === after.mtimeNs &&
      position === expected.totalBytes &&
      hash.digest("hex") === expected.sha256
    );
  } catch {
    return false;
  } finally {
    if (descriptor !== undefined) closeSync(descriptor);
  }
}
