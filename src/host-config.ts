import { randomUUID } from "node:crypto";
import {
  access,
  chmod,
  lstat,
  mkdir,
  open,
  readFile,
  realpath,
  rename,
  rm,
} from "node:fs/promises";
import { constants as fsConstants } from "node:fs";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";
import { TextDecoder } from "node:util";
import {
  entryType,
  isQueueDiagnosticError,
  ownershipMismatchAction,
  QueueDiagnosticError,
  type PrivateEntryFacts,
  type QueueDiagnostic,
} from "./diagnostic.js";

export const HOST_CONFIG_VERSION = 1 as const;

export interface HostConfiguration {
  readonly configVersion: typeof HOST_CONFIG_VERSION;
  readonly pathRoots: Readonly<Record<string, string>>;
  readonly dispatcher: {
    readonly capacity: number;
  };
  readonly supervision: {
    readonly leaseHeartbeatMs: number;
    readonly leaseStaleAfterMs: number;
    readonly reconciliationWindowMs: number;
    readonly cancellationGraceMs: number;
  };
  readonly resources: {
    readonly triggerInputBytes: number;
    readonly attemptOutputBytes: number;
    readonly resultArtifactBytes: number;
  };
  readonly retention: {
    readonly artifactMs: number;
    readonly eventMs: number;
    readonly eventCount: number;
  };
}

export const DEFAULT_HOST_CONFIGURATION: HostConfiguration = {
  configVersion: HOST_CONFIG_VERSION,
  pathRoots: {},
  dispatcher: {
    capacity: 2,
  },
  supervision: {
    leaseHeartbeatMs: 5_000,
    leaseStaleAfterMs: 20_000,
    reconciliationWindowMs: 30_000,
    cancellationGraceMs: 10_000,
  },
  resources: {
    triggerInputBytes: 1_048_576,
    attemptOutputBytes: 67_108_864,
    resultArtifactBytes: 16_777_216,
  },
  retention: {
    artifactMs: 604_800_000,
    eventMs: 2_592_000_000,
    eventCount: 250_000,
  },
};

export interface XdgRoots {
  readonly configRoot: string;
  readonly configFile: string;
  readonly stateRoot: string;
  readonly runtimeRoot: string;
  readonly runtimeSource: "xdg" | "state-fallback";
}

export interface ApplyResult {
  readonly changed: boolean;
  readonly configuration: HostConfiguration;
  readonly roots: XdgRoots;
}

export interface LoadedHostConfiguration {
  readonly configuration: HostConfiguration;
  readonly roots: XdgRoots;
  readonly loadedAt: string;
}

export interface HostConfigFileOperations {
  readonly rename: (oldPath: string, newPath: string) => Promise<void>;
}

const defaultFileOperations: HostConfigFileOperations = { rename };
const utf8Decoder = new TextDecoder("utf-8", { fatal: true });

function invalid(
  path: string,
  reason: string,
  nextAction: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "HOST_CONFIG_INVALID",
    message: `Host configuration is invalid at '${path}'.`,
    evidence: { path, reason },
    nextAction,
  });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function strictObject(
  value: unknown,
  path: string,
  fields: readonly string[],
): Record<string, unknown> {
  if (!isRecord(value)) {
    throw invalid(
      path,
      "expected an object",
      `Set '${path}' to an object with fields: ${fields.join(", ")}.`,
    );
  }

  for (const key of Object.keys(value)) {
    if (!fields.includes(key)) {
      const fieldPath = path === "/" ? `/${key}` : `${path}/${key}`;
      throw invalid(
        fieldPath,
        "unknown field",
        `Remove unknown field '${fieldPath}' and apply the document again.`,
      );
    }
  }

  for (const field of fields) {
    if (!Object.hasOwn(value, field)) {
      const fieldPath = path === "/" ? `/${field}` : `${path}/${field}`;
      throw invalid(
        fieldPath,
        "required field is missing",
        `Add required field '${fieldPath}' and apply the document again.`,
      );
    }
  }

  return value;
}

function assertUniqueObjectFields(text: string): void {
  const stack: Array<
    | { readonly type: "array" }
    | {
        readonly type: "object";
        readonly keys: Set<string>;
        expectingKey: boolean;
      }
  > = [];

  for (let index = 0; index < text.length; index += 1) {
    const token = text[index];
    if (token === '"') {
      const start = index;
      index += 1;
      while (index < text.length) {
        if (text[index] === "\\") {
          index += 2;
          continue;
        }
        if (text[index] === '"') break;
        index += 1;
      }
      const frame = stack.at(-1);
      if (frame?.type === "object" && frame.expectingKey) {
        const key = JSON.parse(text.slice(start, index + 1)) as string;
        if (frame.keys.has(key)) {
          throw new QueueDiagnosticError({
            code: "HOST_CONFIG_MALFORMED",
            message: "Host configuration contains a duplicate object field.",
            evidence: { field: key, reason: "duplicate object field" },
            nextAction: `Keep exactly one '${key}' field in that object, then run configuration validation again.`,
          });
        }
        frame.keys.add(key);
        frame.expectingKey = false;
      }
      continue;
    }
    if (token === "{") {
      stack.push({ type: "object", keys: new Set(), expectingKey: true });
    } else if (token === "[") {
      stack.push({ type: "array" });
    } else if (token === "}" || token === "]") {
      stack.pop();
    } else if (token === ",") {
      const frame = stack.at(-1);
      if (frame?.type === "object") frame.expectingKey = true;
    }
  }
}

function positiveSafeInteger(value: unknown, path: string): number {
  if (!Number.isSafeInteger(value) || (value as number) <= 0) {
    throw invalid(
      path,
      "expected a positive safe integer",
      `Set '${path}' to a positive integer no greater than ${Number.MAX_SAFE_INTEGER}.`,
    );
  }
  return value as number;
}

export function parseHostConfiguration(
  input: Uint8Array | string,
): HostConfiguration {
  let text: string;
  try {
    text =
      typeof input === "string"
        ? input
        : utf8Decoder.decode(input, { stream: false });
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "HOST_CONFIG_MALFORMED",
        message: "Host configuration is not valid UTF-8 JSON.",
        evidence: { reason: "invalid UTF-8" },
        nextAction:
          "Encode the document as UTF-8 JSON, then run configuration validation again.",
      },
      { cause: error },
    );
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(text) as unknown;
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "HOST_CONFIG_MALFORMED",
        message: "Host configuration is not valid JSON.",
        evidence: { reason: "JSON syntax error" },
        nextAction:
          "Provide one JSON object without comments or trailing commas, then run configuration validation again.",
      },
      { cause: error },
    );
  }
  assertUniqueObjectFields(text);

  if (!isRecord(parsed)) {
    throw invalid(
      "/",
      "expected an object",
      "Provide one Host configuration object using the documented version 1 shape.",
    );
  }
  if (!Object.hasOwn(parsed, "configVersion")) {
    throw invalid(
      "/configVersion",
      "required field is missing",
      "Add required field '/configVersion' and apply the document again.",
    );
  }
  if (parsed.configVersion !== HOST_CONFIG_VERSION) {
    throw new QueueDiagnosticError({
      code: "HOST_CONFIG_VERSION_UNSUPPORTED",
      message: "Host configuration version is unsupported.",
      evidence: {
        path: "/configVersion",
        received:
          typeof parsed.configVersion === "number"
            ? parsed.configVersion
            : typeof parsed.configVersion,
        supported: HOST_CONFIG_VERSION,
      },
      nextAction:
        "Set '/configVersion' to 1 using the documented version 1 shape, then apply the document again.",
    });
  }

  const root = strictObject(parsed, "/", [
    "configVersion",
    "pathRoots",
    "dispatcher",
    "supervision",
    "resources",
    "retention",
  ]);

  if (!isRecord(root.pathRoots)) {
    throw invalid(
      "/pathRoots",
      "expected an object",
      "Set '/pathRoots' to an object of Path root names and declared path strings.",
    );
  }
  const pathRootsInput = root.pathRoots;
  const pathRoots: Record<string, string> = Object.create(null) as Record<
    string,
    string
  >;
  for (const key of Object.keys(pathRootsInput).sort()) {
    const value = pathRootsInput[key];
    if (key.length === 0) {
      throw invalid(
        "/pathRoots",
        "Path root names must not be empty",
        "Give every Path root a non-empty name and apply the document again.",
      );
    }
    if (typeof value !== "string" || value.length === 0) {
      throw invalid(
        `/pathRoots/${key}`,
        "expected a non-empty declared path string",
        `Set '/pathRoots/${key}' to its declared path string without shell or tilde expansion.`,
      );
    }
    pathRoots[key] = value;
  }

  const dispatcher = strictObject(root.dispatcher, "/dispatcher", ["capacity"]);
  const supervision = strictObject(root.supervision, "/supervision", [
    "leaseHeartbeatMs",
    "leaseStaleAfterMs",
    "reconciliationWindowMs",
    "cancellationGraceMs",
  ]);
  const resources = strictObject(root.resources, "/resources", [
    "triggerInputBytes",
    "attemptOutputBytes",
    "resultArtifactBytes",
  ]);
  const retention = strictObject(root.retention, "/retention", [
    "artifactMs",
    "eventMs",
    "eventCount",
  ]);

  const configuration: HostConfiguration = {
    configVersion: HOST_CONFIG_VERSION,
    pathRoots,
    dispatcher: {
      capacity: positiveSafeInteger(
        dispatcher.capacity,
        "/dispatcher/capacity",
      ),
    },
    supervision: {
      leaseHeartbeatMs: positiveSafeInteger(
        supervision.leaseHeartbeatMs,
        "/supervision/leaseHeartbeatMs",
      ),
      leaseStaleAfterMs: positiveSafeInteger(
        supervision.leaseStaleAfterMs,
        "/supervision/leaseStaleAfterMs",
      ),
      reconciliationWindowMs: positiveSafeInteger(
        supervision.reconciliationWindowMs,
        "/supervision/reconciliationWindowMs",
      ),
      cancellationGraceMs: positiveSafeInteger(
        supervision.cancellationGraceMs,
        "/supervision/cancellationGraceMs",
      ),
    },
    resources: {
      triggerInputBytes: positiveSafeInteger(
        resources.triggerInputBytes,
        "/resources/triggerInputBytes",
      ),
      attemptOutputBytes: positiveSafeInteger(
        resources.attemptOutputBytes,
        "/resources/attemptOutputBytes",
      ),
      resultArtifactBytes: positiveSafeInteger(
        resources.resultArtifactBytes,
        "/resources/resultArtifactBytes",
      ),
    },
    retention: {
      artifactMs: positiveSafeInteger(
        retention.artifactMs,
        "/retention/artifactMs",
      ),
      eventMs: positiveSafeInteger(retention.eventMs, "/retention/eventMs"),
      eventCount: positiveSafeInteger(
        retention.eventCount,
        "/retention/eventCount",
      ),
    },
  };

  if (
    configuration.supervision.leaseHeartbeatMs >=
    configuration.supervision.leaseStaleAfterMs
  ) {
    throw invalid(
      "/supervision/leaseHeartbeatMs",
      "lease heartbeat must be shorter than the stale interval",
      "Set '/supervision/leaseHeartbeatMs' below '/supervision/leaseStaleAfterMs'.",
    );
  }

  return configuration;
}

export function canonicalHostConfiguration(
  configuration: HostConfiguration,
): string {
  return `${JSON.stringify(configuration, null, 2)}\n`;
}

function envAbsoluteOrDefault(
  value: string | undefined,
  fallback: string,
): string {
  return value && isAbsolute(value) ? resolve(value) : resolve(fallback);
}

function currentUid(): number {
  const uid = process.getuid?.();
  if (uid === undefined) {
    throw new QueueDiagnosticError({
      code: "HOST_PLATFORM_UNSUPPORTED",
      message: "OMQueue requires per-user filesystem ownership support.",
      evidence: { platform: process.platform },
      nextAction: "Run OMQueue on macOS or Linux as the installation user.",
    });
  }
  return uid;
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", `'\\''`)}'`;
}

function permissionAction(path: string, kind: "directory" | "file"): string {
  const mode = kind === "directory" ? "700" : "600";
  return `Run chmod ${mode} ${shellQuote(path)} as the installation owner, then retry.`;
}

export function ownedEntryDiagnostic(
  path: string,
  kind: "directory" | "file",
  entry: PrivateEntryFacts,
  uid: number,
): QueueDiagnostic | undefined {
  const expectedMode = kind === "directory" ? 0o700 : 0o600;
  const actualMode = entry.mode & 0o7777;
  if (entry.type !== kind) {
    return {
      code: "PRIVATE_PATH_UNSAFE",
      message: `OMQueue-owned ${kind} has an unsafe filesystem type.`,
      evidence: { path, expectedType: kind },
      nextAction: `Move or remove ${JSON.stringify(path)}, then retry so OMQueue can create a private ${kind}.`,
    };
  }
  if (entry.uid !== uid) {
    return {
      code: "PRIVATE_PATH_UNSAFE",
      message: `OMQueue-owned ${kind} has an unsafe owner.`,
      evidence: { path, expectedUid: uid, actualUid: entry.uid },
      nextAction: ownershipMismatchAction(path, entry.uid, uid),
    };
  }
  if (actualMode !== expectedMode) {
    return {
      code: "PRIVATE_PATH_UNSAFE",
      message: `OMQueue-owned ${kind} has unsafe permissions.`,
      evidence: {
        path,
        expectedMode: expectedMode.toString(8).padStart(4, "0"),
        actualMode: actualMode.toString(8).padStart(4, "0"),
      },
      nextAction: permissionAction(path, kind),
    };
  }
  return undefined;
}

async function inspectOwnedEntry(
  path: string,
  kind: "directory" | "file",
): Promise<void> {
  const stat = await lstat(path);
  const diagnostic = ownedEntryDiagnostic(
    path,
    kind,
    { type: entryType(stat), uid: stat.uid, mode: stat.mode },
    currentUid(),
  );
  if (diagnostic !== undefined) throw new QueueDiagnosticError(diagnostic);
}

function privateDirectoryPreparationError(
  path: string,
  error: unknown,
): QueueDiagnosticError {
  const errorCode = isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN";
  const parent = dirname(path);
  let nextAction: string;

  switch (errorCode) {
    case "EACCES":
    case "EPERM":
      nextAction = `Grant the installation user write and search access to ${JSON.stringify(parent)}, then retry.`;
      break;
    case "EEXIST":
    case "ENOTDIR":
      nextAction = `Ensure ${JSON.stringify(parent)} is a directory, moving any conflicting entry, then retry.`;
      break;
    case "EROFS":
      nextAction = `Choose a writable XDG root instead of the read-only filesystem containing ${JSON.stringify(parent)}, then retry.`;
      break;
    case "EDQUOT":
    case "ENOSPC":
      nextAction = `Free filesystem capacity for ${JSON.stringify(parent)}, then retry.`;
      break;
    default:
      nextAction = `Resolve filesystem error '${errorCode}' for ${JSON.stringify(path)}, then retry.`;
  }

  return new QueueDiagnosticError(
    {
      code: "PRIVATE_PATH_CREATE_FAILED",
      message: "OMQueue private directory could not be prepared.",
      evidence: { path, parent, errorCode },
      nextAction,
    },
    { cause: error },
  );
}

async function ensureOwnedDirectory(path: string): Promise<void> {
  try {
    try {
      await inspectOwnedEntry(path, "directory");
      return;
    } catch (error) {
      if (!isMissing(error)) throw error;
    }

    await mkdir(dirname(path), { recursive: true });
    let created = false;
    try {
      await mkdir(path, { mode: 0o700 });
      created = true;
    } catch (error) {
      if (!isAlreadyExists(error)) throw error;
    }
    if (created) await chmod(path, 0o700);
    await inspectOwnedEntry(path, "directory");
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    throw privateDirectoryPreparationError(path, error);
  }
}

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

function isMissing(error: unknown): boolean {
  return isNodeError(error) && error.code === "ENOENT";
}

function isAlreadyExists(error: unknown): boolean {
  return isNodeError(error) && error.code === "EEXIST";
}

async function inspectExistingOwnedDirectory(path: string): Promise<boolean> {
  try {
    await inspectOwnedEntry(path, "directory");
    return true;
  } catch (error) {
    if (isMissing(error)) return false;
    throw error;
  }
}

async function safeRuntimeParent(path: string): Promise<boolean> {
  try {
    const stat = await lstat(path);
    if (
      !stat.isDirectory() ||
      stat.isSymbolicLink() ||
      stat.uid !== currentUid() ||
      (stat.mode & 0o7777) !== 0o700
    ) {
      return false;
    }
    await access(path, fsConstants.W_OK | fsConstants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function pathsOverlap(first: string, second: string): boolean {
  const firstToSecond = relative(first, second);
  const secondToFirst = relative(second, first);
  const isWithin = (candidate: string): boolean =>
    candidate === "" ||
    (!candidate.startsWith(`..${process.platform === "win32" ? "\\" : "/"}`) &&
      candidate !== ".." &&
      !isAbsolute(candidate));
  return isWithin(firstToSecond) || isWithin(secondToFirst);
}

function rootsNotDistinct(
  configRoot: string,
  stateRoot: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "XDG_ROOTS_NOT_DISTINCT",
    message: "OMQueue configuration and state roots overlap.",
    evidence: { configRoot, stateRoot },
    nextAction:
      "Set XDG_CONFIG_HOME and XDG_STATE_HOME to non-overlapping locations, then retry.",
  });
}

async function resolveXdgRoots(
  env: NodeJS.ProcessEnv,
  prepareOwnedRoots: boolean,
): Promise<XdgRoots> {
  const home = env.HOME;
  if (!home || !isAbsolute(home)) {
    throw new QueueDiagnosticError({
      code: "XDG_HOME_INVALID",
      message: "HOME must be an absolute path.",
      evidence: { home: home ?? "unset" },
      nextAction:
        "Set HOME to the installation user's absolute home path, then retry.",
    });
  }

  const configHome = envAbsoluteOrDefault(
    env.XDG_CONFIG_HOME,
    join(home, ".config"),
  );
  const stateHome = envAbsoluteOrDefault(
    env.XDG_STATE_HOME,
    join(home, ".local", "state"),
  );
  const configRoot = join(configHome, "omqueue");
  const stateRoot = join(stateHome, "omqueue");

  if (pathsOverlap(configRoot, stateRoot)) {
    throw rootsNotDistinct(configRoot, stateRoot);
  }

  let checkedConfigRoot = configRoot;
  let checkedStateRoot = stateRoot;
  if (prepareOwnedRoots) {
    await ensureOwnedDirectory(configRoot);
    await ensureOwnedDirectory(stateRoot);
    checkedConfigRoot = await realpath(configRoot);
    checkedStateRoot = await realpath(stateRoot);
    if (pathsOverlap(checkedConfigRoot, checkedStateRoot)) {
      throw rootsNotDistinct(checkedConfigRoot, checkedStateRoot);
    }
  }

  let runtimeRoot = join(stateRoot, "run");
  let runtimeSource: XdgRoots["runtimeSource"] = "state-fallback";
  const runtimeHome = env.XDG_RUNTIME_DIR;
  if (runtimeHome && isAbsolute(runtimeHome)) {
    const candidate = join(resolve(runtimeHome), "omqueue");
    await inspectExistingOwnedDirectory(candidate);
    if (await safeRuntimeParent(runtimeHome)) {
      const realRuntimeHome = await realpath(runtimeHome);
      const realCandidate = join(realRuntimeHome, "omqueue");
      if (
        !pathsOverlap(realCandidate, checkedConfigRoot) &&
        !pathsOverlap(realCandidate, checkedStateRoot)
      ) {
        runtimeRoot = candidate;
        runtimeSource = "xdg";
      }
    }
  }

  if (prepareOwnedRoots) {
    await ensureOwnedDirectory(runtimeRoot);
  } else {
    await inspectExistingOwnedDirectory(runtimeRoot);
  }

  return {
    configRoot,
    configFile: join(configRoot, "config.json"),
    stateRoot,
    runtimeRoot,
    runtimeSource,
  };
}

export async function locateXdgRoots(
  env: NodeJS.ProcessEnv,
): Promise<XdgRoots> {
  return resolveXdgRoots(env, false);
}

export async function prepareXdgRoots(
  env: NodeJS.ProcessEnv,
): Promise<XdgRoots> {
  return resolveXdgRoots(env, true);
}

export async function prepareInstallationOwnershipRoot(
  roots: XdgRoots,
): Promise<string> {
  const ownershipRoot = join(roots.stateRoot, "run");
  await ensureOwnedDirectory(ownershipRoot);
  return ownershipRoot;
}

async function readExistingConfig(path: string): Promise<Buffer | undefined> {
  try {
    await inspectOwnedEntry(path, "file");
    return await readFile(path);
  } catch (error) {
    if (isMissing(error)) return undefined;
    throw error;
  }
}

async function replaceConfigurationFile(
  path: string,
  content: string,
  fileOperations: HostConfigFileOperations,
): Promise<void> {
  const temporaryPath = join(dirname(path), `.config.json.${randomUUID()}.tmp`);
  let handle;
  try {
    handle = await open(temporaryPath, "wx", 0o600);
    await handle.chmod(0o600);
    await handle.writeFile(content, { encoding: "utf8" });
    await handle.sync();
    await handle.close();
    handle = undefined;
    await fileOperations.rename(temporaryPath, path);
  } catch (error) {
    if (handle) {
      await handle.close().catch(() => undefined);
    }
    await rm(temporaryPath, { force: true }).catch(() => undefined);
    throw new QueueDiagnosticError(
      {
        code: "HOST_CONFIG_REPLACE_FAILED",
        message: "Host configuration could not be replaced atomically.",
        evidence: { path },
        nextAction:
          "Resolve the filesystem error for the configuration directory, then rerun the same apply command.",
      },
      { cause: error },
    );
  }
}

export async function loadHostConfigurationFromRoots(
  roots: XdgRoots,
): Promise<LoadedHostConfiguration> {
  const input = await readExistingConfig(roots.configFile);
  if (input === undefined) {
    throw new QueueDiagnosticError({
      code: "HOST_CONFIG_READ_FAILED",
      message: "Host configuration could not be loaded at daemon startup.",
      evidence: { path: roots.configFile, reason: "file does not exist" },
      nextAction: `Run 'omqueue config apply <document.json>' to create ${JSON.stringify(roots.configFile)}, then rerun 'omqueue daemon run'.`,
    });
  }
  return {
    configuration: parseHostConfiguration(input),
    roots,
    loadedAt: new Date().toISOString(),
  };
}

export async function loadHostConfiguration(
  env: NodeJS.ProcessEnv,
): Promise<LoadedHostConfiguration> {
  return loadHostConfigurationFromRoots(await prepareXdgRoots(env));
}

export async function applyHostConfiguration(
  input: Uint8Array | string,
  env: NodeJS.ProcessEnv,
  fileOperations: HostConfigFileOperations = defaultFileOperations,
): Promise<ApplyResult> {
  const configuration = parseHostConfiguration(input);
  const canonical = canonicalHostConfiguration(configuration);
  const roots = await prepareXdgRoots(env);
  const existing = await readExistingConfig(roots.configFile);

  if (existing?.equals(Buffer.from(canonical, "utf8"))) {
    return { changed: false, configuration, roots };
  }

  await replaceConfigurationFile(roots.configFile, canonical, fileOperations);
  await inspectOwnedEntry(roots.configFile, "file");
  return { changed: true, configuration, roots };
}
