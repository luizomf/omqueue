import { createHash } from "node:crypto";
import {
  accessSync,
  constants as fsConstants,
  lstatSync,
  realpathSync,
} from "node:fs";
import { dirname, isAbsolute, resolve } from "node:path";
import { QueueDiagnosticError } from "./diagnostic.js";
import {
  canonicalHostConfiguration,
  type LoadedHostConfiguration,
} from "./host-config.js";
import type { QueueState } from "./definition-store.js";
import type { QueueStatus } from "./protocol.js";
import type { StartupIntegrationObservation } from "./startup.js";

export const DEFAULT_CHECK_PAGE_BYTES = 64 * 1024;
export const MAX_CHECK_PAGE_BYTES = 1024 * 1024;
const CHECK_PAGE_RESERVE_BYTES = 16 * 1024;
const MAX_EXACT_CHECK_PATH_BYTES = 1024;

export type QueueCheckSource =
  | "host_configuration"
  | "startup_adapter"
  | "socket"
  | "storage"
  | "path_root"
  | "definition";

export interface QueueCheckReference {
  readonly kind:
    | "definition"
    | "host_configuration"
    | "path_root"
    | "socket"
    | "startup_adapter"
    | "storage";
  readonly id: string;
}

// Errors make the Queue check unhealthy. Info findings report evidence that
// cannot affect execution, such as readiness of archived Definitions.
export type QueueCheckSeverity = "error" | "info";

export interface QueueCheckFinding {
  readonly source: QueueCheckSource;
  readonly code: string;
  readonly severity: QueueCheckSeverity;
  readonly message: string;
  readonly evidence: Readonly<Record<string, string | number | boolean>>;
  readonly references: readonly QueueCheckReference[];
  readonly nextAction: string;
}

export interface QueueCheckSummaryEntry {
  readonly code: string;
  readonly severity: QueueCheckSeverity;
  readonly count: number;
}

export interface QueueCheckSourceSummary {
  readonly source: QueueCheckSource;
  readonly health: "healthy" | "degraded" | "unavailable";
  readonly checkedCount: number;
  readonly findingCount: number;
}

export interface QueueCheckEvaluation {
  readonly healthy: boolean;
  readonly checkedAt: string;
  readonly summary: readonly QueueCheckSummaryEntry[];
  readonly sources: readonly QueueCheckSourceSummary[];
  readonly findings: readonly QueueCheckFinding[];
  readonly fingerprint: string;
}

export interface QueueCheckPage {
  readonly healthy: boolean;
  readonly checkedAt: string;
  readonly summary: readonly QueueCheckSummaryEntry[];
  readonly sources: readonly QueueCheckSourceSummary[];
  readonly findingCount: number;
  readonly limit: number;
  readonly findings: readonly QueueCheckFinding[];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextRequest?: {
    readonly protocolVersion: 1;
    readonly operation: "check";
    readonly limit: number;
    readonly cursor: string;
  };
  readonly nextAction: string;
}

export interface QueueCheckContext {
  readonly loaded: LoadedHostConfiguration;
  readonly socketPath: string;
  readonly databasePath: string;
  readonly state: QueueState;
  readonly startupAdapter?: "launchd" | "systemd";
  readonly readStatus: () => QueueStatus;
  readonly observeStartup: () => Promise<StartupIntegrationObservation>;
  readonly now?: () => Date;
}

interface SourceEvaluation {
  readonly source: QueueCheckSource;
  readonly checkedCount: number;
  readonly unavailable: boolean;
  readonly findings: readonly QueueCheckFinding[];
  readonly fingerprint: unknown;
}

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

function errorCode(error: unknown): string {
  if (error instanceof QueueDiagnosticError) return error.diagnostic.code;
  return isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN";
}

function sourceFailure(
  source: QueueCheckSource,
  code: string,
  message: string,
  reference: QueueCheckReference,
  error: unknown,
  nextAction: string,
): SourceEvaluation {
  const queueError =
    error instanceof QueueDiagnosticError ? error.diagnostic : undefined;
  return {
    source,
    checkedCount: 0,
    unavailable: true,
    findings: [
      {
        source,
        code,
        severity: "error",
        message,
        evidence: {
          errorCode: errorCode(error),
          ...(queueError === undefined
            ? {}
            : Object.fromEntries(
                Object.entries(queueError.evidence).filter(
                  ([key]) =>
                    key !== "output" && key !== "stdout" && key !== "stderr",
                ),
              )),
        },
        references: [reference],
        nextAction: queueError?.nextAction ?? nextAction,
      },
    ],
    fingerprint: { errorCode: errorCode(error) },
  };
}

function exactCheckEvidenceValue(value: string): boolean {
  return (
    Buffer.byteLength(value, "utf8") <= MAX_EXACT_CHECK_PATH_BYTES &&
    !/[\u0000-\u001f\u007f]/u.test(value)
  );
}

function pathEvidence(
  field: "declaredPath" | "resolvedPath",
  value: string,
): Readonly<Record<string, string | number>> {
  if (exactCheckEvidenceValue(value)) {
    return { [field]: value };
  }
  return {
    [`${field}Bytes`]: Buffer.byteLength(value, "utf8"),
    [`${field}Sha256`]: createHash("sha256").update(value).digest("hex"),
  };
}

function statusDimensionFingerprint(
  dimension:
    | QueueStatus["storage"]
    | QueueStatus["migration"]
    | QueueStatus["durableRecords"]
    | QueueStatus["hostConfiguration"]["disk"],
): unknown {
  return {
    health: dimension.health,
    diagnostic:
      dimension.diagnostic === null
        ? null
        : {
            code: dimension.diagnostic.code,
            evidence: dimension.diagnostic.evidence,
            references: dimension.diagnostic.references,
            nextAction: dimension.diagnostic.nextAction,
          },
    ...("databaseSizeBytes" in dimension
      ? { databaseSizeBytes: dimension.databaseSizeBytes }
      : {}),
    ...("schemaVersion" in dimension
      ? {
          schemaVersion: dimension.schemaVersion,
          supportedSchemaVersion: dimension.supportedSchemaVersion,
          migratedFrom: dimension.migratedFrom,
          backupCreated: dimension.backupCreated,
        }
      : {}),
    ...("counts" in dimension ? { counts: dimension.counts } : {}),
    ...("matchesLoaded" in dimension
      ? { matchesLoaded: dimension.matchesLoaded, version: dimension.version }
      : {}),
  };
}

function pathMetadata(path: string): unknown {
  try {
    const stat = lstatSync(path);
    return {
      path,
      device: stat.dev,
      inode: stat.ino,
      mode: stat.mode,
      uid: stat.uid,
      size: stat.size,
      modifiedMs: stat.mtimeMs,
      type: stat.isDirectory()
        ? "directory"
        : stat.isFile()
          ? "file"
          : stat.isSocket()
            ? "socket"
            : "other",
    };
  } catch (error) {
    return { path, errorCode: errorCode(error) };
  }
}

function privatePathFinding(
  source: "host_configuration" | "socket" | "storage",
  path: string,
  kind: "directory" | "file",
  expectedMode: "0700" | "0600",
): QueueCheckFinding | undefined {
  const referenceKind =
    source === "host_configuration"
      ? "host_configuration"
      : source === "socket"
        ? "socket"
        : "storage";
  const unsafeCode =
    source === "host_configuration"
      ? "HOST_CONFIGURATION_PRIVATE_PATH_UNSAFE"
      : source === "socket"
        ? "QUEUE_RUNTIME_PATH_UNSAFE"
        : "QUEUE_STORAGE_PRIVATE_PATH_UNSAFE";
  const unavailableCode =
    source === "host_configuration"
      ? "HOST_CONFIGURATION_PATH_UNAVAILABLE"
      : source === "socket"
        ? "QUEUE_RUNTIME_PATH_UNAVAILABLE"
        : "QUEUE_STORAGE_PATH_UNAVAILABLE";
  try {
    const stat = lstatSync(path);
    const uid = process.getuid?.();
    const typeMatches =
      kind === "directory" ? stat.isDirectory() : stat.isFile();
    const actualMode = (stat.mode & 0o7777).toString(8).padStart(4, "0");
    if (
      uid !== undefined &&
      typeMatches &&
      !stat.isSymbolicLink() &&
      stat.uid === uid &&
      actualMode === expectedMode
    ) {
      return undefined;
    }
    return {
      source,
      code: unsafeCode,
      severity: "error",
      message: `OMQueue-owned ${kind} is not owner-private.`,
      evidence: {
        ...pathEvidence("resolvedPath", path),
        expectedUid: uid ?? "unavailable",
        actualUid: stat.uid,
        expectedMode,
        actualMode,
        expectedType: kind,
      },
      references: [{ kind: referenceKind, id: path }],
      nextAction: `Restore ${JSON.stringify(path)} as an owner-private ${kind} with mode ${expectedMode}, then retry 'omqueue check'.`,
    };
  } catch (error) {
    return {
      source,
      code: unavailableCode,
      severity: "error",
      message: `OMQueue-owned ${kind} could not be observed.`,
      evidence: {
        ...pathEvidence("resolvedPath", path),
        errorCode: errorCode(error),
      },
      references: [{ kind: referenceKind, id: path }],
      nextAction: `Restore owner access to ${JSON.stringify(path)}, then retry 'omqueue check'.`,
    };
  }
}

function hostConfigurationSource(
  context: QueueCheckContext,
  status: QueueStatus | undefined,
  statusError: unknown,
): SourceEvaluation {
  const file = context.loaded.roots.configFile;
  const findings: QueueCheckFinding[] = [];
  const rootFinding = privatePathFinding(
    "host_configuration",
    context.loaded.roots.configRoot,
    "directory",
    "0700",
  );
  if (rootFinding !== undefined) findings.push(rootFinding);
  const fileFinding = privatePathFinding(
    "host_configuration",
    file,
    "file",
    "0600",
  );
  if (fileFinding !== undefined) findings.push(fileFinding);

  const diskDiagnostic = status?.hostConfiguration.disk.diagnostic;
  if (diskDiagnostic !== null && diskDiagnostic !== undefined) {
    findings.push({
      source: "host_configuration",
      code: diskDiagnostic.code,
      severity: "error",
      message: diskDiagnostic.message,
      evidence: diskDiagnostic.evidence,
      references: [
        { kind: "host_configuration", id: context.loaded.roots.configFile },
      ],
      nextAction: diskDiagnostic.nextAction.replace(
        "'omqueue status'",
        "'omqueue check'",
      ),
    });
  }
  if (status === undefined && statusError !== undefined) {
    findings.push(
      sourceFailure(
        "host_configuration",
        "HOST_CONFIGURATION_CHECK_UNAVAILABLE",
        "Loaded and disk Host configuration could not be compared.",
        { kind: "host_configuration", id: file },
        statusError,
        "Verify Queue storage and Host configuration access, then retry 'omqueue check'.",
      ).findings[0] as QueueCheckFinding,
    );
  }

  return {
    source: "host_configuration",
    checkedCount: 1,
    unavailable: status === undefined,
    findings,
    fingerprint: {
      loaded: canonicalHostConfiguration(context.loaded.configuration),
      disk:
        status === undefined
          ? null
          : statusDimensionFingerprint(status.hostConfiguration.disk),
      configRoot: pathMetadata(context.loaded.roots.configRoot),
      configFile: pathMetadata(file),
    },
  };
}

async function startupSource(
  context: QueueCheckContext,
  daemonPid: number | undefined,
): Promise<SourceEvaluation> {
  try {
    const observation = await context.observeStartup();
    const findings: QueueCheckFinding[] = [];
    const reference = {
      kind: "startup_adapter" as const,
      id: observation.target,
    };
    if (!observation.installed && context.startupAdapter !== undefined) {
      findings.push({
        source: "startup_adapter",
        code: "STARTUP_ADAPTER_NOT_INSTALLED",
        severity: "error",
        message:
          "The adapter-launched Queue daemon has no observable OMQueue manifest.",
        evidence: {
          platform: observation.platform,
          manifestPath: observation.manifestPath,
          target: observation.target,
        },
        references: [reference],
        nextAction:
          "Inspect the missing manifest, then run 'omqueue startup start' to converge and verify the optional adapter.",
      });
    }
    if (
      observation.installed &&
      observation.manifestMatchesExpected === false
    ) {
      findings.push({
        source: "startup_adapter",
        code: "STARTUP_MANIFEST_DRIFT",
        severity: "error",
        message:
          "The installed Startup adapter manifest differs from expected OMQueue state.",
        evidence: {
          platform: observation.platform,
          manifestPath: observation.manifestPath,
          expectedSha256: observation.expectedSha256,
          observedSha256: observation.observedSha256 ?? "unavailable",
        },
        references: [reference],
        nextAction:
          "Inspect the manifest drift, then run 'omqueue startup start' to converge and verify the adapter.",
      });
    }
    if (observation.serviceDiagnostic !== null) {
      findings.push({
        source: "startup_adapter",
        code: observation.serviceDiagnostic.code,
        severity: "error",
        message: observation.serviceDiagnostic.message,
        evidence: observation.serviceDiagnostic.evidence,
        references: [reference],
        nextAction: observation.serviceDiagnostic.nextAction,
      });
    }
    if (observation.installed && observation.service !== null) {
      if (
        observation.platform === "systemd" &&
        observation.service.enabled === false
      ) {
        findings.push({
          source: "startup_adapter",
          code: "STARTUP_SERVICE_DISABLED",
          severity: "error",
          message: "The installed systemd Startup adapter is not enabled.",
          evidence: {
            platform: observation.platform,
            target: observation.target,
            serviceState: observation.service.state,
          },
          references: [reference],
          nextAction:
            "Run 'omqueue startup start' to enable and verify the installed adapter.",
        });
      }
      if (
        observation.platform === "systemd" &&
        observation.service.reloadNeeded === true
      ) {
        findings.push({
          source: "startup_adapter",
          code: "STARTUP_SERVICE_RELOAD_PENDING",
          severity: "error",
          message:
            "The systemd user manager has not loaded the current Startup adapter unit.",
          evidence: {
            platform: observation.platform,
            target: observation.target,
            serviceState: observation.service.state,
          },
          references: [reference],
          nextAction:
            "Run 'omqueue startup start' to reload, converge, and verify the installed adapter.",
        });
      }
      if (!observation.service.loaded) {
        findings.push({
          source: "startup_adapter",
          code: "STARTUP_SERVICE_NOT_LOADED",
          severity: "error",
          message: "The installed Startup adapter is not loaded.",
          evidence: {
            platform: observation.platform,
            target: observation.target,
            serviceState: observation.service.state,
          },
          references: [reference],
          nextAction:
            "Run 'omqueue startup start' to converge, load, and verify the installed adapter.",
        });
      } else if (
        observation.service.state !== "running" ||
        observation.service.pid === undefined
      ) {
        findings.push({
          source: "startup_adapter",
          code: "STARTUP_SERVICE_NOT_RUNNING",
          severity: "error",
          message: "The installed Startup adapter service is not running.",
          evidence: {
            platform: observation.platform,
            target: observation.target,
            serviceState: observation.service.state,
          },
          references: [reference],
          nextAction:
            "Inspect the user service status, then run 'omqueue startup start' to converge and verify it.",
        });
      } else if (
        context.startupAdapter !== undefined &&
        daemonPid !== undefined &&
        observation.service.pid !== daemonPid
      ) {
        findings.push({
          source: "startup_adapter",
          code: "STARTUP_SERVICE_OWNER_MISMATCH",
          severity: "error",
          message:
            "Startup service metadata does not identify the current Queue daemon.",
          evidence: {
            platform: observation.platform,
            target: observation.target,
            servicePid: observation.service.pid,
            daemonPid,
          },
          references: [reference],
          nextAction:
            "Inspect the reported service and daemon identities, stop the duplicate owner safely, then retry 'omqueue check'.",
        });
      }
    }
    return {
      source: "startup_adapter",
      checkedCount: 1,
      unavailable: observation.serviceDiagnostic !== null,
      findings,
      fingerprint: observation,
    };
  } catch (error) {
    return sourceFailure(
      "startup_adapter",
      "STARTUP_INTEGRATION_CHECK_UNAVAILABLE",
      "Startup adapter integration could not be observed.",
      { kind: "startup_adapter", id: context.startupAdapter ?? "optional" },
      error,
      "Inspect the owner-private Startup manifest and user service metadata, then retry 'omqueue check'.",
    );
  }
}

function socketSource(context: QueueCheckContext): SourceEvaluation {
  const path = context.socketPath;
  const runtimeRoot = dirname(path);
  const findings: QueueCheckFinding[] = [];
  const rootFinding = privatePathFinding(
    "socket",
    runtimeRoot,
    "directory",
    "0700",
  );
  if (rootFinding !== undefined) findings.push(rootFinding);

  let unavailable = false;
  try {
    const stat = lstatSync(path);
    const uid = process.getuid?.();
    const actualMode = (stat.mode & 0o7777).toString(8).padStart(4, "0");
    const healthy =
      uid !== undefined &&
      stat.isSocket() &&
      !stat.isSymbolicLink() &&
      stat.uid === uid &&
      actualMode === "0600";
    if (!healthy) {
      findings.push({
        source: "socket",
        code: "QUEUE_SOCKET_NOT_PRIVATE",
        severity: "error",
        message: "Queue protocol socket is not owner-private.",
        evidence: {
          ...pathEvidence("resolvedPath", path),
          expectedUid: uid ?? "unavailable",
          actualUid: stat.uid,
          expectedMode: "0600",
          actualMode,
          isSocket: stat.isSocket(),
        },
        references: [{ kind: "socket", id: path }],
        nextAction:
          "Stop the Queue daemon, restore a private runtime root, remove only the verified stale Queue socket, then rerun 'omqueue daemon run'.",
      });
    }
  } catch (error) {
    unavailable = true;
    findings.push(
      sourceFailure(
        "socket",
        "QUEUE_SOCKET_CHECK_UNAVAILABLE",
        "Queue protocol socket permissions could not be observed.",
        { kind: "socket", id: path },
        error,
        "Verify the Queue runtime root and socket are owner-accessible, then retry 'omqueue check'.",
      ).findings[0] as QueueCheckFinding,
    );
  }
  return {
    source: "socket",
    checkedCount: 2,
    unavailable,
    findings,
    fingerprint: {
      runtimeRoot: pathMetadata(runtimeRoot),
      socket: pathMetadata(path),
    },
  };
}

function storageSource(
  context: QueueCheckContext,
  status: QueueStatus | undefined,
  statusError: unknown,
): SourceEvaluation {
  const findings: QueueCheckFinding[] = [];
  for (const finding of [
    privatePathFinding(
      "storage",
      context.loaded.roots.stateRoot,
      "directory",
      "0700",
    ),
    privatePathFinding("storage", context.databasePath, "file", "0600"),
  ]) {
    if (finding !== undefined) findings.push(finding);
  }
  const diagnostic = status?.storage.diagnostic;
  if (diagnostic !== null && diagnostic !== undefined) {
    findings.push({
      source: "storage",
      code: diagnostic.code,
      severity: "error",
      message: diagnostic.message,
      evidence: diagnostic.evidence,
      references: [{ kind: "storage", id: "queue.sqlite3" }],
      nextAction: diagnostic.nextAction.replace(
        "'omqueue status'",
        "'omqueue check'",
      ),
    });
  }
  if (status === undefined && statusError !== undefined) {
    findings.push(
      sourceFailure(
        "storage",
        "QUEUE_STORAGE_CHECK_UNAVAILABLE",
        "Queue storage health and metadata could not be evaluated.",
        { kind: "storage", id: "queue.sqlite3" },
        statusError,
        "Verify owner access and Queue storage health, then retry 'omqueue check'.",
      ).findings[0] as QueueCheckFinding,
    );
  }
  return {
    source: "storage",
    checkedCount: 1,
    unavailable:
      status === undefined || status?.storage.health === "unavailable",
    findings,
    fingerprint: {
      stateRoot: pathMetadata(context.loaded.roots.stateRoot),
      database: pathMetadata(context.databasePath),
      storage:
        status === undefined
          ? null
          : statusDimensionFingerprint(status.storage),
      migration:
        status === undefined
          ? null
          : statusDimensionFingerprint(status.migration),
      durableRecords:
        status === undefined
          ? null
          : statusDimensionFingerprint(status.durableRecords),
    },
  };
}

function pathRootSource(context: QueueCheckContext): SourceEvaluation {
  const findings: QueueCheckFinding[] = [];
  const sources: unknown[] = [];
  const entries = Object.entries(context.loaded.configuration.pathRoots).sort(
    ([left], [right]) => (left < right ? -1 : left > right ? 1 : 0),
  );
  for (const [name, declaredPath] of entries) {
    const resolvedPath = isAbsolute(declaredPath)
      ? resolve(declaredPath)
      : resolve(dirname(context.loaded.roots.configFile), declaredPath);
    const nameHash = createHash("sha256").update(name).digest("hex");
    const boundedName = exactCheckEvidenceValue(name);
    const referenceId = boundedName ? name : `sha256:${nameHash}`;
    const nameEvidence = boundedName
      ? { pathRoot: name }
      : {
          pathRootNameBytes: Buffer.byteLength(name, "utf8"),
          pathRootNameSha256: nameHash,
        };
    try {
      const realPath = realpathSync(resolvedPath);
      const stat = lstatSync(realPath);
      accessSync(
        realPath,
        stat.isDirectory()
          ? fsConstants.R_OK | fsConstants.X_OK
          : fsConstants.R_OK,
      );
      sources.push({
        name,
        declaredPath,
        resolvedPath,
        realPath,
        metadata: pathMetadata(realPath),
      });
    } catch (error) {
      sources.push({
        name,
        declaredPath,
        resolvedPath,
        errorCode: errorCode(error),
      });
      findings.push({
        source: "path_root",
        code: "PATH_ROOT_TARGET_UNAVAILABLE",
        severity: "error",
        message: "Configured Path root target is unavailable.",
        evidence: {
          ...nameEvidence,
          ...pathEvidence("declaredPath", declaredPath),
          ...pathEvidence("resolvedPath", resolvedPath),
          errorCode: errorCode(error),
        },
        references: [{ kind: "path_root", id: referenceId }],
        nextAction:
          boundedName && exactCheckEvidenceValue(resolvedPath)
            ? `Create ${JSON.stringify(resolvedPath)} or change ${JSON.stringify(`/pathRoots/${name}`)} in Host configuration and explicitly restart the daemon, then retry 'omqueue check'.`
            : `Inspect the Path root identified by ${JSON.stringify(referenceId)}, shorten its name or declared path to bounded evidence, then explicitly restart the daemon and retry 'omqueue check'.`,
      });
    }
  }
  return {
    source: "path_root",
    checkedCount: entries.length,
    unavailable: false,
    findings,
    fingerprint: sources,
  };
}

function definitionSource(context: QueueCheckContext): SourceEvaluation {
  try {
    const evaluations = context.state.readAllDefinitionReadiness();
    const findings: QueueCheckFinding[] = [];
    for (const evaluation of evaluations) {
      for (const finding of evaluation.findings) {
        findings.push({
          source: "definition",
          code: finding.code,
          severity: evaluation.status === "archived" ? "info" : "error",
          message: finding.message,
          evidence: {
            definitionId: evaluation.definitionId,
            definitionRevision: evaluation.revision,
            definitionStatus: evaluation.status,
            ...finding.evidence,
          },
          references: [
            { kind: "definition", id: evaluation.definitionId },
            ...(typeof finding.evidence.pathRoot === "string"
              ? [
                  {
                    kind: "path_root" as const,
                    id: finding.evidence.pathRoot,
                  },
                ]
              : []),
          ],
          nextAction: finding.nextAction,
        });
      }
    }
    return {
      source: "definition",
      checkedCount: evaluations.length,
      unavailable: false,
      findings,
      fingerprint: evaluations.map((evaluation) => ({
        definitionId: evaluation.definitionId,
        status: evaluation.status,
        revision: evaluation.revision,
        currentRevision: evaluation.currentRevision,
        fingerprint: evaluation.fingerprint,
      })),
    };
  } catch (error) {
    return sourceFailure(
      "definition",
      "DEFINITION_READINESS_CHECK_UNAVAILABLE",
      "Job Definition readiness could not be evaluated.",
      { kind: "storage", id: "queue.sqlite3" },
      error,
      "Verify Queue storage health, then retry 'omqueue check' to evaluate every Job Definition.",
    );
  }
}

function summarize(
  findings: readonly QueueCheckFinding[],
): readonly QueueCheckSummaryEntry[] {
  const counts = new Map<string, QueueCheckSummaryEntry>();
  for (const { code, severity } of findings) {
    const key = `${code}\u0000${severity}`;
    const count = (counts.get(key)?.count ?? 0) + 1;
    counts.set(key, { code, severity, count });
  }
  return [...counts.values()].sort(
    (left, right) =>
      left.code.localeCompare(right.code) ||
      left.severity.localeCompare(right.severity),
  );
}

export async function evaluateQueueCheck(
  context: QueueCheckContext,
): Promise<QueueCheckEvaluation> {
  let status: QueueStatus | undefined;
  let statusError: unknown;
  try {
    status = context.readStatus();
  } catch (error) {
    statusError = error;
  }

  const sourceEvaluations: SourceEvaluation[] = [
    hostConfigurationSource(context, status, statusError),
    await startupSource(context, status?.daemon.pid),
    socketSource(context),
    storageSource(context, status, statusError),
    pathRootSource(context),
    definitionSource(context),
  ];
  const findings = sourceEvaluations.flatMap((source) => source.findings);
  const summary = summarize(findings);
  const isError = (finding: QueueCheckFinding): boolean =>
    finding.severity === "error";
  const sources = sourceEvaluations.map((source) => ({
    source: source.source,
    health: source.unavailable
      ? ("unavailable" as const)
      : source.findings.some(isError)
        ? ("degraded" as const)
        : ("healthy" as const),
    checkedCount: source.checkedCount,
    findingCount: source.findings.length,
  }));
  const checkedAt = (context.now?.() ?? new Date()).toISOString();
  const fingerprint = createHash("sha256")
    .update(
      JSON.stringify({
        sources: sourceEvaluations.map((source) => ({
          source: source.source,
          checkedCount: source.checkedCount,
          unavailable: source.unavailable,
          fingerprint: source.fingerprint,
        })),
        findings,
      }),
    )
    .digest("hex");
  return {
    healthy: !findings.some(isError),
    checkedAt,
    summary,
    sources,
    findings,
    fingerprint,
  };
}

export function buildQueueCheckPage(
  evaluation: QueueCheckEvaluation,
  limit: number,
  offset: number,
  explicitLimit: boolean,
  continuation?: {
    readonly cursor: string;
    readonly nextRequest: NonNullable<QueueCheckPage["nextRequest"]>;
    readonly nextAction: string;
  },
): QueueCheckPage {
  const maximumBytes = explicitLimit
    ? MAX_CHECK_PAGE_BYTES
    : DEFAULT_CHECK_PAGE_BYTES;
  const findings: QueueCheckFinding[] = [];
  const base = {
    healthy: evaluation.healthy,
    checkedAt: evaluation.checkedAt,
    summary: evaluation.summary,
    sources: evaluation.sources,
    findingCount: evaluation.findings.length,
    limit,
    findings: [],
    hasMore: false,
    nextAction: "",
  };
  let bytes = Buffer.byteLength(JSON.stringify(base), "utf8");
  for (let index = offset; index < evaluation.findings.length; index += 1) {
    const finding = evaluation.findings[index];
    if (finding === undefined || findings.length >= limit) break;
    const findingBytes = Buffer.byteLength(JSON.stringify(finding), "utf8");
    if (bytes + findingBytes + CHECK_PAGE_RESERVE_BYTES > maximumBytes) break;
    findings.push(finding);
    bytes += findingBytes;
  }
  const hasMore = offset + findings.length < evaluation.findings.length;
  return {
    ...base,
    findings,
    hasMore,
    ...(hasMore && continuation !== undefined
      ? {
          nextCursor: continuation.cursor,
          nextRequest: continuation.nextRequest,
          nextAction: continuation.nextAction,
        }
      : {
          nextAction:
            "No further 'check' Diagnostic page is available; this evaluation is complete.",
        }),
  };
}
