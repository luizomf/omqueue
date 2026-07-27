import { createHash } from "node:crypto";
import {
  accessSync,
  constants as fsConstants,
  realpathSync,
  statSync,
} from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import type {
  DefinitionApplyPayload,
  DefinitionCommand,
} from "./definition.js";
import type { HostConfiguration } from "./host-config.js";

export type DefinitionStatus = "disabled" | "enabled" | "archived";
export type DiagnosticSeverity = "error";

export interface DiagnosticFinding {
  readonly code: string;
  readonly severity: DiagnosticSeverity;
  readonly message: string;
  readonly evidence: Readonly<Record<string, string | number | boolean>>;
  readonly nextAction: string;
}

export interface DiagnosticSummaryEntry {
  readonly code: string;
  readonly severity: DiagnosticSeverity;
  readonly count: number;
}

export interface DefinitionReadinessEvaluation {
  readonly definitionId: string;
  readonly status: DefinitionStatus;
  readonly revision: number;
  readonly currentRevision: number;
  readonly ready: boolean;
  readonly checkedAt: string;
  readonly summary: readonly DiagnosticSummaryEntry[];
  readonly findings: readonly DiagnosticFinding[];
  readonly fingerprint: string;
}

export interface DefinitionReadinessPage {
  readonly definitionId: string;
  readonly status: DefinitionStatus;
  readonly revision: number;
  readonly currentRevision: number;
  readonly ready: boolean;
  readonly checkedAt: string;
  readonly summary: readonly DiagnosticSummaryEntry[];
  readonly findings: readonly DiagnosticFinding[];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

export interface DefinitionReadinessContext {
  readonly hostConfiguration: HostConfiguration;
  readonly hostConfigurationFile: string;
}

const DEFAULT_DIAGNOSTIC_FINDING_LIMIT = 50;
export const MAX_DIAGNOSTIC_FINDING_LIMIT = 200;
export const DEFAULT_DIAGNOSTIC_PAGE_BYTES = 64 * 1024;
const DIAGNOSTIC_CONTINUATION_RESERVE_BYTES = 4 * 1024;
const MAX_EXACT_DIAGNOSTIC_PATH_BYTES = 1024;
const FIXED_COMMAND_PATH = [
  "/opt/homebrew/bin",
  "/usr/local/bin",
  "/usr/bin",
  "/bin",
  "/usr/sbin",
  "/sbin",
] as const;

interface ReferencedPath {
  readonly path: string;
  readonly declaredPath: string;
  readonly declaredRootPath?: string;
  readonly resolvedPath: string;
}

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", `'\\''`)}'`;
}

function exactPathEvidenceIsBounded(value: string): boolean {
  return (
    Buffer.byteLength(value, "utf8") <= MAX_EXACT_DIAGNOSTIC_PATH_BYTES &&
    !/[\u0000-\u001f\u007f]/u.test(value)
  );
}

function oversizedPathEvidenceFinding(
  path: string,
  value: string,
  source: string,
): DiagnosticFinding {
  return {
    code: "DEFINITION_PATH_EVIDENCE_TOO_LARGE",
    severity: "error",
    message:
      "Definition path evidence cannot fit exactly in a bounded Diagnostic page.",
    evidence: {
      path,
      source,
      pathBytes: Buffer.byteLength(value, "utf8"),
      maximumExactPathBytes: MAX_EXACT_DIAGNOSTIC_PATH_BYTES,
    },
    nextAction: `Inspect this Definition revision, shorten ${JSON.stringify(path)} or its referenced Host configuration Path root to at most ${MAX_EXACT_DIAGNOSTIC_PATH_BYTES} UTF-8 bytes without control characters, then apply and check the Definition again.`,
  };
}

function boundedReferencedPath(
  path: string,
  declaredPath: string,
  resolvedPath: string,
  findings: DiagnosticFinding[],
  declaredRootPath?: string,
): ReferencedPath | undefined {
  if (!exactPathEvidenceIsBounded(resolvedPath)) {
    findings.push(
      oversizedPathEvidenceFinding(path, resolvedPath, "resolved path"),
    );
    return undefined;
  }
  return {
    path,
    declaredPath,
    ...(declaredRootPath === undefined ? {} : { declaredRootPath }),
    resolvedPath,
  };
}

function pathRootReference(
  value: string,
): { readonly root: string; readonly suffix: string } | undefined {
  if (!value.startsWith("@")) return undefined;
  const slash = value.indexOf("/");
  const root = (slash < 0 ? value.slice(1) : value.slice(1, slash)).trim();
  if (root.length === 0) return undefined;
  return { root, suffix: slash < 0 ? "" : value.slice(slash + 1) };
}

function resolveConfiguredPath(
  context: DefinitionReadinessContext,
  declaredPath: string,
): string {
  return isAbsolute(declaredPath)
    ? resolve(declaredPath)
    : resolve(dirname(context.hostConfigurationFile), declaredPath);
}

function realPathIfAccessible(path: string): string | undefined {
  try {
    return realpathSync(path);
  } catch {
    return undefined;
  }
}

function resolveWorkingDirectoryPath(
  value: string,
  fieldPath: string,
  context: DefinitionReadinessContext,
  findings: DiagnosticFinding[],
): ReferencedPath | undefined {
  if (!exactPathEvidenceIsBounded(value)) {
    findings.push(
      oversizedPathEvidenceFinding(fieldPath, value, "declared path"),
    );
    return undefined;
  }
  const rootReference = pathRootReference(value);
  if (rootReference !== undefined) {
    const declaredRootPath =
      context.hostConfiguration.pathRoots[rootReference.root];
    if (declaredRootPath === undefined) {
      findings.push({
        code: "DEFINITION_PATH_ROOT_MISSING",
        severity: "error",
        message: "Definition path root is not configured on this host.",
        evidence: {
          path: fieldPath,
          pathRoot: rootReference.root,
          declaredPath: value,
          declaredRootPath: "(not configured)",
          resolvedPath: "(unresolved)",
        },
        nextAction: `Add '/pathRoots/${rootReference.root}' to the Host configuration, restart the daemon to load it, or change ${JSON.stringify(fieldPath)} to a direct host path before retrying.`,
      });
      return undefined;
    }

    if (!exactPathEvidenceIsBounded(declaredRootPath)) {
      findings.push(
        oversizedPathEvidenceFinding(
          fieldPath,
          declaredRootPath,
          "declared Host configuration Path root",
        ),
      );
      return undefined;
    }
    const configuredRootPath = resolveConfiguredPath(context, declaredRootPath);
    if (!exactPathEvidenceIsBounded(configuredRootPath)) {
      findings.push(
        oversizedPathEvidenceFinding(
          fieldPath,
          configuredRootPath,
          "resolved Host configuration Path root",
        ),
      );
      return undefined;
    }
    const resolvedRootPath = realPathIfAccessible(configuredRootPath);
    if (resolvedRootPath === undefined) {
      findings.push({
        code: "DEFINITION_PATH_ROOT_MISSING",
        severity: "error",
        message: "Definition path root target does not exist on this host.",
        evidence: {
          path: fieldPath,
          pathRoot: rootReference.root,
          declaredPath: value,
          declaredRootPath,
          resolvedPath: configuredRootPath,
        },
        nextAction: `Create ${JSON.stringify(configuredRootPath)} or change '/pathRoots/${rootReference.root}' and restart the daemon before retrying.`,
      });
      return undefined;
    }

    return boundedReferencedPath(
      fieldPath,
      value,
      rootReference.suffix.length === 0
        ? resolvedRootPath
        : resolve(resolvedRootPath, rootReference.suffix),
      findings,
      declaredRootPath,
    );
  }

  return boundedReferencedPath(
    fieldPath,
    value,
    isAbsolute(value)
      ? resolve(value)
      : resolve(dirname(context.hostConfigurationFile), value),
    findings,
  );
}

function directExecutablePath(
  executable: string,
  workingDirectory: ReferencedPath | undefined,
  context: DefinitionReadinessContext,
  findings: DiagnosticFinding[],
): ReferencedPath | undefined {
  if (!exactPathEvidenceIsBounded(executable)) {
    findings.push(
      oversizedPathEvidenceFinding(
        "/command/executable",
        executable,
        "declared path",
      ),
    );
    return undefined;
  }
  const rootReference = pathRootReference(executable);
  if (rootReference !== undefined) {
    return resolveWorkingDirectoryPath(
      executable,
      "/command/executable",
      context,
      findings,
    );
  }

  if (!executable.includes("/")) {
    for (const directory of FIXED_COMMAND_PATH) {
      const candidate = join(directory, executable);
      try {
        const stat = statSync(candidate);
        if (!stat.isFile()) continue;
        accessSync(candidate, fsConstants.X_OK);
        return boundedReferencedPath(
          "/command/executable",
          executable,
          realpathSync(candidate),
          findings,
        );
      } catch {
        // Continue searching the fixed command PATH.
      }
    }
    findings.push({
      code: "DEFINITION_EXECUTABLE_MISSING",
      severity: "error",
      message: "Definition executable was not found on the fixed command PATH.",
      evidence: {
        path: "/command/executable",
        declaredPath: executable,
        resolvedPath: FIXED_COMMAND_PATH.join(":"),
      },
      nextAction:
        "Install the executable on the fixed command PATH, or change '/command/executable' to an absolute or Path-root-resolved executable before retrying.",
    });
    return undefined;
  }

  const basePath = isAbsolute(executable)
    ? undefined
    : (workingDirectory?.resolvedPath ??
      dirname(context.hostConfigurationFile));
  return boundedReferencedPath(
    "/command/executable",
    executable,
    basePath === undefined
      ? resolve(executable)
      : resolve(basePath, executable),
    findings,
  );
}

function executableAvailabilityFinding(
  executable: ReferencedPath,
  error: unknown,
): DiagnosticFinding {
  const nextAction = (() => {
    if (isNodeError(error) && error.code === "EACCES") {
      return `Run chmod +x ${shellQuote(executable.resolvedPath)} or choose another executable path, then retry.`;
    }
    return `Create or install ${JSON.stringify(executable.resolvedPath)}, or change '/command/executable' to a reachable executable before retrying.`;
  })();
  return {
    code: "DEFINITION_EXECUTABLE_MISSING",
    severity: "error",
    message: "Definition executable is not available on this host.",
    evidence: {
      path: executable.path,
      declaredPath: executable.declaredPath,
      ...(executable.declaredRootPath === undefined
        ? {}
        : { declaredRootPath: executable.declaredRootPath }),
      resolvedPath: executable.resolvedPath,
    },
    nextAction,
  };
}

function checkWorkingDirectory(
  workingDirectory: ReferencedPath | undefined,
  findings: DiagnosticFinding[],
): void {
  if (workingDirectory === undefined) return;
  try {
    const stat = statSync(workingDirectory.resolvedPath);
    if (!stat.isDirectory()) {
      throw new Error("resolved path is not a directory");
    }
    accessSync(workingDirectory.resolvedPath, fsConstants.X_OK);
  } catch (error) {
    findings.push({
      code: "DEFINITION_WORKING_DIRECTORY_MISSING",
      severity: "error",
      message: "Definition working directory is not available on this host.",
      evidence: {
        path: workingDirectory.path,
        declaredPath: workingDirectory.declaredPath,
        ...(workingDirectory.declaredRootPath === undefined
          ? {}
          : { declaredRootPath: workingDirectory.declaredRootPath }),
        resolvedPath: workingDirectory.resolvedPath,
      },
      nextAction:
        isNodeError(error) && error.code === "EACCES"
          ? `Grant the installation user search access to ${shellQuote(workingDirectory.resolvedPath)}, or choose another working directory, then retry.`
          : `Create ${JSON.stringify(workingDirectory.resolvedPath)} as a directory, or change '/command/workingDirectory' to an available directory before retrying.`,
    });
  }
}

function checkExecutable(
  executable: ReferencedPath | undefined,
  findings: DiagnosticFinding[],
): void {
  if (executable === undefined) return;
  try {
    const stat = statSync(executable.resolvedPath);
    if (!stat.isFile()) {
      throw new Error("resolved path is not a file");
    }
    accessSync(executable.resolvedPath, fsConstants.X_OK);
  } catch (error) {
    findings.push(executableAvailabilityFinding(executable, error));
  }
}

function limitFinding(
  path: string,
  requestedBytes: number,
  hostLimitBytes: number,
): DiagnosticFinding {
  return {
    code: "DEFINITION_LIMIT_EXCEEDS_HOST",
    severity: "error",
    message:
      "Definition resource limit exceeds the loaded Host configuration ceiling.",
    evidence: {
      path,
      requestedBytes,
      hostLimitBytes,
    },
    nextAction: `Lower ${JSON.stringify(path)} to ${hostLimitBytes} bytes or less, or raise the Host configuration ceiling at ${JSON.stringify(path.replace("/resourceLimits/", "/resources/"))} and restart the daemon before retrying.`,
  };
}

function buildSummary(
  findings: readonly DiagnosticFinding[],
): readonly DiagnosticSummaryEntry[] {
  const counts = new Map<string, number>();
  for (const finding of findings) {
    const key = `${finding.severity}:${finding.code}`;
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  return [...counts.entries()]
    .map(([key, count]) => {
      const [severity, code] = key.split(":", 2) as [
        DiagnosticSeverity,
        string,
      ];
      return { severity, code, count } as const;
    })
    .sort((left, right) =>
      left.code === right.code
        ? left.severity.localeCompare(right.severity)
        : left.code.localeCompare(right.code),
    );
}

function readinessPathSource(path: ReferencedPath | undefined): unknown {
  if (path === undefined) return null;
  try {
    const stat = statSync(path.resolvedPath);
    return {
      declaredPath: path.declaredPath,
      declaredRootPath: path.declaredRootPath ?? null,
      resolvedPath: path.resolvedPath,
      device: stat.dev,
      inode: stat.ino,
      mode: stat.mode,
      size: stat.size,
      modifiedMs: stat.mtimeMs,
    };
  } catch (error) {
    return {
      declaredPath: path.declaredPath,
      declaredRootPath: path.declaredRootPath ?? null,
      resolvedPath: path.resolvedPath,
      errorCode: isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN",
    };
  }
}

function readinessFingerprint(
  evaluation: Omit<DefinitionReadinessEvaluation, "fingerprint">,
  sources: readonly unknown[],
): string {
  return createHash("sha256")
    .update(
      JSON.stringify({
        definitionId: evaluation.definitionId,
        status: evaluation.status,
        revision: evaluation.revision,
        currentRevision: evaluation.currentRevision,
        ready: evaluation.ready,
        summary: evaluation.summary,
        findings: evaluation.findings,
        sources,
      }),
    )
    .digest("hex");
}

export type DefinitionCommandResolution =
  | { readonly resolved: true; readonly command: DefinitionCommand }
  | { readonly resolved: false; readonly diagnostic: string };

export function resolveDefinitionCommand(
  command: DefinitionCommand,
  context: DefinitionReadinessContext,
): DefinitionCommandResolution {
  const findings: DiagnosticFinding[] = [];
  const workingDirectory = resolveWorkingDirectoryPath(
    command.workingDirectory,
    "/command/workingDirectory",
    context,
    findings,
  );
  const executable = directExecutablePath(
    command.executable,
    workingDirectory,
    context,
    findings,
  );
  if (workingDirectory === undefined || executable === undefined) {
    const codes = [...new Set(findings.map((finding) => finding.code))].sort();
    return {
      resolved: false,
      diagnostic: `Command paths could not be resolved (${codes.join(", ") || "UNKNOWN"}).`,
    };
  }
  return {
    resolved: true,
    command: {
      executable: executable.resolvedPath,
      arguments: command.arguments,
      workingDirectory: workingDirectory.resolvedPath,
    },
  };
}

export function evaluateDefinitionReadiness(
  definitionId: string,
  status: DefinitionStatus,
  revision: number,
  currentRevision: number,
  payload: DefinitionApplyPayload,
  context: DefinitionReadinessContext,
): DefinitionReadinessEvaluation {
  const findings: DiagnosticFinding[] = [];
  const workingDirectory = resolveWorkingDirectoryPath(
    payload.command.workingDirectory,
    "/command/workingDirectory",
    context,
    findings,
  );
  checkWorkingDirectory(workingDirectory, findings);
  const executable = directExecutablePath(
    payload.command.executable,
    workingDirectory,
    context,
    findings,
  );
  checkExecutable(executable, findings);

  const hostResources = context.hostConfiguration.resources;
  if (
    payload.resourceLimits.triggerInputBytes > hostResources.triggerInputBytes
  ) {
    findings.push(
      limitFinding(
        "/resourceLimits/triggerInputBytes",
        payload.resourceLimits.triggerInputBytes,
        hostResources.triggerInputBytes,
      ),
    );
  }
  if (
    payload.resourceLimits.attemptOutputBytes > hostResources.attemptOutputBytes
  ) {
    findings.push(
      limitFinding(
        "/resourceLimits/attemptOutputBytes",
        payload.resourceLimits.attemptOutputBytes,
        hostResources.attemptOutputBytes,
      ),
    );
  }
  if (
    payload.resourceLimits.resultArtifactBytes >
    hostResources.resultArtifactBytes
  ) {
    findings.push(
      limitFinding(
        "/resourceLimits/resultArtifactBytes",
        payload.resourceLimits.resultArtifactBytes,
        hostResources.resultArtifactBytes,
      ),
    );
  }

  findings.sort((left, right) => {
    const pathCompare = String(left.evidence.path).localeCompare(
      String(right.evidence.path),
    );
    if (pathCompare !== 0) return pathCompare;
    return left.code.localeCompare(right.code);
  });

  const baseEvaluation = {
    definitionId,
    status,
    revision,
    currentRevision,
    ready: findings.length === 0,
    checkedAt: new Date().toISOString(),
    summary: buildSummary(findings),
    findings,
  } as const;

  return {
    ...baseEvaluation,
    fingerprint: readinessFingerprint(baseEvaluation, [
      readinessPathSource(workingDirectory),
      readinessPathSource(executable),
    ]),
  };
}

export function hasDefinitionHostCeilingFinding(
  evaluation: DefinitionReadinessEvaluation,
): boolean {
  return evaluation.findings.some(
    (finding) => finding.code === "DEFINITION_LIMIT_EXCEEDS_HOST",
  );
}

export function pageDiagnosticFindingLimit(limit: number | undefined): number {
  if (limit === undefined) return DEFAULT_DIAGNOSTIC_FINDING_LIMIT;
  if (limit > MAX_DIAGNOSTIC_FINDING_LIMIT) return MAX_DIAGNOSTIC_FINDING_LIMIT;
  return limit;
}

export function buildDefinitionReadinessPage(
  evaluation: DefinitionReadinessEvaluation,
  limit = DEFAULT_DIAGNOSTIC_FINDING_LIMIT,
  offset = 0,
  nextCursor?: string,
  nextAction?: string,
): DefinitionReadinessPage {
  const safeLimit = pageDiagnosticFindingLimit(limit);
  const boundedFindings: DiagnosticFinding[] = [];
  const baseBytes = Buffer.byteLength(
    JSON.stringify({
      definitionId: evaluation.definitionId,
      status: evaluation.status,
      revision: evaluation.revision,
      currentRevision: evaluation.currentRevision,
      ready: evaluation.ready,
      checkedAt: evaluation.checkedAt,
      summary: evaluation.summary,
      findings: [],
    }),
    "utf8",
  );
  let usedBytes = baseBytes + DIAGNOSTIC_CONTINUATION_RESERVE_BYTES;
  for (let index = offset; index < evaluation.findings.length; index += 1) {
    const finding = evaluation.findings[index];
    if (finding === undefined) break;
    if (boundedFindings.length >= safeLimit) break;
    const findingBytes = Buffer.byteLength(JSON.stringify(finding), "utf8");
    if (usedBytes + findingBytes > DEFAULT_DIAGNOSTIC_PAGE_BYTES) {
      break;
    }
    boundedFindings.push(finding);
    usedBytes += findingBytes;
  }

  const nextOffset = offset + boundedFindings.length;
  const hasMore = nextOffset < evaluation.findings.length;
  return {
    definitionId: evaluation.definitionId,
    status: evaluation.status,
    revision: evaluation.revision,
    currentRevision: evaluation.currentRevision,
    ready: evaluation.ready,
    checkedAt: evaluation.checkedAt,
    summary: evaluation.summary,
    findings: boundedFindings,
    hasMore,
    ...(hasMore && nextCursor !== undefined ? { nextCursor } : {}),
    nextAction:
      nextAction ??
      (hasMore
        ? "Use the returned readiness cursor to continue from the same Definition revision."
        : "No further 'definition readiness' page is available; this result is complete."),
  };
}
