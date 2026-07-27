import { TextDecoder } from "node:util";
import { Ajv2020, type AnySchema, type ErrorObject } from "ajv/dist/2020.js";
import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import { QueueDiagnosticError } from "./diagnostic.js";
import type { ArtifactRetentionView, AttemptOutput } from "./output.js";
import type { ResultArtifactView } from "./result.js";
import type {
  DiagnosticFinding,
  DiagnosticSummaryEntry,
} from "./definition-readiness.js";

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const DEFAULT_DIAGNOSTIC_FINDING_LIMIT = 50;
export const MAX_TRIGGER_DIAGNOSTIC_FINDING_LIMIT = 200;
export const DEFAULT_TRIGGER_DIAGNOSTIC_PAGE_BYTES = 64 * 1024;
const DIAGNOSTIC_CONTINUATION_RESERVE_BYTES = 4 * 1024;
const MAX_EXACT_VALIDATION_PATH_BYTES = 16 * 1024;

export type JobState =
  | "queued"
  | "running"
  | "retry_wait"
  | "succeeded"
  | "failed"
  | "cancel_requested"
  | "cancelled"
  | "unknown";

export function isWellFormedUnicode(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const codeUnit = value.charCodeAt(index);
    if (codeUnit >= 0xd800 && codeUnit <= 0xdbff) {
      if (index + 1 >= value.length) return false;
      const next = value.charCodeAt(index + 1);
      if (next < 0xdc00 || next > 0xdfff) return false;
      index += 1;
    } else if (codeUnit >= 0xdc00 && codeUnit <= 0xdfff) {
      return false;
    }
  }
  return true;
}

export interface ScheduleJobOrigin {
  readonly scheduleId: string;
  readonly scheduleRevision: number;
  readonly occurrenceId: string;
  readonly scheduledAt: string;
  readonly localMinute: string;
  readonly timeZone: string;
  readonly latenessMs: number;
}

export interface DurableJob {
  readonly jobId: string;
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly origin:
    | { readonly kind: "manual" }
    | ({ readonly kind: "schedule" } & ScheduleJobOrigin);
  readonly state: JobState;
  readonly createdAt: string;
  readonly queuedAt: string;
  readonly triggerInputBytes: number;
  readonly triggerInputSha256: string;
  readonly definitionSnapshotSha256: string;
}

export type AttemptState =
  "running" | "succeeded" | "failed" | "timed_out" | "cancelled" | "unknown";

export type AttemptOutcomeCode =
  | "COMMAND_SUCCEEDED"
  | "COMMAND_EXITED_NONZERO"
  | "COMMAND_TERMINATED_BY_SIGNAL"
  | "COMMAND_START_FAILED"
  | "OUTPUT_LIMIT_EXCEEDED"
  | "RESULT_LIMIT_EXCEEDED"
  | "RESULT_PUBLICATION_INVALID"
  | "EXECUTION_TIMED_OUT"
  | "CANCELLATION_CONFIRMED"
  | "EXECUTION_OUTCOME_UNKNOWN";

export interface LateTerminalEvidence {
  readonly attachedAt: string;
  readonly finishedAt: string;
  readonly outcome: {
    readonly code: Exclude<AttemptOutcomeCode, "EXECUTION_OUTCOME_UNKNOWN">;
    readonly diagnostic: string;
    readonly exitCode: number | null;
    readonly exitSignal: string | null;
  };
  readonly output: {
    readonly stdout: {
      readonly artifactId: string;
      readonly totalBytes: number;
    } & ArtifactRetentionView;
    readonly stderr: {
      readonly artifactId: string;
      readonly totalBytes: number;
    } & ArtifactRetentionView;
  } | null;
  readonly result: ResultArtifactView | null;
}

export interface DurableAttempt {
  readonly attemptId: string;
  readonly jobId: string;
  readonly attemptNumber: number;
  readonly state: AttemptState;
  readonly claimedAt: string;
  readonly output: AttemptOutput;
  readonly result: ResultArtifactView | null;
  readonly finishedAt?: string;
  readonly outcome?: {
    readonly code: AttemptOutcomeCode;
    readonly diagnostic: string;
    readonly exitCode: number | null;
    readonly exitSignal: string | null;
  };
  readonly lateEvidence?: LateTerminalEvidence;
}

export interface ExecutionHold {
  readonly attemptId: string;
  readonly jobId: string;
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly concurrencyKey: string | null;
  readonly status: "active" | "released";
  readonly createdAt: string;
  readonly releasedAt: string | null;
  readonly releaseReason:
    "late_terminal_evidence" | "duplicate_effects_acknowledged" | null;
  readonly duplicateEffectsAcknowledged: boolean;
}

export interface ExecutionHoldReleaseResult {
  readonly changed: boolean;
  readonly job: DurableJob;
  readonly executionHold: ExecutionHold;
}

export type CancellationRequest =
  | {
      readonly requestId: string;
      readonly attemptId: null;
      readonly jobId: string;
      readonly requestedAt: string;
      readonly status: "cancelled";
      readonly signalDeliveredAt: null;
      readonly resolvedAt: string;
    }
  | {
      readonly requestId: string;
      readonly attemptId: string;
      readonly jobId: string;
      readonly requestedAt: string;
      readonly status:
        "requested" | "late" | "cancelled" | "superseded" | "unknown";
      readonly signalDeliveredAt: string | null;
      readonly resolvedAt: string | null;
    };

export interface CancellationRequestResult {
  readonly changed: boolean;
  readonly job: DurableJob;
  readonly cancellation: CancellationRequest;
}

export interface ExecutionTimeout {
  readonly requestId: string;
  readonly attemptId: string;
  readonly jobId: string;
  readonly timeoutMs: number;
  readonly startedAt: string;
  readonly requestedAt: string | null;
  readonly status:
    | "pending"
    | "requested"
    | "not_reached"
    | "late"
    | "timed_out"
    | "superseded"
    | "unknown";
  readonly signalDeliveredAt: string | null;
  readonly resolvedAt: string | null;
  readonly automaticRetryEligible: boolean | null;
}

export interface AutomaticRetry {
  readonly failedAttemptId: string;
  readonly failedAttemptNumber: number;
  readonly nextAttemptNumber: number;
  readonly eligibleAt: string;
  readonly delayMs: number;
  readonly claimedAt: string | null;
}

export interface ManualRetry {
  readonly attemptId: string;
  readonly attemptNumber: number;
  readonly requestedAt: string;
  readonly claimedAt: string | null;
  readonly duplicateEffectsAcknowledged: boolean;
}

export interface ManualRetryResult {
  readonly changed: boolean;
  readonly job: DurableJob;
  readonly manualRetry: ManualRetry;
}

export interface JobInspection {
  readonly job: DurableJob;
  readonly attempts: readonly DurableAttempt[];
  readonly automaticRetries: readonly AutomaticRetry[];
  readonly manualRetries: readonly ManualRetry[];
  readonly deadLetter: boolean;
  readonly executionHold: ExecutionHold | null;
  readonly cancellation: CancellationRequest | null;
  readonly executionTimeout: ExecutionTimeout | null;
}

export interface TriggerValidationEvaluation {
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly checkedAt: string;
  readonly inputBytes: number;
  readonly effectiveInputByteLimit: number;
  readonly summary: readonly DiagnosticSummaryEntry[];
  readonly findings: readonly DiagnosticFinding[];
  readonly fingerprint: string;
}

export interface TriggerValidationPage {
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly checkedAt: string;
  readonly inputBytes: number;
  readonly effectiveInputByteLimit: number;
  readonly summary: readonly DiagnosticSummaryEntry[];
  readonly findings: readonly DiagnosticFinding[];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

function malformedTriggerInput(reason: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "TRIGGER_INPUT_MALFORMED",
    message: "Trigger input document is not unambiguous UTF-8 JSON.",
    evidence: { path: "/", reason },
    nextAction:
      "Provide one UTF-8 JSON value without duplicate object fields, then retry the Trigger.",
  });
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
          throw malformedTriggerInput("duplicate object field");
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

export function parseTriggerInputDocument(input: Uint8Array | string): unknown {
  let text: string;
  let parsed: unknown;
  try {
    text =
      typeof input === "string"
        ? input
        : utf8Decoder.decode(input, { stream: false });
    parsed = JSON.parse(text) as unknown;
  } catch (error) {
    throw malformedTriggerInput("invalid UTF-8 JSON");
  }
  assertUniqueObjectFields(text);
  return parsed;
}

function escapeJsonPointerToken(value: string): string {
  return value.replaceAll("~", "~0").replaceAll("/", "~1");
}

function failingInstancePath(error: ErrorObject): string {
  const base = error.instancePath.length === 0 ? "" : error.instancePath;
  const params = error.params as Record<string, unknown>;
  const child =
    typeof params.missingProperty === "string"
      ? params.missingProperty
      : typeof params.additionalProperty === "string"
        ? params.additionalProperty
        : typeof params.unevaluatedProperty === "string"
          ? params.unevaluatedProperty
          : typeof params.propertyName === "string"
            ? params.propertyName
            : undefined;
  if (child === undefined) return base.length === 0 ? "/" : base;
  return `${base}/${escapeJsonPointerToken(child)}`;
}

function boundedPathEvidence(
  value: string,
  kind: "input" | "schema",
): Readonly<Record<string, string | number | boolean>> {
  const canonicalPath = canonicalJson(value);
  const canonicalBytes = Buffer.byteLength(canonicalPath, "utf8");
  if (canonicalBytes <= MAX_EXACT_VALIDATION_PATH_BYTES) {
    return { [kind === "input" ? "path" : "schemaPath"]: value };
  }
  return {
    [kind === "input" ? "path" : "schemaPath"]:
      `(exact ${kind} path exceeds Diagnostic finding limit)`,
    [`${kind}PathCanonicalJsonBytes`]: canonicalBytes,
    [`${kind}PathCanonicalJsonSha256`]: hashUtf8(canonicalPath),
  };
}

function validationFinding(error: ErrorObject): DiagnosticFinding {
  const path = failingInstancePath(error);
  return {
    code: "TRIGGER_INPUT_SCHEMA_VIOLATION",
    severity: "error",
    message: `Trigger input does not satisfy the '${error.keyword}' schema constraint.`,
    evidence: {
      ...boundedPathEvidence(path, "input"),
      ...boundedPathEvidence(error.schemaPath, "schema"),
      keyword: error.keyword,
    },
    nextAction:
      "Correct the Trigger input at the reported path to satisfy the selected immutable Definition revision, then retry with the same Idempotency key only if no Job was accepted.",
  };
}

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function buildSummary(
  findings: readonly DiagnosticFinding[],
): readonly DiagnosticSummaryEntry[] {
  const counts = new Map<string, number>();
  for (const finding of findings) {
    counts.set(finding.code, (counts.get(finding.code) ?? 0) + 1);
  }
  return [...counts.entries()]
    .sort(([left], [right]) => compareText(left, right))
    .map(([code, count]) => ({ code, severity: "error", count }) as const);
}

export function evaluateTriggerInput(
  definitionId: string,
  definitionRevision: number,
  schema: unknown,
  input: unknown,
  canonicalInput: string,
  effectiveInputByteLimit: number,
): TriggerValidationEvaluation {
  const validator = new Ajv2020({
    allErrors: true,
    strict: false,
    validateFormats: false,
    coerceTypes: false,
    useDefaults: false,
    removeAdditional: false,
  }).compile(schema as AnySchema);
  if ((validator as { readonly $async?: boolean }).$async === true) {
    throw new QueueDiagnosticError({
      code: "DEFINITION_TRIGGER_SCHEMA_UNSUPPORTED",
      message: "Definition Trigger schema requires asynchronous validation.",
      evidence: {
        definitionId,
        definitionRevision,
        schemaKeyword: "$async",
      },
      nextAction:
        "Apply a new Definition revision without the nonstandard '$async' keyword, enable it, then retry the Trigger.",
    });
  }
  const valid = validator(input) as boolean;
  const findings = valid
    ? []
    : (validator.errors ?? [])
        .sort((left, right) => {
          const path = compareText(
            failingInstancePath(left),
            failingInstancePath(right),
          );
          if (path !== 0) return path;
          const schemaPath = compareText(left.schemaPath, right.schemaPath);
          if (schemaPath !== 0) return schemaPath;
          const keyword = compareText(left.keyword, right.keyword);
          if (keyword !== 0) return keyword;
          const params = compareText(
            canonicalJson(left.params),
            canonicalJson(right.params),
          );
          if (params !== 0) return params;
          return compareText(left.message ?? "", right.message ?? "");
        })
        .map((error) => validationFinding(error));
  const summary = buildSummary(findings);
  const inputBytes = Buffer.byteLength(canonicalInput, "utf8");
  const fingerprint = hashUtf8(
    canonicalJson({
      definitionId,
      definitionRevision,
      effectiveInputByteLimit,
      inputSha256: hashUtf8(canonicalInput),
      summary,
      findings,
    }),
  );

  return {
    definitionId,
    definitionRevision,
    checkedAt: new Date().toISOString(),
    inputBytes,
    effectiveInputByteLimit,
    summary,
    findings,
    fingerprint,
  };
}

export function pageTriggerDiagnosticFindingLimit(
  limit: number | undefined,
): number {
  if (limit === undefined) return DEFAULT_DIAGNOSTIC_FINDING_LIMIT;
  return Math.min(limit, MAX_TRIGGER_DIAGNOSTIC_FINDING_LIMIT);
}

export function buildTriggerValidationPage(
  evaluation: TriggerValidationEvaluation,
  limit = DEFAULT_DIAGNOSTIC_FINDING_LIMIT,
  offset = 0,
  nextCursor?: string,
  nextAction?: string,
): TriggerValidationPage {
  const safeLimit = pageTriggerDiagnosticFindingLimit(limit);
  const boundedFindings: DiagnosticFinding[] = [];
  const baseBytes = Buffer.byteLength(
    JSON.stringify({
      definitionId: evaluation.definitionId,
      definitionRevision: evaluation.definitionRevision,
      checkedAt: evaluation.checkedAt,
      inputBytes: evaluation.inputBytes,
      effectiveInputByteLimit: evaluation.effectiveInputByteLimit,
      summary: evaluation.summary,
      findings: [],
    }),
    "utf8",
  );
  let usedBytes = baseBytes + DIAGNOSTIC_CONTINUATION_RESERVE_BYTES;
  for (let index = offset; index < evaluation.findings.length; index += 1) {
    const finding = evaluation.findings[index];
    if (finding === undefined || boundedFindings.length >= safeLimit) break;
    const findingBytes = Buffer.byteLength(JSON.stringify(finding), "utf8");
    if (usedBytes + findingBytes > DEFAULT_TRIGGER_DIAGNOSTIC_PAGE_BYTES) {
      break;
    }
    boundedFindings.push(finding);
    usedBytes += findingBytes;
  }

  const nextOffset = offset + boundedFindings.length;
  const hasMore = nextOffset < evaluation.findings.length;
  return {
    definitionId: evaluation.definitionId,
    definitionRevision: evaluation.definitionRevision,
    checkedAt: evaluation.checkedAt,
    inputBytes: evaluation.inputBytes,
    effectiveInputByteLimit: evaluation.effectiveInputByteLimit,
    summary: evaluation.summary,
    findings: boundedFindings,
    hasMore,
    ...(hasMore && nextCursor !== undefined ? { nextCursor } : {}),
    nextAction:
      nextAction ??
      (hasMore
        ? "Use the returned Trigger validation cursor with the same request to fetch the next page."
        : "No further Trigger validation page is available; this result is complete."),
  };
}
