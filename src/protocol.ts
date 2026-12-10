import { connect, createServer, type Server } from "node:net";
import { performance } from "node:perf_hooks";
import { TextDecoder } from "node:util";
import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import {
  buildQueueCheckPage,
  DEFAULT_CHECK_PAGE_BYTES,
  MAX_CHECK_PAGE_BYTES,
  type QueueCheckEvaluation,
  type QueueCheckPage,
} from "./check.js";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import { locateXdgRoots } from "./host-config.js";
import { labelValidationFailure } from "./label.js";
import {
  buildDefinitionProtectionPage,
  pageDefinitionProtectionFindingLimit,
  type DefinitionProtectionPage,
} from "./definition-protection.js";
import {
  buildDefinitionReadinessPage,
  pageDiagnosticFindingLimit,
  type DefinitionReadinessPage,
} from "./definition-readiness.js";
import {
  parseDefinitionApplyPayload,
  type DefinitionApplyDocument,
} from "./definition.js";
import {
  canonicalScheduleApplyPayload,
  extractSchedulePayload,
  parseScheduleApplyPayload,
  type ScheduleApplyDocument,
} from "./schedule.js";
import {
  DefinitionProtectionError,
  PUBLIC_SCHEDULE_LIST_STATUSES,
} from "./definition-store.js";
import type {
  DefinitionApplyExport,
  DefinitionApplyResult,
  DefinitionArchiveResult,
  DefinitionDisableResult,
  DefinitionEnableResult,
  DefinitionInspectResult,
  DefinitionListPage,
  DefinitionRevisionListPage,
  DefinitionScheduleReferenceEvaluation,
  DefinitionListCursor,
  JobListPage,
  DefinitionRevisionsCursor,
  DefinitionRestoreResult,
  ScheduleApplyExport,
  ScheduleApplyResult,
  ScheduleArchiveResult,
  ScheduleDisableResult,
  ScheduleEnableResult,
  ScheduleInspectResult,
  ScheduleListPage,
  ScheduleListStatus,
  ScheduleRevisionListPage,
  ScheduleRestoreResult,
  QueueClock,
  QueueState,
  QueueEvent,
  QueueDurableRecordCounts,
  QueueEventCatchUpBatch,
  QueueEventCursor,
} from "./definition-store.js";
import {
  buildTriggerValidationPage,
  isWellFormedUnicode,
  pageTriggerDiagnosticFindingLimit,
  type AutomaticRetry,
  type CancellationRequest,
  type CancellationRequestResult,
  type DurableAttempt,
  type DurableJob,
  type ExecutionHoldReleaseResult,
  type ExecutionTimeout,
  type JobInspection,
  type JobState,
  type ManualRetry,
  type ManualRetryResult,
  type TriggerValidationPage,
} from "./trigger.js";
import {
  OUTPUT_FIRST_BYTES,
  OUTPUT_TAIL_BYTES,
  type OutputReadResult,
  type OutputView,
} from "./output.js";

export const PROTOCOL_MAJOR = 1 as const;
export const PROTOCOL_FRAME_BYTES = 2 * 1024 * 1024;
export const QUEUE_SOCKET_NAME = "queue.sock";

const DEFAULT_LIST_LIMIT = 50;
const MAX_LIST_LIMIT = 200;
const WATCH_HEARTBEAT_MS = 5_000;
const WATCH_POLL_INTERVAL_MS = 25;
const WAKES_ATTEMPT_RUNNER: ReadonlySet<string> = new Set([
  "trigger",
  "job cancel",
  "job retry",
  "job execution-hold release",
]);

export type QueueStatusDimensionHealth =
  "healthy" | "recovering" | "degraded" | "unavailable";

export interface QueueStatusReference {
  readonly kind:
    "attempt" | "database" | "daemon" | "host_configuration" | "job";
  readonly id: string;
}

export interface QueueStatusDiagnostic {
  readonly code: string;
  readonly message: string;
  readonly evidence: Readonly<Record<string, string | number | boolean>>;
  readonly references: readonly QueueStatusReference[];
  readonly observedAt: string;
  readonly nextAction: string;
}

export interface QueueStatusDimension {
  readonly health: QueueStatusDimensionHealth;
  readonly observedAt: string;
  readonly diagnostic: QueueStatusDiagnostic | null;
}

export interface StartupRemovalCancellation {
  readonly admissionPaused: false;
}

export interface StartupRemovalBlockers {
  readonly activeAttemptCount: number;
  readonly executionHoldCount?: number;
  readonly blockerCount?: number;
  readonly limit: number;
  readonly activeAttempts: readonly {
    readonly attemptId: string;
    readonly jobId: string;
  }[];
  readonly executionHolds?: readonly {
    readonly attemptId: string;
    readonly jobId: string;
  }[];
  readonly blockers?: readonly {
    readonly kind: "active_attempt" | "execution_hold";
    readonly attemptId: string;
    readonly jobId: string;
  }[];
  readonly admissionPaused: boolean;
  readonly hasMore: boolean;
  readonly nextCursor?: string;
}

export interface QueueStatus {
  readonly overall: {
    readonly health: "healthy" | "recovering" | "degraded" | "partial";
    readonly observedAt: string;
  };
  readonly queue: {
    readonly state: "ready" | "recovering";
    readonly retryAfterMs?: number;
  };
  readonly recovery: QueueStatusDimension & {
    readonly phase: "reconciling_attempts" | "complete";
    readonly retryAfterMs: number | null;
  };
  readonly protocol: {
    readonly major: typeof PROTOCOL_MAJOR;
  };
  readonly daemon: {
    readonly version: string;
    readonly ownerId: string;
    readonly pid: number;
    readonly startedAt: string;
    readonly processStartEvidence: string;
  };
  readonly scheduler: QueueStatusDimension & {
    readonly heartbeatAt: string | null;
    readonly intervalMs: number;
  };
  readonly storage: QueueStatusDimension & {
    readonly databaseSizeBytes: number | null;
  };
  readonly migration: QueueStatusDimension & {
    readonly schemaVersion: number | null;
    readonly supportedSchemaVersion: number;
    readonly migratedFrom: number | null;
    readonly backupCreated: boolean;
  };
  readonly hostConfiguration: {
    readonly version: number;
    readonly loadedAt: string;
    readonly file: string;
    readonly disk: QueueStatusDimension & {
      readonly matchesLoaded: boolean | null;
      readonly version: number | null;
    };
  };
  readonly socket: {
    readonly path: string;
    readonly mode: "0600";
  };
  readonly durableRecords: QueueStatusDimension & {
    readonly counts: QueueDurableRecordCounts | null;
  };
  readonly queueDepth: QueueStatusDimension & {
    readonly byState: {
      readonly queued: number | null;
      readonly running: number | null;
      readonly retry_wait: number | null;
      readonly succeeded: number | null;
      readonly failed: number | null;
      readonly cancel_requested: number | null;
      readonly cancelled: number | null;
      readonly unknown: number | null;
    };
  };
  readonly deadLetters: QueueStatusDimension & {
    readonly count: number | null;
  };
  readonly capacity: QueueStatusDimension & {
    readonly configured: number;
    readonly activeAttempts: number | null;
    readonly executionHolds: number | null;
    readonly used: number | null;
    readonly available: number | null;
    readonly referencesTruncated: boolean;
  };
}

interface ProtocolStatusRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "status";
}

interface ProtocolCheckRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "check";
  readonly limit: number;
  readonly cursor?: string;
  readonly pageBytes: number;
}

interface ProtocolStartupRemovalPreflightRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "startup removal preflight" | "startup stop preflight";
  readonly daemonOwnerId: string;
  readonly daemonPid: number;
  readonly limit: number;
  readonly cursor?: string;
}

interface ProtocolStartupRemovalCancelRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "startup removal cancel" | "startup stop cancel";
  readonly daemonOwnerId: string;
  readonly daemonPid: number;
}

interface ProtocolDefinitionApplyRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition apply";
  readonly definition: DefinitionApplyDocument;
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolDefinitionInspectRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition inspect";
  readonly definitionId: string;
  readonly revision?: number;
}

interface ProtocolDefinitionListRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition list";
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolDefinitionRevisionsRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition revisions";
  readonly definitionId: string;
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolDefinitionScheduleReferencesRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition schedule references";
  readonly definitionId: string;
  readonly revision?: number;
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolDefinitionReadinessRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition readiness";
  readonly definitionId: string;
  readonly revision?: number;
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolDefinitionEnableRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition enable";
  readonly definitionId: string;
}

interface ProtocolDefinitionDisableRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition disable";
  readonly definitionId: string;
}

interface ProtocolDefinitionArchiveRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition archive";
  readonly definitionId: string;
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolDefinitionRestoreRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition restore";
  readonly definitionId: string;
}

interface ProtocolScheduleApplyRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "schedule apply";
  readonly schedule: ScheduleApplyDocument;
}

interface ProtocolScheduleIdentityRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation:
    | "schedule enable"
    | "schedule disable"
    | "schedule archive"
    | "schedule restore";
  readonly scheduleId: string;
}

interface ProtocolScheduleInspectRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "schedule inspect" | "schedule export";
  readonly scheduleId: string;
  readonly revision?: number;
}

interface ProtocolScheduleListRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "schedule list";
  readonly limit?: number;
  readonly cursor?: string;
  readonly statuses?: readonly ScheduleListStatus[];
  readonly label?: string;
}

interface ProtocolScheduleRevisionsRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "schedule revisions";
  readonly scheduleId: string;
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolJobListRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "job list";
  readonly limit?: number;
  readonly cursor?: string;
  readonly states?: readonly JobState[];
  readonly concurrencyKey?: string;
  readonly label?: string;
}

interface ProtocolJobInspectRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "job inspect";
  readonly jobId: string;
}

interface ProtocolJobCancelRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "job cancel";
  readonly jobId: string;
}

interface ProtocolJobRetryRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "job retry";
  readonly jobId: string;
  readonly recoveryKey: string;
  readonly acknowledgeDuplicateEffects: boolean;
}

interface ProtocolExecutionHoldReleaseRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "job execution-hold release";
  readonly jobId: string;
  readonly acknowledgeDuplicateEffects: true;
}

interface ProtocolOutputReadRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "output read";
  readonly artifactId: string;
  readonly cursor: number;
}

interface ProtocolTriggerRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "trigger";
  readonly definitionId: string;
  readonly idempotencyKey: string;
  readonly input: unknown;
  readonly label?: string;
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolDefinitionExportRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition export";
  readonly definitionId: string;
  readonly revision?: number;
}

interface ProtocolEventCatchUpRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "event catch-up";
  readonly limit?: number;
  readonly cursor?: string;
}

interface ProtocolWatchRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "watch";
  readonly cursor?: string;
}

type ProtocolRequest =
  | ProtocolStatusRequest
  | ProtocolCheckRequest
  | ProtocolStartupRemovalPreflightRequest
  | ProtocolStartupRemovalCancelRequest
  | ProtocolDefinitionApplyRequest
  | ProtocolDefinitionInspectRequest
  | ProtocolDefinitionListRequest
  | ProtocolDefinitionRevisionsRequest
  | ProtocolDefinitionScheduleReferencesRequest
  | ProtocolDefinitionReadinessRequest
  | ProtocolDefinitionEnableRequest
  | ProtocolDefinitionDisableRequest
  | ProtocolDefinitionArchiveRequest
  | ProtocolDefinitionRestoreRequest
  | ProtocolDefinitionExportRequest
  | ProtocolScheduleApplyRequest
  | ProtocolScheduleIdentityRequest
  | ProtocolScheduleInspectRequest
  | ProtocolScheduleListRequest
  | ProtocolScheduleRevisionsRequest
  | ProtocolJobListRequest
  | ProtocolJobInspectRequest
  | ProtocolJobCancelRequest
  | ProtocolJobRetryRequest
  | ProtocolExecutionHoldReleaseRequest
  | ProtocolOutputReadRequest
  | ProtocolTriggerRequest
  | ProtocolEventCatchUpRequest
  | ProtocolWatchRequest;

interface DefinitionListResponse {
  readonly definitions: DefinitionListPage["definitions"];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

export interface DefinitionScheduleReferencesResponse {
  readonly definitionId: string;
  readonly revision: number;
  readonly checkedAt: string;
  readonly references: DefinitionScheduleReferenceEvaluation["references"];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

interface DefinitionRevisionsResponse {
  readonly definitionId: string;
  readonly revisions: DefinitionRevisionListPage["revisions"];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

interface ScheduleListResponse {
  readonly schedules: ScheduleListPage["schedules"];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

interface ScheduleRevisionsResponse {
  readonly scheduleId: string;
  readonly revisions: ScheduleRevisionListPage["revisions"];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

export interface JobListResponse {
  readonly jobs: JobListPage["jobs"];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

export interface QueueEventCatchUpResponse {
  readonly events: readonly QueueEvent[];
  readonly availableFromSequence: number;
  readonly availableThroughSequence: number;
  readonly hasMore: boolean;
  readonly nextCursor: string;
  readonly nextAction: string;
}

export interface QueueEventWatchEventFrame {
  readonly type: "event";
  readonly event: QueueEvent;
  readonly cursor: string;
  readonly requestId?: string;
}

export interface QueueEventWatchHeartbeatFrame {
  readonly type: "heartbeat";
  readonly sentAt: string;
  readonly confirmedCursor: string;
  readonly requestId?: string;
}

export type QueueEventWatchFrame =
  QueueEventWatchEventFrame | QueueEventWatchHeartbeatFrame;

export interface QueueEventWatchConnection {
  nextFrame(): Promise<QueueEventWatchFrame>;
  acknowledge(cursor: string): Promise<void>;
  close(): Promise<void>;
}

type ProtocolSuccessResult =
  | QueueStatus
  | QueueCheckPage
  | StartupRemovalBlockers
  | StartupRemovalCancellation
  | DefinitionApplyResult
  | DefinitionEnableResult
  | DefinitionDisableResult
  | DefinitionArchiveResult
  | DefinitionRestoreResult
  | DefinitionInspectResult
  | DefinitionListResponse
  | DefinitionRevisionsResponse
  | DefinitionScheduleReferencesResponse
  | DefinitionReadinessPage
  | DefinitionProtectionPage
  | DefinitionApplyExport
  | ScheduleApplyResult
  | ScheduleEnableResult
  | ScheduleDisableResult
  | ScheduleArchiveResult
  | ScheduleRestoreResult
  | ScheduleInspectResult
  | ScheduleListResponse
  | ScheduleRevisionsResponse
  | ScheduleApplyExport
  | JobListResponse
  | DurableJob
  | JobInspection
  | CancellationRequestResult
  | ManualRetryResult
  | ExecutionHoldReleaseResult
  | OutputReadResult
  | QueueEventCatchUpResponse;

interface QueueProtocolResponse<
  T extends ProtocolSuccessResult = ProtocolSuccessResult,
> {
  readonly ok: true;
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly result: T;
}

interface ErrorResponse {
  readonly ok: false;
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly error: QueueDiagnostic;
}

type ProtocolResponse<T extends ProtocolSuccessResult = ProtocolSuccessResult> =
  QueueProtocolResponse<T> | ErrorResponse;

interface DefinitionListCursorPayload {
  readonly schema: 1;
  readonly operation: "definition list";
  readonly limit: number;
  readonly afterDefinitionId: string;
}

interface DefinitionRevisionsCursorPayload {
  readonly schema: 1;
  readonly operation: "definition revisions";
  readonly definitionId: string;
  readonly limit: number;
  readonly afterRevision: number;
}

interface DefinitionScheduleReferencesCursorPayload {
  readonly schema: 1;
  readonly operation: "definition schedule references";
  readonly definitionId: string;
  readonly revision: number;
  readonly limit: number;
  readonly offset: number;
  readonly fingerprint: string;
}

interface ScheduleListCursorPayload {
  readonly schema: 1;
  readonly operation: "schedule list";
  readonly limit: number;
  readonly statuses?: readonly ScheduleListStatus[];
  readonly labelHash?: string;
  readonly afterScheduleId: string;
}

interface ScheduleRevisionsCursorPayload {
  readonly schema: 1;
  readonly operation: "schedule revisions";
  readonly scheduleId: string;
  readonly limit: number;
  readonly afterRevision: number;
}

interface JobListCursorPayload {
  readonly schema: 1;
  readonly operation: "job list";
  readonly limit: number;
  readonly states?: readonly JobState[];
  readonly concurrencyKeyHash?: string;
  readonly labelHash?: string;
  readonly createdAt: string;
  readonly jobId: string;
}

interface DefinitionProtectionCursorPayload {
  readonly schema: 1;
  readonly operation: "definition protection";
  readonly requestOperation: "definition apply" | "definition archive";
  readonly definitionId: string;
  readonly requestHash: string;
  readonly definitionStatus: "disabled" | "enabled" | "archived";
  readonly currentRevision: number;
  readonly candidateRevision: number;
  readonly limit: number;
  readonly offset: number;
  readonly fingerprint: string;
}

interface TriggerValidationCursorPayload {
  readonly schema: 1;
  readonly operation: "trigger validation";
  readonly definitionId: string;
  readonly idempotencyKeyHash: string;
  readonly inputHash: string;
  readonly labelHash?: string;
  readonly definitionRevision: number;
  readonly limit: number;
  readonly offset: number;
  readonly fingerprint: string;
}

interface DefinitionReadinessCursorPayload {
  readonly schema: 1;
  readonly operation: "definition readiness";
  readonly definitionId: string;
  readonly revision: number;
  readonly limit: number;
  readonly offset: number;
  readonly fingerprint: string;
}

interface StartupRemovalCursorPayload {
  readonly schema: 1;
  readonly operation: "startup removal preflight" | "startup stop preflight";
  readonly daemonOwnerId: string;
  readonly daemonPid: number;
  readonly limit: number;
  readonly offset: number;
  readonly fingerprint: string;
}

interface CheckCursorPayload {
  readonly schema: 1;
  readonly operation: "check";
  readonly limit: number;
  readonly pageBytes: number;
  readonly offset: number;
  readonly checkedAt: string;
  readonly fingerprint: string;
}

interface EventCatchUpCursorPayload {
  readonly schema: 1;
  readonly operation: "event catch-up";
  readonly limit: number;
  readonly afterSequence: number;
  readonly positionAt: string;
  readonly throughSequence?: number;
}

interface WatchCursorPayload {
  readonly schema: 1;
  readonly operation: "watch";
  readonly afterSequence: number;
  readonly positionAt: string;
  readonly throughSequence?: number;
}

class ProtocolRequestError extends QueueDiagnosticError {
  readonly requestId: string | undefined;

  constructor(diagnostic: QueueDiagnostic, requestId: string | undefined) {
    super(diagnostic);
    this.name = "ProtocolRequestError";
    this.requestId = requestId;
  }
}

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const REQUEST_ID_BYTES = 256;
const REQUEST_NAME_BYTES = 256;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function protocolError(
  code: string,
  message: string,
  evidence: Readonly<Record<string, string | number | boolean>>,
  nextAction: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({ code, message, evidence, nextAction });
}

function requestError(
  diagnostic: QueueDiagnosticError,
  requestId: string | undefined,
): ProtocolRequestError {
  return new ProtocolRequestError(diagnostic.diagnostic, requestId);
}

type ProtocolFrameAppendResult = "accepted" | "frame_too_large" | "stopped";

class ProtocolFrameAccumulator {
  readonly #chunks: Buffer[] = [];
  #byteLength = 0;

  get byteLength(): number {
    return this.#byteLength;
  }

  append(
    chunk: Buffer,
    handleFrame: (frame: Buffer, remainingChunkBytes: number) => boolean,
  ): ProtocolFrameAppendResult {
    let offset = 0;
    while (offset < chunk.length) {
      const newline = chunk.indexOf(0x0a, offset);
      const fragmentEnd = newline < 0 ? chunk.length : newline;
      const fragmentLength = fragmentEnd - offset;
      if (this.#byteLength + fragmentLength > PROTOCOL_FRAME_BYTES) {
        return "frame_too_large";
      }
      if (fragmentLength > 0) {
        this.#chunks.push(chunk.subarray(offset, fragmentEnd));
        this.#byteLength += fragmentLength;
      }
      if (newline < 0) return "accepted";

      const frame = this.takeFrame();
      offset = newline + 1;
      if (!handleFrame(frame, chunk.length - offset)) return "stopped";
    }
    return "accepted";
  }

  incompleteFrame(): Buffer {
    if (this.#chunks.length === 0) return Buffer.alloc(0);
    if (this.#chunks.length === 1) return this.#chunks[0] as Buffer;
    return Buffer.concat(this.#chunks, this.#byteLength);
  }

  private takeFrame(): Buffer {
    const frame = this.incompleteFrame();
    this.#chunks.length = 0;
    this.#byteLength = 0;
    return frame;
  }
}

interface DuplicateFieldAnalysis {
  readonly first: string | undefined;
  readonly duplicateRootRequestId: boolean;
}

function analyzeDuplicateObjectFields(text: string): DuplicateFieldAnalysis {
  const stack: Array<
    | { readonly type: "array" }
    | {
        readonly type: "object";
        readonly keys: Set<string>;
        expectingKey: boolean;
      }
  > = [];
  let first: string | undefined;
  let duplicateRootRequestId = false;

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
          first ??= key;
          if (stack.length === 1 && key === "requestId") {
            duplicateRootRequestId = true;
          }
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
  return { first, duplicateRootRequestId };
}

function boundedRequestIdentity(
  parsed: Record<string, unknown>,
  duplicateRootRequestId: boolean,
): string | undefined {
  if (
    !duplicateRootRequestId &&
    typeof parsed.requestId === "string" &&
    parsed.requestId.length > 0 &&
    Buffer.byteLength(parsed.requestId, "utf8") <= REQUEST_ID_BYTES
  ) {
    return parsed.requestId;
  }
  return undefined;
}

function availableRequestIdentity(frame: Buffer): string | undefined {
  try {
    const text = utf8Decoder.decode(frame);
    const parsed = JSON.parse(text) as unknown;
    if (!isRecord(parsed)) return undefined;
    const duplicateFields = analyzeDuplicateObjectFields(text);
    return boundedRequestIdentity(
      parsed,
      duplicateFields.duplicateRootRequestId,
    );
  } catch {
    // Malformed content has no trustworthy request identity to echo.
    return undefined;
  }
}

function strictUnknownRootFields(
  parsed: Record<string, unknown>,
  allowedFields: readonly string[],
  requestId: string | undefined,
): void {
  const unknownField = Object.keys(parsed).find(
    (field) => !allowedFields.includes(field),
  );
  if (unknownField !== undefined) {
    const bounded =
      Buffer.byteLength(unknownField, "utf8") <= REQUEST_NAME_BYTES;
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol request contains an unknown field.",
        {
          path: bounded ? `/${unknownField}` : "/",
          reason: bounded
            ? "unknown field"
            : "unknown field name exceeds diagnostic limit",
        },
        bounded
          ? `Remove unknown field '/${unknownField}', then retry.`
          : "Remove the unrecognized root field, shorten field names, then retry.",
      ),
      requestId,
    );
  }
}

function decodeCursor(text: string): unknown {
  try {
    return JSON.parse(Buffer.from(text, "base64").toString("utf8"));
  } catch (error) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is not decodable.",
        {
          reason: "invalid base64 JSON cursor",
        },
        "Provide a cursor previously returned by this endpoint.",
      ),
      undefined,
    );
  }
}

function assertDefinitionListCursor(
  cursorText: string,
  limit: number,
): DefinitionListCursor {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "definition list"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "definition list" },
        "Use a cursor returned by list Definitions on a request with the same operation and query.",
      ),
      undefined,
    );
  }
  if (typeof cursor.limit !== "number" || !Number.isSafeInteger(cursor.limit)) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor contains an invalid list limit anchor.",
        {
          path: "/cursor",
          cursorLimit: -1,
        },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  if (cursor.limit !== limit) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current list query.",
        {
          path: "/cursor",
          cursorLimit: cursor.limit,
          requestedLimit: limit,
        },
        "Repeat the request with the same limit and operation as when the cursor was issued.",
      ),
      undefined,
    );
  }
  if (
    cursor.afterDefinitionId === undefined ||
    typeof cursor.afterDefinitionId !== "string"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a list anchor.",
        {
          path: "/cursor",
        },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  return { lastDefinitionId: cursor.afterDefinitionId };
}

function assertDefinitionRevisionsCursor(
  cursorText: string,
  definitionId: string,
  limit: number,
): DefinitionRevisionsCursor {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "definition revisions"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "definition revisions" },
        "Use a cursor returned by definition revisions on the same query.",
      ),
      undefined,
    );
  }
  if (cursor.definitionId !== definitionId) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor is bound to another Definition identity.",
        {
          path: "/cursor",
          cursorDefinitionId:
            typeof cursor.definitionId === "string" ? cursor.definitionId : "",
          requestedDefinitionId: definitionId,
        },
        "Request a fresh cursor for this Definition identity.",
      ),
      undefined,
    );
  }
  if (typeof cursor.limit !== "number" || !Number.isSafeInteger(cursor.limit)) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor contains an invalid revision list limit anchor.",
        {
          path: "/cursor",
          cursorLimit: -1,
          requestedLimit: limit,
        },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  if (cursor.limit !== limit) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current list query.",
        {
          path: "/cursor",
          cursorLimit: cursor.limit,
          requestedLimit: limit,
        },
        "Repeat the request with the same limit and operation as when the cursor was issued.",
      ),
      undefined,
    );
  }
  if (
    cursor.afterRevision === undefined ||
    typeof cursor.afterRevision !== "number" ||
    !Number.isSafeInteger(cursor.afterRevision) ||
    cursor.afterRevision <= 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a revision anchor.",
        { path: "/cursor" },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  return { lastRevision: cursor.afterRevision };
}

function sameScheduleListStatuses(
  first: readonly ScheduleListStatus[] | undefined,
  second: readonly ScheduleListStatus[] | undefined,
): boolean {
  return JSON.stringify(first ?? []) === JSON.stringify(second ?? []);
}

function isCanonicalScheduleListStatuses(
  value: unknown,
): value is readonly ScheduleListStatus[] {
  return (
    Array.isArray(value) &&
    value.length > 0 &&
    JSON.stringify(value) ===
      JSON.stringify(
        PUBLIC_SCHEDULE_LIST_STATUSES.filter((status) =>
          value.includes(status),
        ),
      )
  );
}

function assertDefinitionScheduleReferencesCursor(
  cursorText: string,
  definitionId: string,
  revision: number | undefined,
  limit: number,
): DefinitionScheduleReferencesCursorPayload {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "definition schedule references"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "definition schedule references" },
        "Use a cursor returned by Definition Schedule references on the same query.",
      ),
      undefined,
    );
  }
  if (
    cursor.definitionId !== definitionId ||
    cursor.limit !== limit ||
    (revision !== undefined && cursor.revision !== revision)
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the Definition Schedule-reference query.",
        { path: "/cursor", definitionId, requestedLimit: limit },
        "Repeat the request with the same Definition identity, selected revision, and effective limit.",
      ),
      undefined,
    );
  }
  if (
    !Number.isSafeInteger(cursor.revision) ||
    (cursor.revision as number) < 1 ||
    !Number.isSafeInteger(cursor.offset) ||
    (cursor.offset as number) < 1 ||
    typeof cursor.fingerprint !== "string" ||
    !/^[0-9a-f]{64}$/u.test(cursor.fingerprint)
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a Definition Schedule-reference anchor.",
        { path: "/cursor" },
        "Request a new cursor from Definition Schedule references.",
      ),
      undefined,
    );
  }
  return cursor as unknown as DefinitionScheduleReferencesCursorPayload;
}

function assertScheduleListCursor(
  cursorText: string,
  limit: number,
  statuses: readonly ScheduleListStatus[] | undefined,
  label: string | undefined,
): ScheduleListCursorPayload {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "schedule list"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "schedule list" },
        "Use a cursor returned by Schedule list on the same query.",
      ),
      undefined,
    );
  }
  if (!Number.isSafeInteger(cursor.limit)) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Schedule cursor contains an invalid page limit.",
        { path: "/cursor" },
        "Restart Schedule list without this cursor.",
      ),
      undefined,
    );
  }
  if (
    cursor.statuses !== undefined &&
    !isCanonicalScheduleListStatuses(cursor.statuses)
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Schedule cursor contains an invalid status filter.",
        { path: "/cursor" },
        "Restart Schedule list without this cursor.",
      ),
      undefined,
    );
  }
  if (
    cursor.labelHash !== undefined &&
    (typeof cursor.labelHash !== "string" ||
      !/^[0-9a-f]{64}$/u.test(cursor.labelHash))
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Schedule cursor contains an invalid Label filter binding.",
        { path: "/cursor" },
        "Restart Schedule list without this cursor.",
      ),
      undefined,
    );
  }
  const labelHash = label === undefined ? undefined : hashUtf8(label);
  if (
    cursor.limit !== limit ||
    !sameScheduleListStatuses(cursor.statuses, statuses) ||
    cursor.labelHash !== labelHash
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current Schedule list query.",
        {
          path: "/cursor",
          cursorLimit: cursor.limit as number,
          requestedLimit: limit,
          cursorStatuses:
            (
              cursor.statuses as readonly ScheduleListStatus[] | undefined
            )?.join(",") ?? "",
          requestedStatuses: statuses?.join(",") ?? "",
          labelMatches: cursor.labelHash === labelHash,
        },
        "Repeat Schedule list with the same effective limit, complete status set, and exact Label used when the cursor was issued.",
      ),
      undefined,
    );
  }
  if (
    typeof cursor.afterScheduleId !== "string" ||
    cursor.afterScheduleId.length === 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a Schedule list anchor.",
        { path: "/cursor" },
        "Request a new cursor from Schedule list.",
      ),
      undefined,
    );
  }
  return {
    schema: 1,
    operation: "schedule list",
    limit,
    ...(statuses === undefined ? {} : { statuses }),
    ...(labelHash === undefined ? {} : { labelHash }),
    afterScheduleId: cursor.afterScheduleId,
  };
}

function assertScheduleRevisionsCursor(
  cursorText: string,
  scheduleId: string,
  limit: number,
): number {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "schedule revisions"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "schedule revisions" },
        "Use a cursor returned by Schedule revisions on the same query.",
      ),
      undefined,
    );
  }
  if (cursor.scheduleId !== scheduleId || cursor.limit !== limit) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current Schedule revision query.",
        { path: "/cursor", scheduleId, requestedLimit: limit },
        "Repeat Schedule revisions with the same Schedule identity and limit.",
      ),
      undefined,
    );
  }
  if (
    !Number.isSafeInteger(cursor.afterRevision) ||
    (cursor.afterRevision as number) <= 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a Schedule revision anchor.",
        { path: "/cursor" },
        "Request a new cursor from Schedule revisions.",
      ),
      undefined,
    );
  }
  return cursor.afterRevision as number;
}

function assertWatchCursor(cursorText: string): QueueEventCursor {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    (cursor.operation !== "event catch-up" && cursor.operation !== "watch")
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "watch | event catch-up" },
        "Use a cursor returned by watch or event catch-up.",
      ),
      undefined,
    );
  }
  if (
    cursor.operation === "event catch-up" &&
    !Number.isSafeInteger(cursor.limit)
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue event cursor contains an invalid page limit.",
        { path: "/cursor" },
        "Restart watch without this cursor.",
      ),
      undefined,
    );
  }
  if (
    !Number.isSafeInteger(cursor.afterSequence) ||
    (cursor.afterSequence as number) < 0 ||
    !isExactUtcInstant(cursor.positionAt) ||
    (cursor.throughSequence !== undefined &&
      (!Number.isSafeInteger(cursor.throughSequence) ||
        (cursor.throughSequence as number) < (cursor.afterSequence as number)))
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue event cursor contains an invalid durable sequence anchor.",
        { path: "/cursor" },
        "Restart watch without this cursor.",
      ),
      undefined,
    );
  }
  return {
    afterSequence: cursor.afterSequence as number,
    positionAt: cursor.positionAt,
    ...(cursor.throughSequence === undefined
      ? {}
      : { throughSequence: cursor.throughSequence as number }),
  };
}

function assertEventCatchUpCursor(
  cursorText: string,
  limit: number,
): QueueEventCursor {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "event catch-up"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "event catch-up" },
        "Use a cursor returned by event catch-up.",
      ),
      undefined,
    );
  }
  if (!Number.isSafeInteger(cursor.limit)) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue event cursor contains an invalid page limit.",
        { path: "/cursor" },
        "Restart event catch-up without this cursor.",
      ),
      undefined,
    );
  }
  if (cursor.limit !== limit) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue event cursor does not match the current catch-up query.",
        {
          path: "/cursor",
          cursorLimit: cursor.limit as number,
          requestedLimit: limit,
        },
        "Repeat event catch-up with the same limit used when this cursor was issued.",
      ),
      undefined,
    );
  }
  if (
    !Number.isSafeInteger(cursor.afterSequence) ||
    (cursor.afterSequence as number) < 0 ||
    !isExactUtcInstant(cursor.positionAt) ||
    (cursor.throughSequence !== undefined &&
      (!Number.isSafeInteger(cursor.throughSequence) ||
        (cursor.throughSequence as number) < (cursor.afterSequence as number)))
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue event cursor contains an invalid durable sequence anchor.",
        { path: "/cursor" },
        "Restart event catch-up without this cursor.",
      ),
      undefined,
    );
  }
  return {
    afterSequence: cursor.afterSequence as number,
    positionAt: cursor.positionAt,
    ...(cursor.throughSequence === undefined
      ? {}
      : { throughSequence: cursor.throughSequence as number }),
  };
}

function encodeDefinitionListCursor(
  payload: DefinitionListCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeDefinitionRevisionsCursor(
  payload: DefinitionRevisionsCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeDefinitionScheduleReferencesCursor(
  payload: DefinitionScheduleReferencesCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeScheduleListCursor(payload: ScheduleListCursorPayload): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeScheduleRevisionsCursor(
  payload: ScheduleRevisionsCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeJobListCursor(payload: JobListCursorPayload): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeDefinitionProtectionCursor(
  payload: DefinitionProtectionCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeDefinitionReadinessCursor(
  payload: DefinitionReadinessCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeTriggerValidationCursor(
  payload: TriggerValidationCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeStartupRemovalCursor(
  payload: StartupRemovalCursorPayload,
): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeCheckCursor(payload: CheckCursorPayload): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeEventCatchUpCursor(payload: EventCatchUpCursorPayload): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function encodeWatchCursor(payload: WatchCursorPayload): string {
  return Buffer.from(JSON.stringify(payload)).toString("base64");
}

function parseLimit(value: unknown, path: string): number {
  if (value === undefined) return DEFAULT_LIST_LIMIT;
  if (!Number.isSafeInteger(value) || (value as number) <= 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue list page limit is invalid.",
        {
          path,
          reason: "expected a positive safe integer",
        },
        `Set '${path}' to a positive safe integer.`,
      ),
      undefined,
    );
  }
  const requested = value as number;
  if (requested > MAX_LIST_LIMIT) {
    return MAX_LIST_LIMIT;
  }
  return requested;
}

function assertDefinitionProtectionCursor(
  cursorText: string,
  requestOperation: "definition apply" | "definition archive",
  definitionId: string,
  requestHash: string,
  limit: number,
  requestId: string | undefined,
): DefinitionProtectionCursorPayload {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "definition protection" ||
    cursor.requestOperation !== requestOperation
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { path: "/cursor", operation: requestOperation },
        `Use a cursor returned by the same rejected '${requestOperation}' request.`,
      ),
      requestId,
    );
  }
  if (
    cursor.definitionId !== definitionId ||
    cursor.requestHash !== requestHash ||
    cursor.limit !== limit
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the rejected Definition request.",
        { path: "/cursor", operation: requestOperation },
        "Repeat the otherwise identical Definition request with the same effective limit that produced this cursor.",
      ),
      requestId,
    );
  }
  if (
    (cursor.definitionStatus !== "disabled" &&
      cursor.definitionStatus !== "enabled" &&
      cursor.definitionStatus !== "archived") ||
    !isPositiveSafeInteger(cursor.currentRevision) ||
    !isPositiveSafeInteger(cursor.candidateRevision) ||
    !Number.isSafeInteger(cursor.offset) ||
    (cursor.offset as number) < 0 ||
    typeof cursor.fingerprint !== "string" ||
    cursor.fingerprint.length === 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a Definition protection source anchor.",
        { path: "/cursor", operation: requestOperation },
        `Retry '${requestOperation}' without this cursor.`,
      ),
      requestId,
    );
  }
  return {
    schema: 1,
    operation: "definition protection",
    requestOperation,
    definitionId,
    requestHash,
    definitionStatus: cursor.definitionStatus,
    currentRevision: cursor.currentRevision as number,
    candidateRevision: cursor.candidateRevision as number,
    limit,
    offset: cursor.offset as number,
    fingerprint: cursor.fingerprint,
  };
}

function parseApplyRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionApplyRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "definition",
      "limit",
      "cursor",
    ],
    requestId,
  );
  if (!Object.hasOwn(parsed, "definition")) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue definition apply request is missing definition content.",
        { path: "/definition", reason: "missing required field" },
        "Include the full apply document under '/definition'.",
      ),
      requestId,
    );
  }

  const definition = parseDefinitionApplyPayload(parsed.definition);
  const limit = pageDefinitionProtectionFindingLimit(
    parseLimit(parsed.limit, "/limit"),
  );
  const requestHash = hashUtf8(canonicalJson(definition));
  let cursor: string | undefined;
  if (Object.hasOwn(parsed, "cursor")) {
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Definition protection cursor is invalid.",
          { path: "/cursor", reason: "must be a non-empty token" },
          "Use the cursor returned by the same rejected Definition apply request.",
        ),
        requestId,
      );
    }
    if (definition.definitionId === undefined) {
      throw requestError(
        protocolError(
          "PROTOCOL_CURSOR_MISMATCH",
          "Definition creation cannot continue a protection evaluation.",
          { path: "/cursor", operation: "definition apply" },
          "Remove the cursor when creating a Definition.",
        ),
        requestId,
      );
    }
    cursor = encodeDefinitionProtectionCursor(
      assertDefinitionProtectionCursor(
        parsed.cursor,
        "definition apply",
        definition.definitionId,
        requestHash,
        limit,
        requestId,
      ),
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition apply",
    definition,
    limit,
    ...(cursor === undefined ? {} : { cursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseScheduleApplyRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolScheduleApplyRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "schedule"],
    requestId,
  );
  if (!Object.hasOwn(parsed, "schedule")) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Schedule apply request is missing Schedule content.",
        { path: "/schedule", reason: "missing required field" },
        "Include the full Schedule apply document under '/schedule'.",
      ),
      requestId,
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "schedule apply",
    schedule: parseScheduleApplyPayload(parsed.schedule),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseDefinitionId(value: unknown, path: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue request is missing a valid definitionId.",
        { path, reason: "expected non-empty string" },
        `Set '${path}' to a known Definition identity string.`,
      ),
      undefined,
    );
  }
  return value;
}

function parseScheduleId(value: unknown, path: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue request is missing a valid scheduleId.",
        { path, reason: "expected non-empty string" },
        `Set '${path}' to a known Schedule identity string.`,
      ),
      undefined,
    );
  }
  return value;
}

function parseRevision(value: unknown, path: string): number | undefined {
  if (value === undefined) return undefined;
  if (!Number.isSafeInteger(value) || (value as number) <= 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue request revision is invalid.",
        { path, reason: "expected positive safe integer" },
        `Set '${path}' to a positive safe integer.`,
      ),
      undefined,
    );
  }
  return value as number;
}

function parseScheduleIdentityRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
  operation: ProtocolScheduleIdentityRequest["operation"],
): ProtocolScheduleIdentityRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "scheduleId"],
    requestId,
  );
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation,
    scheduleId: parseScheduleId(parsed.scheduleId, "/scheduleId"),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseScheduleInspectRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
  operation: "schedule inspect" | "schedule export",
): ProtocolScheduleInspectRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "scheduleId", "revision"],
    requestId,
  );
  const revision = parseRevision(parsed.revision, "/revision");
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation,
    scheduleId: parseScheduleId(parsed.scheduleId, "/scheduleId"),
    ...(revision === undefined ? {} : { revision }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

export function normalizeScheduleStatusFilter(
  value: unknown,
): readonly ScheduleListStatus[] {
  if (typeof value !== "string" || value.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Schedule status filter is invalid.",
        { path: "/status", reason: "expected a non-empty status token set" },
        `Set '/status' to one or more exact lowercase normally discoverable Schedule statuses joined by commas: ${PUBLIC_SCHEDULE_LIST_STATUSES.join(",")}.`,
      ),
      undefined,
    );
  }
  const requested = value.split(",");
  if (
    requested.some(
      (status) =>
        !(PUBLIC_SCHEDULE_LIST_STATUSES as readonly string[]).includes(status),
    )
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Schedule status filter is invalid.",
        {
          path: "/status",
          reason:
            "expected exact lowercase comma-separated normally discoverable Schedule statuses",
        },
        `Use only these exact tokens without whitespace or empty segments: ${PUBLIC_SCHEDULE_LIST_STATUSES.join(",")}.`,
      ),
      undefined,
    );
  }
  const statusSet = new Set(requested);
  return PUBLIC_SCHEDULE_LIST_STATUSES.filter((status) =>
    statusSet.has(status),
  );
}

export function normalizeScheduleLabelFilter(value: unknown): string {
  const failure = labelValidationFailure(value);
  if (failure !== undefined) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Schedule Label filter is invalid.",
        { path: "/label", reason: failure.reason },
        "Set '/label' to one exact nonblank well-formed Unicode Label without null bytes and at most 256 UTF-8 bytes.",
      ),
      undefined,
    );
  }
  return value as string;
}

function parseScheduleListRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolScheduleListRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "limit",
      "cursor",
      "status",
      "label",
    ],
    requestId,
  );
  const limit = parseLimit(parsed.limit, "/limit");
  const statuses = Object.hasOwn(parsed, "status")
    ? normalizeScheduleStatusFilter(parsed.status)
    : undefined;
  const label = Object.hasOwn(parsed, "label")
    ? normalizeScheduleLabelFilter(parsed.label)
    : undefined;
  let cursor: string | undefined;
  if (Object.hasOwn(parsed, "cursor")) {
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Schedule list cursor is invalid.",
          { path: "/cursor", reason: "must be a non-empty token" },
          "Use a cursor previously returned by Schedule list.",
        ),
        requestId,
      );
    }
    cursor = encodeScheduleListCursor(
      assertScheduleListCursor(parsed.cursor, limit, statuses, label),
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "schedule list",
    limit,
    ...(cursor === undefined ? {} : { cursor }),
    ...(statuses === undefined ? {} : { statuses }),
    ...(label === undefined ? {} : { label }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseScheduleRevisionsRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolScheduleRevisionsRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "scheduleId",
      "limit",
      "cursor",
    ],
    requestId,
  );
  const scheduleId = parseScheduleId(parsed.scheduleId, "/scheduleId");
  const limit = parseLimit(parsed.limit, "/limit");
  let cursor: string | undefined;
  if (Object.hasOwn(parsed, "cursor")) {
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Schedule revision cursor is invalid.",
          { path: "/cursor", reason: "must be a non-empty token" },
          "Use a cursor previously returned by Schedule revisions.",
        ),
        requestId,
      );
    }
    cursor = encodeScheduleRevisionsCursor({
      schema: 1,
      operation: "schedule revisions",
      scheduleId,
      limit,
      afterRevision: assertScheduleRevisionsCursor(
        parsed.cursor,
        scheduleId,
        limit,
      ),
    });
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "schedule revisions",
    scheduleId,
    limit,
    ...(cursor === undefined ? {} : { cursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseInspectRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionInspectRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "definitionId", "revision"],
    requestId,
  );
  const definitionId = parseDefinitionId(parsed.definitionId, "/definitionId");
  const revision = parseRevision(parsed.revision, "/revision");
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition inspect",
    definitionId,
    ...(revision === undefined ? {} : { revision }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseListRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionListRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "limit", "cursor"],
    requestId,
  );
  const limit = parseLimit(parsed.limit, "/limit");
  const canonicalCursor = (() => {
    if (!Object.hasOwn(parsed, "cursor")) return undefined;
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Definition list cursor is invalid.",
          { path: "/cursor", reason: "must be base64 token" },
          "Provide a non-empty cursor previously returned by this endpoint.",
        ),
        requestId,
      );
    }
    const cursor = assertDefinitionListCursor(parsed.cursor, limit);
    return encodeDefinitionListCursor({
      schema: 1,
      operation: "definition list",
      limit,
      afterDefinitionId: cursor.lastDefinitionId,
    });
  })();

  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition list",
    limit,
    ...(requestId === undefined ? {} : { requestId }),
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
  };
}

function parseEventCatchUpRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolEventCatchUpRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "limit", "cursor"],
    requestId,
  );
  const limit = parseLimit(parsed.limit, "/limit");
  const canonicalCursor = (() => {
    if (!Object.hasOwn(parsed, "cursor")) return undefined;
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Queue event cursor is invalid.",
          { path: "/cursor", reason: "must be base64 token" },
          "Provide a non-empty cursor previously returned by event catch-up.",
        ),
        requestId,
      );
    }
    const cursor = assertEventCatchUpCursor(parsed.cursor, limit);
    return encodeEventCatchUpCursor({
      schema: 1,
      operation: "event catch-up",
      limit,
      afterSequence: cursor.afterSequence,
      positionAt: cursor.positionAt,
      ...(cursor.throughSequence === undefined
        ? {}
        : { throughSequence: cursor.throughSequence }),
    });
  })();
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "event catch-up",
    limit,
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseWatchRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolWatchRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "cursor"],
    requestId,
  );
  const canonicalCursor = (() => {
    if (!Object.hasOwn(parsed, "cursor")) return undefined;
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Queue watch cursor is invalid.",
          { path: "/cursor", reason: "must be base64 token" },
          "Provide a non-empty cursor previously returned by watch or event catch-up.",
        ),
        requestId,
      );
    }
    const cursor = assertWatchCursor(parsed.cursor);
    return encodeWatchCursor({
      schema: 1,
      operation: "watch",
      afterSequence: cursor.afterSequence,
      positionAt: cursor.positionAt,
      ...(cursor.throughSequence === undefined
        ? {}
        : { throughSequence: cursor.throughSequence }),
    });
  })();
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "watch",
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function assertDefinitionReadinessCursor(
  cursorText: string,
  definitionId: string,
  revision: number | undefined,
  limit: number,
): DefinitionReadinessCursorPayload {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "definition readiness"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "definition readiness" },
        "Use a cursor returned by definition readiness on the same query.",
      ),
      undefined,
    );
  }
  if (cursor.definitionId !== definitionId) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor is bound to another Definition identity.",
        {
          path: "/cursor",
          cursorDefinitionId:
            typeof cursor.definitionId === "string" ? cursor.definitionId : "",
          requestedDefinitionId: definitionId,
        },
        "Request a fresh readiness cursor for this Definition identity.",
      ),
      undefined,
    );
  }
  if (typeof cursor.limit !== "number" || !Number.isSafeInteger(cursor.limit)) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor contains an invalid readiness limit anchor.",
        { path: "/cursor", cursorLimit: -1, requestedLimit: limit },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  if (cursor.limit !== limit) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current readiness query.",
        {
          path: "/cursor",
          cursorLimit: cursor.limit,
          requestedLimit: limit,
        },
        "Repeat the readiness request with the same limit and operation as when the cursor was issued.",
      ),
      undefined,
    );
  }
  if (
    typeof cursor.revision !== "number" ||
    !Number.isSafeInteger(cursor.revision) ||
    cursor.revision <= 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a readiness revision anchor.",
        { path: "/cursor" },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  if (revision !== undefined && cursor.revision !== revision) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current readiness revision.",
        {
          path: "/cursor",
          cursorRevision: cursor.revision,
          requestedRevision: revision,
        },
        "Repeat the readiness request with the same revision and limit as when the cursor was issued.",
      ),
      undefined,
    );
  }
  if (
    typeof cursor.offset !== "number" ||
    !Number.isSafeInteger(cursor.offset) ||
    cursor.offset < 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a readiness page anchor.",
        { path: "/cursor" },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  if (
    typeof cursor.fingerprint !== "string" ||
    cursor.fingerprint.length === 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a readiness source fingerprint.",
        { path: "/cursor" },
        "Request a new cursor from this endpoint.",
      ),
      undefined,
    );
  }
  return {
    schema: 1,
    operation: "definition readiness",
    definitionId,
    revision: cursor.revision,
    limit: cursor.limit,
    offset: cursor.offset,
    fingerprint: cursor.fingerprint,
  };
}

function parseRevisionsRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionRevisionsRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "definitionId",
      "limit",
      "cursor",
    ],
    requestId,
  );
  const definitionId = parseDefinitionId(parsed.definitionId, "/definitionId");
  const limit = parseLimit(parsed.limit, "/limit");

  const canonicalCursor = (() => {
    if (!Object.hasOwn(parsed, "cursor")) return undefined;
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Definition revision cursor is invalid.",
          { path: "/cursor", reason: "must be base64 token" },
          "Provide a non-empty cursor previously returned by this endpoint.",
        ),
        requestId,
      );
    }
    const cursor = assertDefinitionRevisionsCursor(
      parsed.cursor,
      definitionId,
      limit,
    );
    return encodeDefinitionRevisionsCursor({
      schema: 1,
      operation: "definition revisions",
      definitionId,
      limit,
      afterRevision: cursor.lastRevision,
    });
  })();

  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition revisions",
    definitionId,
    limit,
    ...(requestId === undefined ? {} : { requestId }),
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
  };
}

function parseDefinitionScheduleReferencesRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionScheduleReferencesRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "definitionId",
      "revision",
      "limit",
      "cursor",
    ],
    requestId,
  );
  const definitionId = parseDefinitionId(parsed.definitionId, "/definitionId");
  const revision = parseRevision(parsed.revision, "/revision");
  const limit = parseLimit(parsed.limit, "/limit");
  const canonicalCursor = (() => {
    if (parsed.cursor === undefined) return undefined;
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Definition Schedule-reference cursor is invalid.",
          { path: "/cursor" },
          "Use a non-empty cursor returned by this operation.",
        ),
        requestId,
      );
    }
    return encodeDefinitionScheduleReferencesCursor(
      assertDefinitionScheduleReferencesCursor(
        parsed.cursor,
        definitionId,
        revision,
        limit,
      ),
    );
  })();
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition schedule references",
    definitionId,
    limit,
    ...(revision === undefined ? {} : { revision }),
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseReadinessRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionReadinessRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "definitionId",
      "revision",
      "limit",
      "cursor",
    ],
    requestId,
  );
  const definitionId = parseDefinitionId(parsed.definitionId, "/definitionId");
  const revision = parseRevision(parsed.revision, "/revision");
  const limit = pageDiagnosticFindingLimit(parseLimit(parsed.limit, "/limit"));

  const canonicalCursor = (() => {
    if (!Object.hasOwn(parsed, "cursor")) return undefined;
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Definition readiness cursor is invalid.",
          { path: "/cursor", reason: "must be base64 token" },
          "Provide a non-empty cursor previously returned by this endpoint.",
        ),
        requestId,
      );
    }
    const cursor = assertDefinitionReadinessCursor(
      parsed.cursor,
      definitionId,
      revision,
      limit,
    );
    return encodeDefinitionReadinessCursor(cursor);
  })();

  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition readiness",
    definitionId,
    limit,
    ...(revision === undefined ? {} : { revision }),
    ...(requestId === undefined ? {} : { requestId }),
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
  };
}

function assertTriggerValidationCursor(
  cursorText: string,
  definitionId: string,
  idempotencyKeyHash: string,
  inputHash: string,
  labelHash: string | undefined,
  limit: number,
): TriggerValidationCursorPayload {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "trigger validation"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "trigger validation" },
        "Use a cursor returned by the same Trigger validation request.",
      ),
      undefined,
    );
  }

  if (
    cursor.definitionId !== definitionId ||
    cursor.idempotencyKeyHash !== idempotencyKeyHash ||
    cursor.inputHash !== inputHash ||
    cursor.labelHash !== labelHash ||
    cursor.limit !== limit
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current Trigger validation query.",
        { path: "/cursor" },
        "Repeat the exact Definition, Idempotency key, Trigger input, Label, and limit that produced this cursor.",
      ),
      undefined,
    );
  }
  if (
    !Number.isSafeInteger(cursor.definitionRevision) ||
    (cursor.definitionRevision as number) <= 0 ||
    !Number.isSafeInteger(cursor.offset) ||
    (cursor.offset as number) < 0 ||
    typeof cursor.fingerprint !== "string" ||
    cursor.fingerprint.length === 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is missing a Trigger validation source anchor.",
        { path: "/cursor" },
        "Restart the Trigger request without this cursor.",
      ),
      undefined,
    );
  }

  return {
    schema: 1,
    operation: "trigger validation",
    definitionId,
    idempotencyKeyHash,
    inputHash,
    ...(labelHash === undefined ? {} : { labelHash }),
    definitionRevision: cursor.definitionRevision as number,
    limit,
    offset: cursor.offset as number,
    fingerprint: cursor.fingerprint,
  };
}

export const PUBLIC_JOB_STATES = [
  "queued",
  "running",
  "retry_wait",
  "succeeded",
  "failed",
  "cancel_requested",
  "cancelled",
  "unknown",
] as const satisfies readonly JobState[];

export function normalizeJobStateFilter(value: unknown): readonly JobState[] {
  if (typeof value !== "string" || value.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Job state filter is invalid.",
        { path: "/state", reason: "expected a non-empty state token set" },
        `Set '/state' to one or more exact lowercase public Job states joined by commas: ${PUBLIC_JOB_STATES.join(",")}.`,
      ),
      undefined,
    );
  }
  const requested = value.split(",");
  if (
    requested.some(
      (state) => !(PUBLIC_JOB_STATES as readonly string[]).includes(state),
    )
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Job state filter is invalid.",
        {
          path: "/state",
          reason: "expected exact lowercase comma-separated public Job states",
        },
        `Use only these exact tokens without whitespace or empty segments: ${PUBLIC_JOB_STATES.join(",")}.`,
      ),
      undefined,
    );
  }
  const stateSet = new Set(requested);
  return PUBLIC_JOB_STATES.filter((state) => stateSet.has(state));
}

export function normalizeConcurrencyKeyFilter(value: unknown): string {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    value.includes("\0") ||
    !isWellFormedUnicode(value)
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Concurrency-key filter is invalid.",
        {
          path: "/concurrencyKey",
          reason:
            "expected a non-empty, well-formed Unicode string without null bytes",
        },
        "Set '/concurrencyKey' to the exact literal Concurrency key captured by a Job Definition revision.",
      ),
      undefined,
    );
  }
  return value;
}

export function normalizeJobLabelFilter(value: unknown): string {
  const failure = labelValidationFailure(value);
  if (failure !== undefined) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Job Label filter is invalid.",
        { path: "/label", reason: failure.reason },
        "Set '/label' to one exact nonblank well-formed Unicode Label without null bytes and at most 256 UTF-8 bytes.",
      ),
      undefined,
    );
  }
  return value as string;
}

function sameJobStates(
  first: readonly JobState[] | undefined,
  second: readonly JobState[] | undefined,
): boolean {
  return JSON.stringify(first ?? []) === JSON.stringify(second ?? []);
}

function isCanonicalJobStates(value: unknown): value is readonly JobState[] {
  return (
    Array.isArray(value) &&
    value.length > 0 &&
    JSON.stringify(value) ===
      JSON.stringify(PUBLIC_JOB_STATES.filter((state) => value.includes(state)))
  );
}

function assertJobListCursor(
  cursorText: string,
  limit: number,
  states: readonly JobState[] | undefined,
  concurrencyKey: string | undefined,
  label: string | undefined,
): JobListCursorPayload {
  const cursor = decodeCursor(cursorText);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== "job list"
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue cursor is bound to a different operation.",
        { cursor: "job list" },
        "Use a cursor returned by Job list on the same query.",
      ),
      undefined,
    );
  }
  if (!Number.isSafeInteger(cursor.limit)) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Job cursor contains an invalid page limit.",
        { path: "/cursor" },
        "Restart Job list without this cursor.",
      ),
      undefined,
    );
  }
  if (cursor.states !== undefined && !isCanonicalJobStates(cursor.states)) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Job cursor contains an invalid state filter.",
        { path: "/cursor" },
        "Restart Job list without this cursor.",
      ),
      undefined,
    );
  }
  if (
    cursor.concurrencyKeyHash !== undefined &&
    (typeof cursor.concurrencyKeyHash !== "string" ||
      !/^[0-9a-f]{64}$/u.test(cursor.concurrencyKeyHash))
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Job cursor contains an invalid Concurrency-key filter binding.",
        { path: "/cursor" },
        "Restart Job list without this cursor.",
      ),
      undefined,
    );
  }
  if (
    cursor.labelHash !== undefined &&
    (typeof cursor.labelHash !== "string" ||
      !/^[0-9a-f]{64}$/u.test(cursor.labelHash))
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Job cursor contains an invalid Label filter binding.",
        { path: "/cursor" },
        "Restart Job list without this cursor.",
      ),
      undefined,
    );
  }
  const concurrencyKeyHash =
    concurrencyKey === undefined ? undefined : hashUtf8(concurrencyKey);
  const labelHash = label === undefined ? undefined : hashUtf8(label);
  if (
    cursor.limit !== limit ||
    !sameJobStates(cursor.states, states) ||
    cursor.concurrencyKeyHash !== concurrencyKeyHash ||
    cursor.labelHash !== labelHash
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current Job list query.",
        {
          path: "/cursor",
          cursorLimit: cursor.limit as number,
          requestedLimit: limit,
          cursorStates:
            (cursor.states as readonly JobState[] | undefined)?.join(",") ?? "",
          requestedStates: states?.join(",") ?? "",
          concurrencyKeyMatches:
            cursor.concurrencyKeyHash === concurrencyKeyHash,
          labelMatches: cursor.labelHash === labelHash,
        },
        "Repeat Job list with the same effective limit, complete state set, exact Concurrency key, and exact Label used when the cursor was issued.",
      ),
      undefined,
    );
  }
  if (
    !isExactUtcInstant(cursor.createdAt) ||
    typeof cursor.jobId !== "string" ||
    cursor.jobId.length === 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_INVALID",
        "Queue Job cursor is missing a valid ordering anchor.",
        { path: "/cursor" },
        "Restart Job list without this cursor.",
      ),
      undefined,
    );
  }
  return {
    schema: 1,
    operation: "job list",
    limit,
    ...(states === undefined ? {} : { states }),
    ...(concurrencyKeyHash === undefined ? {} : { concurrencyKeyHash }),
    ...(labelHash === undefined ? {} : { labelHash }),
    createdAt: cursor.createdAt,
    jobId: cursor.jobId,
  };
}

function parseJobListRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolJobListRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "limit",
      "cursor",
      "state",
      "concurrencyKey",
      "label",
    ],
    requestId,
  );
  const limit = parseLimit(parsed.limit, "/limit");
  const states = Object.hasOwn(parsed, "state")
    ? normalizeJobStateFilter(parsed.state)
    : undefined;
  const concurrencyKey = Object.hasOwn(parsed, "concurrencyKey")
    ? normalizeConcurrencyKeyFilter(parsed.concurrencyKey)
    : undefined;
  const label = Object.hasOwn(parsed, "label")
    ? normalizeJobLabelFilter(parsed.label)
    : undefined;
  let cursor: string | undefined;
  if (Object.hasOwn(parsed, "cursor")) {
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Queue Job cursor is invalid.",
          { path: "/cursor", reason: "must be a non-empty token" },
          "Use a cursor previously returned by Job list.",
        ),
        requestId,
      );
    }
    cursor = encodeJobListCursor(
      assertJobListCursor(parsed.cursor, limit, states, concurrencyKey, label),
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "job list",
    limit,
    ...(cursor === undefined ? {} : { cursor }),
    ...(states === undefined ? {} : { states }),
    ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
    ...(label === undefined ? {} : { label }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseJobInspectRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolJobInspectRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "jobId"],
    requestId,
  );
  if (typeof parsed.jobId !== "string" || parsed.jobId.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue job inspect request is missing a valid jobId.",
        { path: "/jobId", reason: "expected non-empty string" },
        "Set '/jobId' to a known Job identity string.",
      ),
      requestId,
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "job inspect",
    jobId: parsed.jobId,
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseJobCancelRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolJobCancelRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "jobId"],
    requestId,
  );
  if (typeof parsed.jobId !== "string" || parsed.jobId.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Job Cancellation requires a valid Job identity.",
        { path: "/jobId", reason: "expected non-empty string" },
        "Set '/jobId' to the Job identity returned by Trigger or job inspect.",
      ),
      requestId,
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "job cancel",
    jobId: parsed.jobId,
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseJobRetryRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolJobRetryRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "jobId",
      "recoveryKey",
      "acknowledgeDuplicateEffects",
    ],
    requestId,
  );
  if (typeof parsed.jobId !== "string" || parsed.jobId.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Manual Retry requires a valid Job identity.",
        { path: "/jobId", reason: "expected non-empty string" },
        "Set '/jobId' to the Job identity returned by Trigger or job inspect.",
      ),
      requestId,
    );
  }
  if (
    typeof parsed.recoveryKey !== "string" ||
    parsed.recoveryKey.length === 0 ||
    !isWellFormedUnicode(parsed.recoveryKey)
  ) {
    throw requestError(
      protocolError(
        "RECOVERY_IDEMPOTENCY_KEY_INVALID",
        "Manual Retry requires one caller-supplied Recovery key.",
        {
          path: "/recoveryKey",
          reason:
            typeof parsed.recoveryKey === "string" &&
            parsed.recoveryKey.length > 0
              ? "expected well-formed Unicode without unpaired surrogate code units"
              : "expected non-empty string",
        },
        "Set '/recoveryKey' to a non-empty well-formed Unicode stable caller key for this recovery operation, then retry.",
      ),
      requestId,
    );
  }
  if (
    Object.hasOwn(parsed, "acknowledgeDuplicateEffects") &&
    parsed.acknowledgeDuplicateEffects !== true
  ) {
    throw requestError(
      protocolError(
        "DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED",
        "Manual Retry duplicate-effect acknowledgement must be literal true when provided.",
        {
          path: "/acknowledgeDuplicateEffects",
          reason: "expected literal true or omission",
        },
        "Set '/acknowledgeDuplicateEffects' to literal true only when accepting possible duplicate effects, or omit it for a failed Job.",
      ),
      requestId,
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "job retry",
    jobId: parsed.jobId,
    recoveryKey: parsed.recoveryKey,
    acknowledgeDuplicateEffects: parsed.acknowledgeDuplicateEffects === true,
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseExecutionHoldReleaseRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolExecutionHoldReleaseRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "jobId",
      "acknowledgeDuplicateEffects",
    ],
    requestId,
  );
  if (typeof parsed.jobId !== "string" || parsed.jobId.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Execution-hold release requires a valid Job identity.",
        { path: "/jobId", reason: "expected non-empty string" },
        "Set '/jobId' to the Job identity returned by Trigger or job inspect.",
      ),
      requestId,
    );
  }
  if (parsed.acknowledgeDuplicateEffects !== true) {
    throw requestError(
      protocolError(
        "DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED",
        "Execution-hold release requires explicit duplicate-effect acknowledgement.",
        {
          path: "/acknowledgeDuplicateEffects",
          reason: "expected literal true",
        },
        "Set '/acknowledgeDuplicateEffects' to literal true only after accepting that the original execution may still produce effects, then retry.",
      ),
      requestId,
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "job execution-hold release",
    jobId: parsed.jobId,
    acknowledgeDuplicateEffects: true,
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseOutputReadRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolOutputReadRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "artifactId", "cursor"],
    requestId,
  );
  if (
    typeof parsed.artifactId !== "string" ||
    parsed.artifactId.length === 0 ||
    Buffer.byteLength(parsed.artifactId, "utf8") > 256 ||
    !isWellFormedUnicode(parsed.artifactId)
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Output read request is missing a valid artifactId.",
        {
          path: "/artifactId",
          reason:
            "expected non-empty well-formed string of at most 256 UTF-8 bytes",
        },
        "Set '/artifactId' to an artifact identity returned by 'job inspect'.",
      ),
      requestId,
    );
  }
  const cursor = Object.hasOwn(parsed, "cursor") ? parsed.cursor : 0;
  if (!Number.isSafeInteger(cursor) || (cursor as number) < 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue Output byte cursor is invalid.",
        { path: "/cursor", reason: "expected non-negative safe integer" },
        "Set '/cursor' to a zero-based byte offset returned as nextCursor by a prior Output read, or omit it to start at zero.",
      ),
      requestId,
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "output read",
    artifactId: parsed.artifactId,
    cursor: cursor as number,
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseTriggerRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolTriggerRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "definitionId",
      "idempotencyKey",
      "input",
      "label",
      "limit",
      "cursor",
    ],
    requestId,
  );
  const definitionId = parseDefinitionId(parsed.definitionId, "/definitionId");
  if (
    typeof parsed.idempotencyKey !== "string" ||
    parsed.idempotencyKey.length === 0 ||
    !isWellFormedUnicode(parsed.idempotencyKey)
  ) {
    throw requestError(
      protocolError(
        "TRIGGER_IDEMPOTENCY_KEY_INVALID",
        "Manual Trigger requires one caller-supplied Idempotency key.",
        {
          path: "/idempotencyKey",
          reason:
            typeof parsed.idempotencyKey === "string" &&
            parsed.idempotencyKey.length > 0
              ? "expected well-formed Unicode without unpaired surrogate code units"
              : "expected non-empty string",
        },
        "Set '/idempotencyKey' to a non-empty well-formed Unicode stable caller key for this Trigger invocation, then retry.",
      ),
      requestId,
    );
  }
  const label = Object.hasOwn(parsed, "label") ? parsed.label : undefined;
  const labelFailure =
    label === undefined ? undefined : labelValidationFailure(label);
  if (labelFailure !== undefined) {
    throw requestError(
      protocolError(
        "TRIGGER_LABEL_INVALID",
        "Manual Trigger Label is invalid.",
        { path: "/label", reason: labelFailure.reason },
        "Set '/label' to nonblank well-formed Unicode without null bytes and at most 256 UTF-8 bytes, or omit it, then retry the Trigger.",
      ),
      requestId,
    );
  }
  if (!Object.hasOwn(parsed, "input")) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Manual Trigger request is missing Trigger input.",
        { path: "/input", reason: "missing required field" },
        "Set '/input' to one JSON value, including null when null is intended.",
      ),
      requestId,
    );
  }

  const limit = pageTriggerDiagnosticFindingLimit(
    parseLimit(parsed.limit, "/limit"),
  );
  const idempotencyKeyHash = hashUtf8(parsed.idempotencyKey);
  const inputHash = hashUtf8(canonicalJson(parsed.input));
  const labelHash = label === undefined ? undefined : hashUtf8(label as string);
  const canonicalCursor = (() => {
    if (!Object.hasOwn(parsed, "cursor")) return undefined;
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Trigger validation cursor is invalid.",
          { path: "/cursor", reason: "must be base64 token" },
          "Provide a non-empty cursor returned by the same Trigger validation request.",
        ),
        requestId,
      );
    }
    return encodeTriggerValidationCursor(
      assertTriggerValidationCursor(
        parsed.cursor,
        definitionId,
        idempotencyKeyHash,
        inputHash,
        labelHash,
        limit,
      ),
    );
  })();

  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "trigger",
    definitionId,
    idempotencyKey: parsed.idempotencyKey,
    input: parsed.input,
    ...(label === undefined ? {} : { label: label as string }),
    limit,
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseDefinitionArchiveRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionArchiveRequest {
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "definitionId",
      "limit",
      "cursor",
    ],
    requestId,
  );
  const definitionId = parseDefinitionId(parsed.definitionId, "/definitionId");
  const limit = pageDefinitionProtectionFindingLimit(
    parseLimit(parsed.limit, "/limit"),
  );
  const requestHash = hashUtf8(canonicalJson({ definitionId }));
  let cursor: string | undefined;
  if (Object.hasOwn(parsed, "cursor")) {
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Definition protection cursor is invalid.",
          { path: "/cursor", reason: "must be a non-empty token" },
          "Use the cursor returned by the same rejected Definition archive request.",
        ),
        requestId,
      );
    }
    cursor = encodeDefinitionProtectionCursor(
      assertDefinitionProtectionCursor(
        parsed.cursor,
        "definition archive",
        definitionId,
        requestHash,
        limit,
        requestId,
      ),
    );
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition archive",
    definitionId,
    limit,
    ...(cursor === undefined ? {} : { cursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseLifecycleRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
  operation: "definition disable" | "definition restore",
): ProtocolDefinitionDisableRequest | ProtocolDefinitionRestoreRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "definitionId"],
    requestId,
  );
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation,
    definitionId: parseDefinitionId(parsed.definitionId, "/definitionId"),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseEnableRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionEnableRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "definitionId"],
    requestId,
  );
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition enable",
    definitionId: parseDefinitionId(parsed.definitionId, "/definitionId"),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseExportRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionExportRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "definitionId", "revision"],
    requestId,
  );
  const definitionId = parseDefinitionId(parsed.definitionId, "/definitionId");
  const revision = parseRevision(parsed.revision, "/revision");
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition export",
    definitionId,
    ...(revision === undefined ? {} : { revision }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseStatusRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolStatusRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation"],
    requestId,
  );
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "status",
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseCheckRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolCheckRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "limit", "cursor"],
    requestId,
  );
  const limit = parseLimit(parsed.limit, "/limit");
  let cursor: CheckCursorPayload | undefined;
  if (parsed.cursor !== undefined) {
    if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
      throw requestError(
        protocolError(
          "PROTOCOL_REQUEST_INVALID",
          "Queue check cursor is invalid.",
          { path: "/cursor", reason: "expected a non-empty token" },
          "Use the opaque cursor returned by the preceding Queue check page.",
        ),
        requestId,
      );
    }
    const decoded = decodeCursor(parsed.cursor);
    if (
      !isRecord(decoded) ||
      decoded.schema !== 1 ||
      decoded.operation !== "check" ||
      !Number.isSafeInteger(decoded.limit) ||
      !Number.isSafeInteger(decoded.pageBytes) ||
      !Number.isSafeInteger(decoded.offset) ||
      (decoded.offset as number) <= 0 ||
      !isExactUtcInstant(decoded.checkedAt) ||
      typeof decoded.fingerprint !== "string" ||
      decoded.fingerprint.length === 0
    ) {
      throw requestError(
        protocolError(
          "PROTOCOL_CURSOR_INVALID",
          "Queue cursor is bound to a different or invalid operation.",
          { path: "/cursor", operation: "check" },
          "Restart 'omqueue check' without a cursor.",
        ),
        requestId,
      );
    }
    cursor = decoded as unknown as CheckCursorPayload;
    if (cursor.limit !== limit) {
      throw requestError(
        protocolError(
          "PROTOCOL_CURSOR_MISMATCH",
          "Queue check cursor does not match the current query.",
          { path: "/cursor", cursorLimit: cursor.limit, requestedLimit: limit },
          `Repeat Queue check with limit ${cursor.limit} and the unchanged cursor.`,
        ),
        requestId,
      );
    }
  }
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "check",
    limit,
    pageBytes:
      cursor?.pageBytes ??
      (parsed.limit === undefined
        ? DEFAULT_CHECK_PAGE_BYTES
        : MAX_CHECK_PAGE_BYTES),
    ...(typeof parsed.cursor === "string" ? { cursor: parsed.cursor } : {}),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseStartupRemovalRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
):
  ProtocolStartupRemovalPreflightRequest | ProtocolStartupRemovalCancelRequest {
  const preflight =
    parsed.operation === "startup removal preflight" ||
    parsed.operation === "startup stop preflight";
  strictUnknownRootFields(
    parsed,
    [
      "protocolVersion",
      "requestId",
      "operation",
      "daemonOwnerId",
      "daemonPid",
      ...(preflight ? ["limit", "cursor"] : []),
    ],
    requestId,
  );
  if (
    typeof parsed.daemonOwnerId !== "string" ||
    parsed.daemonOwnerId.length === 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Startup removal requires a daemon owner identity.",
        { path: "/daemonOwnerId", reason: "expected non-empty string" },
        "Set '/daemonOwnerId' to the owner identity returned by the immediately preceding Queue status response.",
      ),
      requestId,
    );
  }
  if (
    !Number.isSafeInteger(parsed.daemonPid) ||
    (parsed.daemonPid as number) <= 0
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Startup removal requires a daemon PID.",
        { path: "/daemonPid", reason: "expected positive safe integer" },
        "Set '/daemonPid' to the PID returned by the immediately preceding Queue status response.",
      ),
      requestId,
    );
  }
  const identity = {
    protocolVersion: PROTOCOL_MAJOR,
    daemonOwnerId: parsed.daemonOwnerId,
    daemonPid: parsed.daemonPid as number,
    ...(requestId === undefined ? {} : { requestId }),
  };
  if (!preflight) {
    return {
      ...identity,
      operation:
        parsed.operation === "startup stop cancel"
          ? "startup stop cancel"
          : "startup removal cancel",
    };
  }
  if (
    parsed.cursor !== undefined &&
    (typeof parsed.cursor !== "string" || parsed.cursor.length === 0)
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Startup removal cursor is invalid.",
        { path: "/cursor", reason: "expected non-empty string" },
        "Provide the cursor returned by the preceding startup removal blocker page.",
      ),
      requestId,
    );
  }
  return {
    ...identity,
    operation:
      parsed.operation === "startup stop preflight"
        ? "startup stop preflight"
        : "startup removal preflight",
    limit: parseLimit(parsed.limit, "/limit"),
    ...(typeof parsed.cursor === "string" ? { cursor: parsed.cursor } : {}),
  };
}

function parseRequest(frame: Buffer): ProtocolRequest {
  let text: string;
  try {
    text = utf8Decoder.decode(frame);
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "PROTOCOL_FRAME_MALFORMED",
        message: "Queue-protocol request is not valid UTF-8.",
        evidence: { reason: "invalid UTF-8" },
        nextAction: "Encode one request object as UTF-8 NDJSON, then retry.",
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
        code: "PROTOCOL_FRAME_MALFORMED",
        message: "Queue-protocol request is not valid JSON.",
        evidence: { reason: "JSON syntax error" },
        nextAction: "Send one valid JSON request object followed by a newline.",
      },
      { cause: error },
    );
  }

  const duplicateFields = analyzeDuplicateObjectFields(text);
  const availableRequestId = isRecord(parsed)
    ? boundedRequestIdentity(parsed, duplicateFields.duplicateRootRequestId)
    : undefined;
  if (duplicateFields.first !== undefined) {
    const duplicateFieldIsBounded =
      Buffer.byteLength(duplicateFields.first, "utf8") <= REQUEST_NAME_BYTES;
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol request contains a duplicate object field.",
        {
          field: duplicateFieldIsBounded
            ? duplicateFields.first
            : "field name exceeds diagnostic limit",
          reason: "duplicate object field",
        },
        duplicateFieldIsBounded
          ? `Keep exactly one '${duplicateFields.first}' field in that object, then retry.`
          : "Keep exactly one occurrence of each object field, shorten field names, then retry.",
      ),
      availableRequestId,
    );
  }

  if (!isRecord(parsed)) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol request shape is invalid.",
        { path: "/", reason: "expected an object" },
        "Send one versioned Queue-protocol request object.",
      ),
      undefined,
    );
  }

  const requestId = availableRequestId;
  if (Object.hasOwn(parsed, "requestId") && requestId === undefined) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol request identity is invalid.",
        {
          path: "/requestId",
          reason: `expected a non-empty string of at most ${REQUEST_ID_BYTES} UTF-8 bytes`,
        },
        `Set 'requestId' to a non-empty string of at most ${REQUEST_ID_BYTES} UTF-8 bytes, then retry.`,
      ),
      undefined,
    );
  }

  if (!Number.isSafeInteger(parsed.protocolVersion)) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol major is missing or invalid.",
        { path: "/protocolVersion", reason: "expected an integer" },
        "Set 'protocolVersion' to the integer 1, then retry.",
      ),
      requestId,
    );
  }
  if (parsed.protocolVersion !== PROTOCOL_MAJOR) {
    throw requestError(
      protocolError(
        "PROTOCOL_VERSION_UNSUPPORTED",
        "Queue-protocol major is unsupported.",
        {
          receivedMajor: parsed.protocolVersion as number,
          supportedMajor: PROTOCOL_MAJOR,
        },
        "Set 'protocolVersion' to 1 using the version 1 request shape, or upgrade the client and daemon to a mutually supported major.",
      ),
      requestId,
    );
  }

  if (typeof parsed.operation !== "string" || parsed.operation.length === 0) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol operation is missing or invalid.",
        { path: "/operation", reason: "expected a non-empty string" },
        "Set 'operation' to a supported Queue-protocol operation, then retry.",
      ),
      requestId,
    );
  }
  if (Buffer.byteLength(parsed.operation, "utf8") > REQUEST_NAME_BYTES) {
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol operation name is too large.",
        {
          path: "/operation",
          maximumBytes: REQUEST_NAME_BYTES,
        },
        `Set 'operation' to a supported name of at most ${REQUEST_NAME_BYTES} UTF-8 bytes, then retry.`,
      ),
      requestId,
    );
  }

  try {
    if (parsed.operation === "status") {
      return parseStatusRequest(parsed, requestId);
    }
    if (parsed.operation === "check") {
      return parseCheckRequest(parsed, requestId);
    }
    if (
      parsed.operation === "startup removal preflight" ||
      parsed.operation === "startup removal cancel" ||
      parsed.operation === "startup stop preflight" ||
      parsed.operation === "startup stop cancel"
    ) {
      return parseStartupRemovalRequest(parsed, requestId);
    }
    if (parsed.operation === "definition apply") {
      return parseApplyRequest(parsed, requestId);
    }
    if (parsed.operation === "definition inspect") {
      return parseInspectRequest(parsed, requestId);
    }
    if (parsed.operation === "definition list") {
      return parseListRequest(parsed, requestId);
    }
    if (parsed.operation === "definition revisions") {
      return parseRevisionsRequest(parsed, requestId);
    }
    if (parsed.operation === "definition readiness") {
      return parseReadinessRequest(parsed, requestId);
    }
    if (parsed.operation === "definition schedule references") {
      return parseDefinitionScheduleReferencesRequest(parsed, requestId);
    }
    if (parsed.operation === "definition enable") {
      return parseEnableRequest(parsed, requestId);
    }
    if (parsed.operation === "definition archive") {
      return parseDefinitionArchiveRequest(parsed, requestId);
    }
    if (
      parsed.operation === "definition disable" ||
      parsed.operation === "definition restore"
    ) {
      return parseLifecycleRequest(parsed, requestId, parsed.operation);
    }
    if (parsed.operation === "definition export") {
      return parseExportRequest(parsed, requestId);
    }
    if (parsed.operation === "schedule apply") {
      return parseScheduleApplyRequest(parsed, requestId);
    }
    if (
      parsed.operation === "schedule enable" ||
      parsed.operation === "schedule disable" ||
      parsed.operation === "schedule archive" ||
      parsed.operation === "schedule restore"
    ) {
      return parseScheduleIdentityRequest(parsed, requestId, parsed.operation);
    }
    if (
      parsed.operation === "schedule inspect" ||
      parsed.operation === "schedule export"
    ) {
      return parseScheduleInspectRequest(parsed, requestId, parsed.operation);
    }
    if (parsed.operation === "schedule list") {
      return parseScheduleListRequest(parsed, requestId);
    }
    if (parsed.operation === "schedule revisions") {
      return parseScheduleRevisionsRequest(parsed, requestId);
    }
    if (parsed.operation === "job list") {
      return parseJobListRequest(parsed, requestId);
    }
    if (parsed.operation === "job inspect") {
      return parseJobInspectRequest(parsed, requestId);
    }
    if (parsed.operation === "job cancel") {
      return parseJobCancelRequest(parsed, requestId);
    }
    if (parsed.operation === "job retry") {
      return parseJobRetryRequest(parsed, requestId);
    }
    if (parsed.operation === "job execution-hold release") {
      return parseExecutionHoldReleaseRequest(parsed, requestId);
    }
    if (parsed.operation === "output read") {
      return parseOutputReadRequest(parsed, requestId);
    }
    if (parsed.operation === "trigger") {
      return parseTriggerRequest(parsed, requestId);
    }
    if (parsed.operation === "event catch-up") {
      return parseEventCatchUpRequest(parsed, requestId);
    }
    if (parsed.operation === "watch") {
      return parseWatchRequest(parsed, requestId);
    }

    throw requestError(
      protocolError(
        "PROTOCOL_OPERATION_UNSUPPORTED",
        "Queue-protocol operation is unsupported.",
        {
          operation: parsed.operation,
          supportedOperation:
            "status | check | definition apply | definition inspect | definition list | definition revisions | definition readiness | definition schedule references | definition enable | definition disable | definition archive | definition restore | definition export | schedule apply | schedule enable | schedule disable | schedule archive | schedule restore | schedule inspect | schedule list | schedule revisions | schedule export | job list | job inspect | job cancel | job retry | job execution-hold release | output read | trigger | event catch-up | watch",
        },
        "Set 'operation' to a supported status, check, Definition, Schedule, Job, Output, Trigger, event catch-up, or watch operation.",
      ),
      requestId,
    );
  } catch (error) {
    if (error instanceof ProtocolRequestError) {
      if (error.requestId !== undefined || requestId === undefined) throw error;
      throw new ProtocolRequestError(error.diagnostic, requestId);
    }
    if (isQueueDiagnosticError(error)) throw requestError(error, requestId);
    throw new ProtocolRequestError(ordinaryUnexpectedError(), requestId);
  }
}

function responseLine(response: unknown): string {
  return `${JSON.stringify(response)}\n`;
}

function listContinuationAction(
  operation: "definition list" | "definition revisions",
  limit: number,
  nextCursor: string | undefined,
  definitionId?: string,
): string {
  if (nextCursor === undefined) {
    return `No further '${operation}' page is available; this result is complete.`;
  }
  const nextRequest = {
    protocolVersion: PROTOCOL_MAJOR,
    operation,
    ...(definitionId === undefined ? {} : { definitionId }),
    limit,
    cursor: nextCursor,
  };
  return `Send ${JSON.stringify(nextRequest)} on a new connection to fetch the next page.`;
}

function scheduleListContinuationAction(
  operation: "schedule list" | "schedule revisions",
  limit: number,
  nextCursor: string | undefined,
  scheduleId?: string,
  statuses?: readonly ScheduleListStatus[],
  label?: string,
): string {
  if (nextCursor === undefined) {
    return `No further '${operation}' page is available; this result is complete.`;
  }
  if (label !== undefined) {
    return `Repeat the same Schedule list query with unchanged complete status set, exact Label, and effective limit ${limit}, adding cursor ${JSON.stringify(nextCursor)}, to fetch the next page.`;
  }
  return `Send ${JSON.stringify({
    protocolVersion: PROTOCOL_MAJOR,
    operation,
    ...(scheduleId === undefined ? {} : { scheduleId }),
    ...(statuses === undefined ? {} : { status: statuses.join(",") }),
    limit,
    cursor: nextCursor,
  })} on a new connection to fetch the next page.`;
}

function jobListContinuationAction(
  limit: number,
  nextCursor: string | undefined,
  states: readonly JobState[] | undefined,
  concurrencyKey: string | undefined,
  label: string | undefined,
): string {
  if (nextCursor === undefined) {
    return "No further 'job list' page is available; this result is complete.";
  }
  if (concurrencyKey !== undefined || label !== undefined) {
    return `Repeat the same Job list query with unchanged filters and effective limit ${limit}, adding cursor ${JSON.stringify(nextCursor)}, to fetch the next older Job page.`;
  }
  const state = states?.join(",");
  return `Run ${JSON.stringify(`omqueue job list --limit ${limit}${state === undefined ? "" : ` --state ${state}`} --cursor ${nextCursor}`)} or send ${JSON.stringify({ protocolVersion: PROTOCOL_MAJOR, operation: "job list", limit, ...(state === undefined ? {} : { state }), cursor: nextCursor })} on a new connection to fetch the next older Job page.`;
}

function triggerValidationContinuationAction(
  limit: number,
  nextCursor: string | undefined,
): string {
  if (nextCursor === undefined) {
    return "No further Trigger validation page is available; this result is complete.";
  }
  return `Repeat the same Trigger request with unchanged definitionId, idempotencyKey, input, and Label, setting limit=${limit} and cursor=${JSON.stringify(nextCursor)} to fetch the next validation page.`;
}

function definitionProtectionContinuationAction(
  operation: "definition apply" | "definition archive",
  definitionId: string,
  limit: number,
  nextCursor: string | undefined,
): string {
  if (nextCursor === undefined) {
    return "No further Definition protection page is available; this evaluation is complete.";
  }
  if (operation === "definition archive") {
    return `Send ${JSON.stringify({
      protocolVersion: PROTOCOL_MAJOR,
      operation,
      definitionId,
      limit,
      cursor: nextCursor,
    })} on a new connection to fetch the next blocker page without mutating state.`;
  }
  return `Repeat the same 'definition apply' request with unchanged definition content, setting limit=${limit} and cursor=${JSON.stringify(nextCursor)} to fetch the next incompatibility page without mutating state.`;
}

function eventCatchUpContinuationAction(
  limit: number,
  cursor: string,
  hasMore: boolean,
): string {
  const command = `omqueue event catch-up --limit ${limit} --cursor ${JSON.stringify(cursor)}`;
  return hasMore
    ? `Run ${command} now to fetch the rest of this deterministic catch-up window.`
    : `Retain nextCursor and run ${command} later to resume after sequence progress already returned.`;
}

function readinessContinuationAction(
  definitionId: string,
  revision: number,
  limit: number,
  nextCursor: string | undefined,
): string {
  if (nextCursor === undefined) {
    return "No further 'definition readiness' page is available; this result is complete.";
  }
  return `Send ${JSON.stringify({
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition readiness",
    definitionId,
    revision,
    limit,
    cursor: nextCursor,
  })} on a new connection to fetch the next readiness page.`;
}

interface QueueEventWatchSuccessLine {
  readonly ok: true;
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly type: "event" | "heartbeat";
}

interface ActiveWatchStream {
  handleClientFrame(frame: Buffer): void;
  close(): void;
}

function ordinaryExtraRequestDiagnostic(): QueueDiagnosticError {
  return protocolError(
    "PROTOCOL_EXTRA_REQUEST",
    "Ordinary Queue-protocol connection contains data after its request frame.",
    { reason: "extra data after first NDJSON frame" },
    "Open a new connection for each ordinary Queue-protocol request.",
  );
}

function currentClockInstant(clock: QueueClock): string {
  const instant = clock.now();
  if (Number.isNaN(instant.getTime())) {
    throw new QueueDiagnosticError({
      code: "QUEUE_CLOCK_INVALID",
      message: "Queue clock returned an invalid UTC instant.",
      evidence: {},
      nextAction: "Restore the Queue daemon's system clock, then retry.",
    });
  }
  return instant.toISOString();
}

function sameEventCursor(
  left: QueueEventCursor | undefined,
  right: QueueEventCursor,
): boolean {
  return (
    left !== undefined &&
    left.afterSequence === right.afterSequence &&
    left.positionAt === right.positionAt &&
    left.throughSequence === right.throughSequence
  );
}

function watchAckInvalid(
  evidence: Readonly<Record<string, string | number | boolean>>,
  nextAction = "Send one watch acknowledgement frame with the latest cursor previously returned by the stream, or reconnect using the last confirmed watch cursor.",
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "WATCH_ACK_INVALID",
    message: "Watch acknowledgement is invalid.",
    evidence,
    nextAction,
  });
}

function decodeWatchAcknowledgementCursor(
  cursorText: string,
): QueueEventCursor {
  let cursor: unknown;
  try {
    cursor = JSON.parse(Buffer.from(cursorText, "base64").toString("utf8"));
  } catch {
    throw watchAckInvalid(
      { path: "/cursor", reason: "invalid base64 JSON cursor" },
      "Send '/cursor' as a non-empty watch or event catch-up cursor previously returned by the stream.",
    );
  }
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    (cursor.operation !== "watch" && cursor.operation !== "event catch-up")
  ) {
    throw watchAckInvalid(
      { path: "/cursor", reason: "expected a watch or event catch-up cursor" },
      "Acknowledge only a cursor previously returned by watch or event catch-up.",
    );
  }
  if (
    cursor.operation === "event catch-up" &&
    !Number.isSafeInteger(cursor.limit)
  ) {
    throw watchAckInvalid({ path: "/cursor", reason: "invalid page limit" });
  }
  if (
    !Number.isSafeInteger(cursor.afterSequence) ||
    (cursor.afterSequence as number) < 0 ||
    !isExactUtcInstant(cursor.positionAt) ||
    (cursor.throughSequence !== undefined &&
      (!Number.isSafeInteger(cursor.throughSequence) ||
        (cursor.throughSequence as number) < (cursor.afterSequence as number)))
  ) {
    throw watchAckInvalid(
      { path: "/cursor", reason: "invalid durable sequence anchor" },
      "Acknowledge only a cursor previously returned by this watch stream.",
    );
  }
  return {
    afterSequence: cursor.afterSequence as number,
    positionAt: cursor.positionAt,
    ...(cursor.throughSequence === undefined
      ? {}
      : { throughSequence: cursor.throughSequence as number }),
  };
}

function parseWatchAcknowledgementFrame(frame: Buffer): QueueEventCursor {
  let text: string;
  try {
    text = utf8Decoder.decode(frame);
  } catch (error) {
    throw watchAckInvalid(
      { path: "/", reason: "invalid UTF-8" },
      "Send one UTF-8 JSON watch acknowledgement frame terminated by a newline.",
    );
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(text) as unknown;
  } catch {
    throw watchAckInvalid(
      { path: "/", reason: "JSON syntax error" },
      "Send one valid JSON watch acknowledgement object terminated by a newline.",
    );
  }

  const duplicates = analyzeDuplicateObjectFields(text);
  if (duplicates.first !== undefined) {
    throw watchAckInvalid(
      { field: duplicates.first, reason: "duplicate object field" },
      `Keep exactly one '${duplicates.first}' field in the watch acknowledgement, then retry.`,
    );
  }
  if (!isRecord(parsed)) {
    throw watchAckInvalid(
      { path: "/", reason: "expected an object" },
      "Send one watch acknowledgement object with fields 'type' and 'cursor'.",
    );
  }
  for (const key of Object.keys(parsed)) {
    if (key !== "type" && key !== "cursor") {
      throw watchAckInvalid(
        { path: `/${key}`, reason: "unknown field" },
        `Remove unknown field '/${key}' from the watch acknowledgement, then retry.`,
      );
    }
  }
  if (parsed.type !== "ack") {
    throw watchAckInvalid(
      { path: "/type", reason: "expected 'ack'" },
      "Set '/type' to 'ack' in the watch acknowledgement frame, then retry.",
    );
  }
  if (typeof parsed.cursor !== "string" || parsed.cursor.length === 0) {
    throw watchAckInvalid(
      { path: "/cursor", reason: "must be non-empty base64 token" },
      "Set '/cursor' to a non-empty watch cursor previously returned by the stream, then retry.",
    );
  }
  return decodeWatchAcknowledgementCursor(parsed.cursor);
}

function ordinaryUnexpectedError(): QueueDiagnostic {
  return {
    code: "OMQUEUE_INTERNAL_ERROR",
    message: "OMQueue encountered an unexpected protocol error.",
    evidence: {},
    nextAction: "Close the connection and retry the request.",
  };
}

function throwDefinitionProtectionPage(
  error: DefinitionProtectionError,
  request: ProtocolDefinitionApplyRequest | ProtocolDefinitionArchiveRequest,
): never {
  const limit = pageDefinitionProtectionFindingLimit(request.limit);
  const cursorPayload =
    request.cursor === undefined
      ? undefined
      : (decodeCursor(request.cursor) as DefinitionProtectionCursorPayload);
  const offset = cursorPayload?.offset ?? 0;
  const preliminary = buildDefinitionProtectionPage(
    error.evaluation,
    limit,
    offset,
  );
  const nextOffset = offset + preliminary.findings.length;
  const definitionId = error.evaluation.definitionId;
  const requestHash =
    request.operation === "definition apply"
      ? hashUtf8(canonicalJson(request.definition))
      : hashUtf8(canonicalJson({ definitionId }));
  const nextCursor = preliminary.hasMore
    ? encodeDefinitionProtectionCursor({
        schema: 1,
        operation: "definition protection",
        requestOperation: request.operation,
        definitionId,
        requestHash,
        definitionStatus: error.evaluation.definitionStatus,
        currentRevision: error.evaluation.currentRevision,
        candidateRevision: error.evaluation.candidateRevision,
        limit,
        offset: nextOffset,
        fingerprint: error.evaluation.fingerprint,
      })
    : undefined;
  const protection = buildDefinitionProtectionPage(
    error.evaluation,
    limit,
    offset,
    nextCursor,
    definitionProtectionContinuationAction(
      request.operation,
      definitionId,
      limit,
      nextCursor,
    ),
  );
  throw new QueueDiagnosticError({
    ...error.diagnostic,
    nextAction: protection.hasMore
      ? protection.nextAction
      : error.diagnostic.nextAction,
    protection,
  });
}

function startupRemovalCursorOffset(
  request: ProtocolStartupRemovalPreflightRequest,
  fingerprint: string,
): number {
  if (request.cursor === undefined) return 0;
  const command =
    request.operation === "startup stop preflight"
      ? "omqueue startup stop"
      : "omqueue startup remove";
  const cursor = decodeCursor(request.cursor);
  if (
    !isRecord(cursor) ||
    cursor.schema !== 1 ||
    cursor.operation !== request.operation ||
    cursor.daemonOwnerId !== request.daemonOwnerId ||
    cursor.daemonPid !== request.daemonPid ||
    cursor.limit !== request.limit ||
    !Number.isSafeInteger(cursor.offset) ||
    (cursor.offset as number) <= 0
  ) {
    throw new QueueDiagnosticError({
      code: "PROTOCOL_CURSOR_MISMATCH",
      message: `Startup ${request.operation === "startup stop preflight" ? "stop" : "removal"} cursor does not match this blocker query.`,
      evidence: { operation: request.operation },
      nextAction: `Retry '${command}' without a cursor to inspect the current blocker set.`,
    });
  }
  if (cursor.fingerprint !== fingerprint) {
    throw new QueueDiagnosticError({
      code: "PROTOCOL_CURSOR_STALE",
      message: `Startup ${request.operation === "startup stop preflight" ? "stop blockers" : "removal active Attempts"} changed during inspection.`,
      evidence: { operation: request.operation },
      nextAction: `Retry '${command}' without a cursor to inspect one consistent current blocker set.`,
    });
  }
  return cursor.offset as number;
}

function assertStartupRemovalOwner(
  readStatus: () => QueueStatus,
  request:
    | ProtocolStartupRemovalPreflightRequest
    | ProtocolStartupRemovalCancelRequest,
): void {
  const daemon = readStatus().daemon;
  if (
    daemon.ownerId !== request.daemonOwnerId ||
    daemon.pid !== request.daemonPid
  ) {
    throw new QueueDiagnosticError({
      code: "STARTUP_DAEMON_CHANGED",
      message:
        "Queue daemon ownership changed during Startup control preparation.",
      evidence: {
        expectedOwnerId: request.daemonOwnerId,
        expectedPid: request.daemonPid,
        actualOwnerId: daemon.ownerId,
        actualPid: daemon.pid,
      },
      nextAction: `Retry '${request.operation.startsWith("startup stop") ? "omqueue startup stop" : "omqueue startup remove"}' from the beginning so service and Queue ownership can be verified again before effects.`,
    });
  }
}

async function dispatchOrdinaryRequest(
  readStatus: () => QueueStatus,
  readQueueState: () => QueueStatus["queue"],
  definitionState: QueueState,
  request: Exclude<ProtocolRequest, ProtocolWatchRequest>,
  readCheck?: () => Promise<QueueCheckEvaluation>,
  prepareStartupRemoval?: () => void,
  cancelStartupRemoval?: () => void,
  requestScheduleAccounting?: () => void,
): Promise<ProtocolSuccessResult> {
  const effectful =
    request.operation === "trigger" ||
    request.operation === "definition apply" ||
    request.operation === "definition enable" ||
    request.operation === "definition disable" ||
    request.operation === "definition archive" ||
    request.operation === "definition restore" ||
    request.operation === "schedule apply" ||
    request.operation === "schedule enable" ||
    request.operation === "schedule disable" ||
    request.operation === "schedule archive" ||
    request.operation === "schedule restore" ||
    request.operation === "job cancel" ||
    request.operation === "job retry" ||
    request.operation === "job execution-hold release" ||
    request.operation === "startup removal preflight" ||
    request.operation === "startup removal cancel" ||
    request.operation === "startup stop preflight" ||
    request.operation === "startup stop cancel";
  if (effectful) {
    const queue = readQueueState();
    if (queue.state === "recovering") {
      throw new QueueDiagnosticError({
        code: "QUEUE_RECOVERING",
        message: "Queue startup recovery has not completed.",
        evidence: {
          retryAfterMs: queue.retryAfterMs ?? 1,
          queueState: "recovering",
        },
        nextAction: `Wait ${queue.retryAfterMs ?? 1} ms, confirm 'omqueue status' reports queue state 'ready', then retry this effectful request unchanged.`,
      });
    }
  }
  let result: ProtocolSuccessResult | undefined;

  if (request.operation === "status") {
    result = readStatus();
  } else if (request.operation === "check") {
    if (readCheck === undefined) {
      throw new QueueDiagnosticError({
        code: "QUEUE_CHECK_UNAVAILABLE",
        message: "Queue check is unavailable in this daemon integration.",
        evidence: {},
        nextAction:
          "Restart the Queue with the production daemon integration, then retry 'omqueue check'.",
      });
    }
    const evaluation = await readCheck();
    const cursor =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as CheckCursorPayload);
    if (cursor !== undefined && cursor.fingerprint !== evaluation.fingerprint) {
      throw protocolError(
        "PROTOCOL_CURSOR_STALE",
        "Queue check cursor refers to changed diagnostic source state.",
        { path: "/cursor", operation: "check" },
        "Restart 'omqueue check' without the stale cursor to evaluate all current sources again.",
      );
    }
    const offset = cursor?.offset ?? 0;
    const pagedEvaluation =
      cursor === undefined
        ? evaluation
        : { ...evaluation, checkedAt: cursor.checkedAt };
    const provisional = buildQueueCheckPage(
      pagedEvaluation,
      request.limit,
      offset,
      request.pageBytes === MAX_CHECK_PAGE_BYTES,
    );
    const nextOffset = offset + provisional.findings.length;
    if (provisional.hasMore && nextOffset === offset) {
      throw new QueueDiagnosticError({
        code: "QUEUE_CHECK_FINDING_TOO_LARGE",
        message:
          "A Queue check finding cannot fit within the Diagnostic page bound.",
        evidence: { offset, maximumBytes: request.pageBytes },
        nextAction:
          "Shorten the referenced OMQueue path evidence, then restart 'omqueue check' without a cursor.",
      });
    }
    if (!provisional.hasMore) {
      result = provisional;
    } else {
      const nextCursor = encodeCheckCursor({
        schema: 1,
        operation: "check",
        limit: request.limit,
        pageBytes: request.pageBytes,
        offset: nextOffset,
        checkedAt: pagedEvaluation.checkedAt,
        fingerprint: evaluation.fingerprint,
      });
      const nextRequest = {
        protocolVersion: PROTOCOL_MAJOR,
        operation: "check" as const,
        limit: request.limit,
        cursor: nextCursor,
      };
      result = buildQueueCheckPage(
        pagedEvaluation,
        request.limit,
        offset,
        request.pageBytes === MAX_CHECK_PAGE_BYTES,
        {
          cursor: nextCursor,
          nextRequest,
          nextAction: `Run ${JSON.stringify(`omqueue check --limit ${request.limit} --cursor ${nextCursor}`)} or send ${JSON.stringify(nextRequest)} on a new connection to fetch the next Diagnostic page.`,
        },
      );
    }
  } else if (
    request.operation === "startup removal preflight" ||
    request.operation === "startup stop preflight"
  ) {
    assertStartupRemovalOwner(readStatus, request);
    const activeAttempts = definitionState
      .listActiveAttemptLeases()
      .map(({ attemptId, jobId }) => ({ attemptId, jobId }));
    const executionHolds = definitionState
      .listActiveExecutionHolds()
      .map(({ attemptId, jobId }) => ({ attemptId, jobId }));
    const blockers = [
      ...activeAttempts.map((blocker) => ({
        kind: "active_attempt" as const,
        ...blocker,
      })),
      ...(request.operation === "startup stop preflight"
        ? executionHolds.map((blocker) => ({
            kind: "execution_hold" as const,
            ...blocker,
          }))
        : []),
    ];
    const fingerprint = hashUtf8(canonicalJson(blockers));
    const offset = startupRemovalCursorOffset(request, fingerprint);
    const page = blockers.slice(offset, offset + request.limit);
    const nextOffset = offset + page.length;
    const hasMore = nextOffset < blockers.length;
    if (blockers.length === 0) prepareStartupRemoval?.();
    result = {
      activeAttemptCount: activeAttempts.length,
      ...(request.operation === "startup stop preflight"
        ? {
            executionHoldCount: executionHolds.length,
            blockerCount: blockers.length,
          }
        : {}),
      limit: request.limit,
      activeAttempts: page
        .filter(({ kind }) => kind === "active_attempt")
        .map(({ attemptId, jobId }) => ({ attemptId, jobId })),
      ...(request.operation === "startup stop preflight"
        ? {
            executionHolds: page
              .filter(({ kind }) => kind === "execution_hold")
              .map(({ attemptId, jobId }) => ({ attemptId, jobId })),
            blockers: page,
          }
        : {}),
      admissionPaused: blockers.length === 0,
      hasMore,
      ...(hasMore
        ? {
            nextCursor: encodeStartupRemovalCursor({
              schema: 1,
              operation: request.operation,
              daemonOwnerId: request.daemonOwnerId,
              daemonPid: request.daemonPid,
              limit: request.limit,
              offset: nextOffset,
              fingerprint,
            }),
          }
        : {}),
    };
  } else if (
    request.operation === "startup removal cancel" ||
    request.operation === "startup stop cancel"
  ) {
    assertStartupRemovalOwner(readStatus, request);
    cancelStartupRemoval?.();
    result = { admissionPaused: false };
  } else if (request.operation === "definition apply") {
    const cursor =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as DefinitionProtectionCursorPayload);
    try {
      result = definitionState.applyDefinition(
        request.definition,
        cursor === undefined
          ? undefined
          : {
              cursorExpectation: {
                definitionStatus: cursor.definitionStatus,
                currentRevision: cursor.currentRevision,
                candidateRevision: cursor.candidateRevision,
                fingerprint: cursor.fingerprint,
              },
            },
      );
    } catch (error) {
      if (error instanceof DefinitionProtectionError) {
        throwDefinitionProtectionPage(error, request);
      }
      throw error;
    }
  } else if (request.operation === "definition enable") {
    result = definitionState.enableDefinition(request.definitionId);
  } else if (request.operation === "definition disable") {
    result = definitionState.disableDefinition(request.definitionId);
  } else if (request.operation === "definition archive") {
    const cursor =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as DefinitionProtectionCursorPayload);
    try {
      result = definitionState.archiveDefinition(
        request.definitionId,
        cursor === undefined
          ? undefined
          : {
              cursorExpectation: {
                definitionStatus: cursor.definitionStatus,
                currentRevision: cursor.currentRevision,
                candidateRevision: cursor.candidateRevision,
                fingerprint: cursor.fingerprint,
              },
            },
      );
    } catch (error) {
      if (error instanceof DefinitionProtectionError) {
        throwDefinitionProtectionPage(error, request);
      }
      throw error;
    }
  } else if (request.operation === "definition restore") {
    result = definitionState.restoreDefinition(request.definitionId);
  } else if (request.operation === "definition inspect") {
    result = definitionState.inspectDefinition(
      request.definitionId,
      request.revision,
    );
  } else if (request.operation === "definition list") {
    const limit = request.limit ?? DEFAULT_LIST_LIMIT;
    const page = definitionState.listDefinitions(
      limit,
      request.cursor === undefined
        ? undefined
        : (() => {
            const parsed = decodeCursor(
              request.cursor,
            ) as DefinitionListCursorPayload;
            return parsed.afterDefinitionId;
          })(),
    );
    const definitions = [...page.definitions];
    for (;;) {
      const last = definitions.at(-1);
      const hasMore =
        page.hasMore || definitions.length < page.definitions.length;
      const nextCursor =
        hasMore && last !== undefined
          ? encodeDefinitionListCursor({
              schema: 1,
              operation: "definition list",
              limit,
              afterDefinitionId: last.definitionId,
            })
          : undefined;
      const candidate: DefinitionListResponse = {
        definitions,
        hasMore,
        ...(nextCursor === undefined ? {} : { nextCursor }),
        nextAction: listContinuationAction(
          "definition list",
          limit,
          nextCursor,
        ),
      };
      const responseBytes = Buffer.byteLength(
        responseLine({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          result: candidate,
        }),
        "utf8",
      );
      if (
        responseBytes <= PROTOCOL_FRAME_BYTES + 1 ||
        definitions.length <= 1
      ) {
        result = candidate;
        break;
      }
      definitions.pop();
    }
  } else if (request.operation === "definition revisions") {
    const limit = request.limit ?? DEFAULT_LIST_LIMIT;
    const page = definitionState.listDefinitionRevisions(
      request.definitionId,
      limit,
      request.cursor === undefined
        ? undefined
        : (() => {
            const parsed = decodeCursor(
              request.cursor,
            ) as DefinitionRevisionsCursorPayload;
            return parsed.afterRevision;
          })(),
    );
    const nextCursor =
      page.hasMore && page.nextAfterRevision !== undefined
        ? encodeDefinitionRevisionsCursor({
            schema: 1,
            operation: "definition revisions",
            definitionId: request.definitionId,
            limit,
            afterRevision: page.nextAfterRevision,
          })
        : undefined;
    result = {
      definitionId: request.definitionId,
      revisions: page.revisions,
      hasMore: page.hasMore,
      ...(nextCursor === undefined ? {} : { nextCursor }),
      nextAction: listContinuationAction(
        "definition revisions",
        limit,
        nextCursor,
        request.definitionId,
      ),
    } as DefinitionRevisionsResponse;
  } else if (request.operation === "definition schedule references") {
    const limit = request.limit ?? DEFAULT_LIST_LIMIT;
    const cursorPayload =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(
            request.cursor,
          ) as DefinitionScheduleReferencesCursorPayload);
    const evaluation = definitionState.readDefinitionScheduleReferences(
      request.definitionId,
      cursorPayload?.revision ?? request.revision,
    );
    if (
      cursorPayload !== undefined &&
      cursorPayload.fingerprint !== evaluation.fingerprint
    ) {
      throw protocolError(
        "PROTOCOL_CURSOR_STALE",
        "Queue cursor refers to changed Definition Schedule-reference evidence.",
        {
          path: "/cursor",
          definitionId: evaluation.definitionId,
          revision: evaluation.revision,
        },
        "Restart Definition Schedule references without the stale cursor to evaluate one current source.",
      );
    }
    const offset = cursorPayload?.offset ?? 0;
    const references = evaluation.references.slice(offset, offset + limit);
    for (;;) {
      const nextOffset = offset + references.length;
      const hasMore = nextOffset < evaluation.references.length;
      const nextCursor =
        hasMore && references.length > 0
          ? encodeDefinitionScheduleReferencesCursor({
              schema: 1,
              operation: "definition schedule references",
              definitionId: evaluation.definitionId,
              revision: evaluation.revision,
              limit,
              offset: nextOffset,
              fingerprint: evaluation.fingerprint,
            })
          : undefined;
      const candidate: DefinitionScheduleReferencesResponse = {
        definitionId: evaluation.definitionId,
        revision: evaluation.revision,
        checkedAt: evaluation.checkedAt,
        references,
        hasMore,
        ...(nextCursor === undefined ? {} : { nextCursor }),
        nextAction:
          nextCursor === undefined
            ? "No further 'definition schedule references' page is available; this result is complete."
            : `Send ${JSON.stringify({ protocolVersion: PROTOCOL_MAJOR, operation: "definition schedule references", definitionId: evaluation.definitionId, revision: evaluation.revision, limit, cursor: nextCursor })} on a new connection to fetch the next Schedule-reference page.`,
      };
      const responseBytes = Buffer.byteLength(
        responseLine({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          result: candidate,
        }),
        "utf8",
      );
      if (responseBytes <= PROTOCOL_FRAME_BYTES + 1 || references.length <= 1) {
        result = candidate;
        break;
      }
      references.pop();
    }
  } else if (request.operation === "definition readiness") {
    const evaluation = definitionState.readDefinitionReadiness(
      request.definitionId,
      request.cursor === undefined
        ? request.revision
        : (() => {
            const parsed = decodeCursor(
              request.cursor,
            ) as DefinitionReadinessCursorPayload;
            return parsed.revision;
          })(),
    );
    const limit = pageDiagnosticFindingLimit(request.limit);
    const cursorPayload =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as DefinitionReadinessCursorPayload);
    if (
      cursorPayload !== undefined &&
      cursorPayload.fingerprint !== evaluation.fingerprint
    ) {
      throw protocolError(
        "PROTOCOL_CURSOR_STALE",
        "Queue cursor refers to a stale readiness evaluation.",
        {
          path: "/cursor",
          definitionId: request.definitionId,
          revision: cursorPayload.revision,
        },
        "Restart the readiness request without the stale cursor to evaluate the current host state.",
      );
    }
    const nextOffset =
      (cursorPayload?.offset ?? 0) +
      buildDefinitionReadinessPage(
        evaluation,
        limit,
        cursorPayload?.offset ?? 0,
      ).findings.length;
    const hasMore = nextOffset < evaluation.findings.length;
    const nextCursor = hasMore
      ? encodeDefinitionReadinessCursor({
          schema: 1,
          operation: "definition readiness",
          definitionId: request.definitionId,
          revision: evaluation.revision,
          limit,
          offset: nextOffset,
          fingerprint: evaluation.fingerprint,
        })
      : undefined;
    result = buildDefinitionReadinessPage(
      evaluation,
      limit,
      cursorPayload?.offset ?? 0,
      nextCursor,
      readinessContinuationAction(
        request.definitionId,
        evaluation.revision,
        limit,
        nextCursor,
      ),
    );
  } else if (request.operation === "definition export") {
    result = definitionState.exportDefinition(
      request.definitionId,
      request.revision,
    );
  } else if (request.operation === "schedule apply") {
    result = definitionState.applySchedule(request.schedule);
  } else if (request.operation === "schedule enable") {
    const enablement = definitionState.enableSchedule(request.scheduleId);
    result = enablement;
    if (enablement.changed) requestScheduleAccounting?.();
  } else if (request.operation === "schedule disable") {
    result = definitionState.disableSchedule(request.scheduleId);
  } else if (request.operation === "schedule archive") {
    result = definitionState.archiveSchedule(request.scheduleId);
  } else if (request.operation === "schedule restore") {
    result = definitionState.restoreSchedule(request.scheduleId);
  } else if (request.operation === "schedule inspect") {
    result = definitionState.inspectSchedule(
      request.scheduleId,
      request.revision,
    );
  } else if (request.operation === "schedule export") {
    result = definitionState.exportSchedule(
      request.scheduleId,
      request.revision,
    );
  } else if (request.operation === "schedule list") {
    const limit = request.limit ?? DEFAULT_LIST_LIMIT;
    const cursor =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as ScheduleListCursorPayload);
    const page = definitionState.listSchedules(
      limit,
      cursor?.afterScheduleId,
      request.statuses,
      request.label,
    );
    const schedules = [...page.schedules];
    for (;;) {
      const last = schedules.at(-1);
      const hasMore = page.hasMore || schedules.length < page.schedules.length;
      const nextCursor =
        hasMore && last !== undefined
          ? encodeScheduleListCursor({
              schema: 1,
              operation: "schedule list",
              limit,
              ...(request.statuses === undefined
                ? {}
                : { statuses: request.statuses }),
              ...(request.label === undefined
                ? {}
                : { labelHash: hashUtf8(request.label) }),
              afterScheduleId: last.scheduleId,
            })
          : undefined;
      const candidate: ScheduleListResponse = {
        schedules,
        hasMore,
        ...(nextCursor === undefined ? {} : { nextCursor }),
        nextAction: scheduleListContinuationAction(
          "schedule list",
          limit,
          nextCursor,
          undefined,
          request.statuses,
          request.label,
        ),
      };
      const responseBytes = Buffer.byteLength(
        responseLine({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          result: candidate,
        }),
        "utf8",
      );
      if (responseBytes <= PROTOCOL_FRAME_BYTES + 1 || schedules.length <= 1) {
        result = candidate;
        break;
      }
      schedules.pop();
    }
  } else if (request.operation === "schedule revisions") {
    const limit = request.limit ?? DEFAULT_LIST_LIMIT;
    const cursor =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as ScheduleRevisionsCursorPayload);
    const page = definitionState.listScheduleRevisions(
      request.scheduleId,
      limit,
      cursor?.afterRevision,
    );
    const nextCursor =
      page.hasMore && page.nextAfterRevision !== undefined
        ? encodeScheduleRevisionsCursor({
            schema: 1,
            operation: "schedule revisions",
            scheduleId: request.scheduleId,
            limit,
            afterRevision: page.nextAfterRevision,
          })
        : undefined;
    result = {
      scheduleId: request.scheduleId,
      revisions: page.revisions,
      hasMore: page.hasMore,
      ...(nextCursor === undefined ? {} : { nextCursor }),
      nextAction: scheduleListContinuationAction(
        "schedule revisions",
        limit,
        nextCursor,
        request.scheduleId,
      ),
    };
  } else if (request.operation === "job list") {
    const limit = request.limit ?? DEFAULT_LIST_LIMIT;
    const cursor =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as JobListCursorPayload);
    const page = definitionState.listJobs(
      limit,
      cursor === undefined
        ? undefined
        : { createdAt: cursor.createdAt, jobId: cursor.jobId },
      request.states,
      request.concurrencyKey,
      request.label,
    );
    const jobs = [...page.jobs];
    for (;;) {
      const last = jobs.at(-1);
      const hasMore = page.hasMore || jobs.length < page.jobs.length;
      const nextCursor =
        hasMore && last !== undefined
          ? encodeJobListCursor({
              schema: 1,
              operation: "job list",
              limit,
              ...(request.states === undefined
                ? {}
                : { states: request.states }),
              ...(request.concurrencyKey === undefined
                ? {}
                : {
                    concurrencyKeyHash: hashUtf8(request.concurrencyKey),
                  }),
              ...(request.label === undefined
                ? {}
                : { labelHash: hashUtf8(request.label) }),
              createdAt: last.createdAt,
              jobId: last.jobId,
            })
          : undefined;
      const candidate: JobListResponse = {
        jobs,
        hasMore,
        ...(nextCursor === undefined ? {} : { nextCursor }),
        nextAction: jobListContinuationAction(
          limit,
          nextCursor,
          request.states,
          request.concurrencyKey,
          request.label,
        ),
      };
      const responseBytes = Buffer.byteLength(
        responseLine({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          result: candidate,
        }),
        "utf8",
      );
      if (responseBytes <= PROTOCOL_FRAME_BYTES + 1 || jobs.length <= 1) {
        result = candidate;
        break;
      }
      jobs.pop();
    }
  } else if (request.operation === "job inspect") {
    result = definitionState.inspectJob(request.jobId);
  } else if (request.operation === "job cancel") {
    result = definitionState.requestCancellation(request.jobId);
  } else if (request.operation === "job retry") {
    result = definitionState.retryJob(
      request.jobId,
      request.recoveryKey,
      request.acknowledgeDuplicateEffects,
    );
  } else if (request.operation === "job execution-hold release") {
    result = definitionState.releaseExecutionHold(request.jobId);
  } else if (request.operation === "output read") {
    result = definitionState.readOutput(request.artifactId, request.cursor);
  } else if (request.operation === "event catch-up") {
    const limit = request.limit ?? DEFAULT_LIST_LIMIT;
    const cursorPayload =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as EventCatchUpCursorPayload);
    const batch: QueueEventCatchUpBatch = definitionState.catchUpEvents(
      limit,
      cursorPayload === undefined
        ? undefined
        : {
            afterSequence: cursorPayload.afterSequence,
            positionAt: cursorPayload.positionAt,
            ...(cursorPayload.throughSequence === undefined
              ? {}
              : { throughSequence: cursorPayload.throughSequence }),
          },
    );
    const nextCursor = encodeEventCatchUpCursor({
      schema: 1,
      operation: "event catch-up",
      limit,
      afterSequence: batch.nextCursor.afterSequence,
      positionAt: batch.nextCursor.positionAt,
      ...(batch.nextCursor.throughSequence === undefined
        ? {}
        : { throughSequence: batch.nextCursor.throughSequence }),
    });
    result = {
      events: batch.events,
      availableFromSequence: batch.availableFromSequence,
      availableThroughSequence: batch.availableThroughSequence,
      hasMore: batch.hasMore,
      nextCursor,
      nextAction: eventCatchUpContinuationAction(
        limit,
        nextCursor,
        batch.hasMore,
      ),
    };
  } else if (request.operation === "trigger") {
    const cursorPayload =
      request.cursor === undefined
        ? undefined
        : (decodeCursor(request.cursor) as TriggerValidationCursorPayload);
    const admission = definitionState.triggerJob(
      request.definitionId,
      request.idempotencyKey,
      request.input,
      request.label,
      cursorPayload === undefined
        ? undefined
        : {
            definitionRevision: cursorPayload.definitionRevision,
            fingerprint: cursorPayload.fingerprint,
          },
    );
    if (admission.kind === "accepted") {
      result = admission.job;
    } else {
      const limit = pageTriggerDiagnosticFindingLimit(request.limit);
      const offset = cursorPayload?.offset ?? 0;
      const preliminaryPage = buildTriggerValidationPage(
        admission.evaluation,
        limit,
        offset,
      );
      const nextOffset = offset + preliminaryPage.findings.length;
      const nextCursor = preliminaryPage.hasMore
        ? encodeTriggerValidationCursor({
            schema: 1,
            operation: "trigger validation",
            definitionId: request.definitionId,
            idempotencyKeyHash: hashUtf8(request.idempotencyKey),
            inputHash: hashUtf8(canonicalJson(request.input)),
            ...(request.label === undefined
              ? {}
              : { labelHash: hashUtf8(request.label) }),
            definitionRevision: admission.evaluation.definitionRevision,
            limit,
            offset: nextOffset,
            fingerprint: admission.evaluation.fingerprint,
          })
        : undefined;
      const validation = buildTriggerValidationPage(
        admission.evaluation,
        limit,
        offset,
        nextCursor,
        triggerValidationContinuationAction(limit, nextCursor),
      );
      throw new QueueDiagnosticError({
        code: "TRIGGER_INPUT_INVALID",
        message:
          "Trigger input does not satisfy the selected immutable Definition revision.",
        evidence: {
          definitionId: request.definitionId,
          definitionRevision: admission.evaluation.definitionRevision,
          findingCount: admission.evaluation.findings.length,
          inputBytes: admission.evaluation.inputBytes,
        },
        nextAction: validation.hasMore
          ? validation.nextAction
          : "Correct every reported Trigger input path, then retry with the same Idempotency key.",
        validation,
      });
    }
  }

  if (result === undefined) {
    throw new QueueDiagnosticError({
      code: "OMQUEUE_INTERNAL_ERROR",
      message: "Queue protocol route was not resolved.",
      evidence: { operation: request.operation },
      nextAction: "Contact support with the request payload and operation.",
    });
  }

  return result;
}

function createWatchStream(
  definitionState: QueueState,
  request: ProtocolWatchRequest,
  clock: QueueClock,
  sendFrame: (
    frame:
      | ({
          readonly ok: true;
          readonly protocolVersion: typeof PROTOCOL_MAJOR;
          readonly requestId?: string;
          readonly type: "event";
          readonly event: QueueEvent;
          readonly cursor: string;
        } & QueueEventWatchSuccessLine)
      | ({
          readonly ok: true;
          readonly protocolVersion: typeof PROTOCOL_MAJOR;
          readonly requestId?: string;
          readonly type: "heartbeat";
          readonly sentAt: string;
          readonly confirmedCursor: string;
        } & QueueEventWatchSuccessLine),
  ) => void,
  reject: (diagnostic: QueueDiagnostic, requestId?: string) => void,
): ActiveWatchStream {
  let closed = false;
  let timer: NodeJS.Timeout | undefined;
  let confirmedCursor: QueueEventCursor | undefined =
    request.cursor === undefined
      ? undefined
      : (() => {
          const cursor = decodeCursor(request.cursor) as WatchCursorPayload;
          return {
            afterSequence: cursor.afterSequence,
            positionAt: cursor.positionAt,
            ...(cursor.throughSequence === undefined
              ? {}
              : { throughSequence: cursor.throughSequence }),
          };
        })();
  let pendingEvent:
    | { readonly event: QueueEvent; readonly cursor: QueueEventCursor }
    | undefined;
  const monotonicNow = (): number =>
    clock.monotonicNow === undefined ? performance.now() : clock.monotonicNow();
  let lastFrameAt = monotonicNow();

  const close = (): void => {
    if (closed) return;
    closed = true;
    if (timer !== undefined) clearInterval(timer);
  };

  const fail = (error: unknown): void => {
    close();
    reject(
      isQueueDiagnosticError(error)
        ? error.diagnostic
        : ordinaryUnexpectedError(),
      request.requestId,
    );
  };

  const poll = (): void => {
    if (closed || pendingEvent !== undefined) {
      return;
    }
    try {
      const batch = definitionState.catchUpEvents(1, confirmedCursor);
      if (batch.events.length > 0) {
        const event = batch.events[0] as QueueEvent;
        const windowThroughSequence =
          confirmedCursor?.throughSequence ?? batch.availableThroughSequence;
        const eventCursor: QueueEventCursor = {
          afterSequence: event.sequence,
          positionAt: event.createdAt,
          ...(event.sequence < windowThroughSequence
            ? { throughSequence: windowThroughSequence }
            : {}),
        };
        pendingEvent = { event, cursor: eventCursor };
        sendFrame({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          type: "event",
          event,
          cursor: encodeWatchCursor({
            schema: 1,
            operation: "watch",
            afterSequence: eventCursor.afterSequence,
            positionAt: eventCursor.positionAt,
            ...(eventCursor.throughSequence === undefined
              ? {}
              : { throughSequence: eventCursor.throughSequence }),
          }),
        });
        lastFrameAt = monotonicNow();
        return;
      }

      confirmedCursor ??= batch.nextCursor;
      const now = monotonicNow();
      if (now - lastFrameAt >= WATCH_HEARTBEAT_MS) {
        sendFrame({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          type: "heartbeat",
          sentAt: currentClockInstant(clock),
          confirmedCursor: encodeWatchCursor({
            schema: 1,
            operation: "watch",
            afterSequence: confirmedCursor.afterSequence,
            positionAt: confirmedCursor.positionAt,
            ...(confirmedCursor.throughSequence === undefined
              ? {}
              : { throughSequence: confirmedCursor.throughSequence }),
          }),
        });
        lastFrameAt = now;
      }
    } catch (error) {
      fail(error);
    }
  };

  timer = setInterval(() => {
    poll();
  }, WATCH_POLL_INTERVAL_MS);
  poll();

  return {
    handleClientFrame(frame) {
      const acknowledgement = parseWatchAcknowledgementFrame(frame);
      if (pendingEvent !== undefined) {
        if (sameEventCursor(pendingEvent.cursor, acknowledgement)) {
          confirmedCursor = pendingEvent.cursor;
          pendingEvent = undefined;
          poll();
          return;
        }
        if (sameEventCursor(confirmedCursor, acknowledgement)) return;
        throw watchAckInvalid(
          {
            acknowledgedAfterSequence: acknowledgement.afterSequence,
            confirmedAfterSequence: confirmedCursor?.afterSequence ?? 0,
            pendingAfterSequence: pendingEvent.cursor.afterSequence,
          },
          "Acknowledge only the most recently delivered watch cursor, or reconnect using the last confirmed watch cursor.",
        );
      }
      if (sameEventCursor(confirmedCursor, acknowledgement)) return;
      throw watchAckInvalid(
        {
          acknowledgedAfterSequence: acknowledgement.afterSequence,
          confirmedAfterSequence: confirmedCursor?.afterSequence ?? 0,
        },
        "Wait for the next watch event before acknowledging, or reconnect using the last confirmed watch cursor.",
      );
    },
    close,
  };
}

export function createQueueProtocolServer(
  readStatus: () => QueueStatus,
  readQueueState: () => QueueStatus["queue"],
  definitionState: QueueState,
  options: {
    readonly clock?: QueueClock;
    readonly readCheck?: () => Promise<QueueCheckEvaluation>;
    readonly prepareStartupRemoval?: () => void;
    readonly cancelStartupRemoval?: () => void;
    readonly requestScheduleAccounting?: () => void;
    /** Called after a request that may make an Attempt runnable or cancelled. */
    readonly wakeAttemptRunner?: () => void;
  } = {},
): Server {
  const clock: QueueClock = options.clock ?? { now: () => new Date() };
  return createServer({ allowHalfOpen: true }, (socket) => {
    let closed = false;
    let mode: "undecided" | "ordinary" | "watch" = "undecided";
    const frameAccumulator = new ProtocolFrameAccumulator();
    let ordinaryRequest:
      Exclude<ProtocolRequest, ProtocolWatchRequest> | undefined;
    let ordinaryRequestIdentity: string | undefined;
    let watchStream: ActiveWatchStream | undefined;

    const closeConnection = (line?: string): void => {
      if (closed) return;
      closed = true;
      watchStream?.close();
      if (line === undefined) {
        socket.destroy();
        return;
      }
      socket.end(line, () => socket.destroy());
    };

    const finish = (response: ProtocolResponse): void => {
      let line = responseLine(response);
      if (Buffer.byteLength(line, "utf8") > PROTOCOL_FRAME_BYTES + 1) {
        line = responseLine({
          ok: false,
          protocolVersion: PROTOCOL_MAJOR,
          ...(response.requestId === undefined
            ? {}
            : { requestId: response.requestId }),
          error: {
            code: "PROTOCOL_RESPONSE_TOO_LARGE",
            message: "Queue operation result exceeds the protocol frame limit.",
            evidence: { maximumBytes: PROTOCOL_FRAME_BYTES },
            nextAction:
              "Request a smaller page or reduce the requested document before retrying.",
          },
        } satisfies ErrorResponse);
      }
      closeConnection(line);
    };

    const reject = (diagnostic: QueueDiagnostic, requestId?: string): void => {
      finish({
        ok: false,
        protocolVersion: PROTOCOL_MAJOR,
        ...(requestId === undefined ? {} : { requestId }),
        error: diagnostic,
      });
    };

    const rejectError = (
      error: unknown,
      requestId?: string,
      fallbackRequestId?: string,
    ): void => {
      if (error instanceof ProtocolRequestError) {
        reject(
          error.diagnostic,
          error.requestId ?? requestId ?? fallbackRequestId,
        );
        return;
      }
      reject(
        isQueueDiagnosticError(error)
          ? error.diagnostic
          : ordinaryUnexpectedError(),
        requestId ?? fallbackRequestId,
      );
    };

    const sendWatchFrame = (
      frame:
        | {
            readonly ok: true;
            readonly protocolVersion: typeof PROTOCOL_MAJOR;
            readonly requestId?: string;
            readonly type: "event";
            readonly event: QueueEvent;
            readonly cursor: string;
          }
        | {
            readonly ok: true;
            readonly protocolVersion: typeof PROTOCOL_MAJOR;
            readonly requestId?: string;
            readonly type: "heartbeat";
            readonly sentAt: string;
            readonly confirmedCursor: string;
          },
    ): void => {
      if (closed) return;
      const line = responseLine(frame);
      if (Buffer.byteLength(line, "utf8") > PROTOCOL_FRAME_BYTES + 1) {
        reject(
          {
            code: "PROTOCOL_RESPONSE_TOO_LARGE",
            message: "Queue watch frame exceeds the protocol frame limit.",
            evidence: { maximumBytes: PROTOCOL_FRAME_BYTES },
            nextAction:
              "Reconnect watch after reducing the emitted Queue-event detail.",
          },
          frame.requestId,
        );
        return;
      }
      socket.write(line);
    };

    socket.on("error", () => {
      closed = true;
      watchStream?.close();
      socket.destroy();
    });
    socket.once("close", () => {
      closed = true;
      watchStream?.close();
    });

    socket.on("data", (chunk: Buffer) => {
      if (closed) return;
      if (mode === "ordinary" && ordinaryRequest !== undefined) {
        reject(
          ordinaryExtraRequestDiagnostic().diagnostic,
          ordinaryRequestIdentity,
        );
        return;
      }

      const appendResult = frameAccumulator.append(
        chunk,
        (frame, remainingChunkBytes) => {
          if (closed) return false;
          if (mode === "undecided") {
            try {
              const parsed = parseRequest(frame);
              if (parsed.operation === "watch") {
                ordinaryRequestIdentity = parsed.requestId;
                mode = "watch";
                watchStream = createWatchStream(
                  definitionState,
                  parsed,
                  clock,
                  sendWatchFrame,
                  reject,
                );
                return !closed;
              }
              ordinaryRequest = parsed;
              ordinaryRequestIdentity = parsed.requestId;
              mode = "ordinary";
              if (remainingChunkBytes > 0) {
                reject(
                  ordinaryExtraRequestDiagnostic().diagnostic,
                  ordinaryRequestIdentity,
                );
              }
              return !closed;
            } catch (error) {
              rejectError(error);
              return false;
            }
          }

          if (mode === "watch") {
            try {
              watchStream?.handleClientFrame(frame);
            } catch (error) {
              rejectError(error, ordinaryRequestIdentity);
            }
            return !closed;
          }

          reject(
            ordinaryExtraRequestDiagnostic().diagnostic,
            ordinaryRequestIdentity,
          );
          return false;
        },
      );
      if (appendResult === "frame_too_large" && !closed) {
        reject(
          protocolError(
            "PROTOCOL_FRAME_TOO_LARGE",
            mode === "watch"
              ? "Watch stream frame exceeds the 2 MiB limit."
              : "Queue-protocol request exceeds the 2 MiB frame limit.",
            { maximumBytes: PROTOCOL_FRAME_BYTES },
            mode === "watch"
              ? "Reduce the watch frame to at most 2 MiB and reconnect the stream."
              : "Reduce the request to at most 2 MiB and send it on a new connection.",
          ).diagnostic,
          ordinaryRequestIdentity,
        );
      }
    });

    socket.once("end", async () => {
      if (closed) return;
      if (mode === "watch") {
        if (frameAccumulator.byteLength > 0) {
          reject(
            watchAckInvalid(
              { path: "/", reason: "missing NDJSON newline" },
              "Send one complete newline-terminated watch acknowledgement frame, or reconnect using the last confirmed watch cursor.",
            ).diagnostic,
            ordinaryRequestIdentity,
          );
          return;
        }
        closeConnection();
        return;
      }
      if (mode === "undecided") {
        reject(
          protocolError(
            "PROTOCOL_FRAME_MALFORMED",
            "Queue-protocol request is not one newline-terminated frame.",
            { reason: "missing NDJSON newline" },
            "Send one JSON request object followed by a newline, then close the request side of the connection.",
          ).diagnostic,
          availableRequestIdentity(frameAccumulator.incompleteFrame()),
        );
        return;
      }
      if (frameAccumulator.byteLength > 0) {
        reject(
          ordinaryExtraRequestDiagnostic().diagnostic,
          ordinaryRequestIdentity,
        );
        return;
      }
      if (ordinaryRequest === undefined) {
        reject(ordinaryUnexpectedError(), ordinaryRequestIdentity);
        return;
      }

      try {
        const result = await dispatchOrdinaryRequest(
          readStatus,
          readQueueState,
          definitionState,
          ordinaryRequest,
          options.readCheck,
          options.prepareStartupRemoval,
          options.cancelStartupRemoval,
          options.requestScheduleAccounting,
        );
        if (WAKES_ATTEMPT_RUNNER.has(ordinaryRequest.operation)) {
          options.wakeAttemptRunner?.();
        }
        finish({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(ordinaryRequest.requestId === undefined
            ? {}
            : { requestId: ordinaryRequest.requestId }),
          result,
        });
      } catch (error) {
        rejectError(error, ordinaryRequest.requestId, ordinaryRequestIdentity);
      }
    });
  });
}

function isExactUtcInstant(value: unknown): value is string {
  return (
    typeof value === "string" &&
    !Number.isNaN(Date.parse(value)) &&
    new Date(value).toISOString() === value
  );
}

function hasRequiredFields(
  value: Record<string, unknown>,
  fields: readonly string[],
): boolean {
  return fields.every((field) => Object.hasOwn(value, field));
}

function isNonNegativeSafeInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}

function isQueueStatusDiagnostic(value: unknown, observedAt: string): boolean {
  if (!isRecord(value) || !isRecord(value.evidence)) return false;
  return (
    hasRequiredFields(value, [
      "code",
      "message",
      "evidence",
      "references",
      "observedAt",
      "nextAction",
    ]) &&
    typeof value.code === "string" &&
    value.code.length > 0 &&
    typeof value.message === "string" &&
    value.message.length > 0 &&
    Array.isArray(value.references) &&
    value.references.every(
      (reference) =>
        isRecord(reference) &&
        hasRequiredFields(reference, ["kind", "id"]) &&
        (reference.kind === "attempt" ||
          reference.kind === "database" ||
          reference.kind === "daemon" ||
          reference.kind === "host_configuration" ||
          reference.kind === "job") &&
        typeof reference.id === "string" &&
        reference.id.length > 0,
    ) &&
    value.observedAt === observedAt &&
    typeof value.nextAction === "string" &&
    value.nextAction.length > 0
  );
}

function isQueueStatusDimension(value: unknown): value is QueueStatusDimension {
  if (!isRecord(value) || !isExactUtcInstant(value.observedAt)) return false;
  const validHealth =
    value.health === "healthy" ||
    value.health === "recovering" ||
    value.health === "degraded" ||
    value.health === "unavailable";
  return (
    validHealth &&
    (value.health === "healthy"
      ? value.diagnostic === null
      : isQueueStatusDiagnostic(value.diagnostic, value.observedAt))
  );
}

function isNullableCount(value: unknown): value is number | null {
  return value === null || isNonNegativeSafeInteger(value);
}

function fieldsEvery(
  value: unknown,
  fields: readonly string[],
  predicate: (fieldValue: unknown) => boolean,
): boolean {
  return isRecord(value) && fields.every((field) => predicate(value[field]));
}

const DURABLE_RECORD_COUNT_FIELDS = [
  "definitions",
  "definitionRevisions",
  "schedules",
  "scheduleRevisions",
  "scheduleOccurrences",
  "jobs",
  "attempts",
  "automaticRetries",
  "manualRetries",
  "executionHolds",
  "unknownOutcomes",
  "lateTerminalEvidence",
  "triggerIdempotencyBindings",
  "attemptCancellations",
  "waitingCancellations",
  "executionTimeouts",
  "attemptArtifacts",
  "queueEvents",
] as const;

const JOB_STATE_COUNT_FIELDS = [
  "queued",
  "running",
  "retry_wait",
  "succeeded",
  "failed",
  "cancel_requested",
  "cancelled",
  "unknown",
] as const;

function isQueueStatus(value: unknown): value is QueueStatus {
  if (
    !isRecord(value) ||
    !hasRequiredFields(value, [
      "overall",
      "queue",
      "recovery",
      "protocol",
      "daemon",
      "scheduler",
      "storage",
      "migration",
      "hostConfiguration",
      "socket",
      "durableRecords",
      "queueDepth",
      "deadLetters",
      "capacity",
    ])
  ) {
    return false;
  }
  const {
    overall,
    queue,
    recovery,
    protocol,
    daemon,
    scheduler,
    storage,
    migration,
    hostConfiguration,
    socket,
    durableRecords,
    queueDepth,
    deadLetters,
    capacity,
  } = value;
  if (
    !isRecord(overall) ||
    !hasRequiredFields(overall, ["health", "observedAt"]) ||
    (overall.health !== "healthy" &&
      overall.health !== "recovering" &&
      overall.health !== "degraded" &&
      overall.health !== "partial") ||
    !isExactUtcInstant(overall.observedAt) ||
    !isRecord(queue) ||
    (queue.state !== "ready" && queue.state !== "recovering") ||
    !hasRequiredFields(queue, ["state"]) ||
    (queue.retryAfterMs !== undefined &&
      !isNonNegativeSafeInteger(queue.retryAfterMs)) ||
    (queue.state === "recovering" && queue.retryAfterMs === undefined) ||
    !isRecord(recovery) ||
    !isQueueStatusDimension(recovery) ||
    !hasRequiredFields(recovery, [
      "health",
      "observedAt",
      "diagnostic",
      "phase",
      "retryAfterMs",
    ]) ||
    (queue.state === "recovering"
      ? recovery.health !== "recovering" ||
        recovery.phase !== "reconciling_attempts" ||
        recovery.retryAfterMs !== queue.retryAfterMs
      : recovery.health !== "healthy" ||
        recovery.phase !== "complete" ||
        recovery.retryAfterMs !== null) ||
    !isRecord(protocol) ||
    !hasRequiredFields(protocol, ["major"]) ||
    protocol.major !== PROTOCOL_MAJOR ||
    !isRecord(daemon) ||
    !hasRequiredFields(daemon, [
      "version",
      "ownerId",
      "pid",
      "startedAt",
      "processStartEvidence",
    ]) ||
    typeof daemon.version !== "string" ||
    daemon.version.length === 0 ||
    typeof daemon.ownerId !== "string" ||
    daemon.ownerId.length === 0 ||
    !Number.isSafeInteger(daemon.pid) ||
    (daemon.pid as number) <= 0 ||
    !isExactUtcInstant(daemon.startedAt) ||
    typeof daemon.processStartEvidence !== "string" ||
    daemon.processStartEvidence.length === 0 ||
    !isRecord(scheduler) ||
    !isQueueStatusDimension(scheduler) ||
    !hasRequiredFields(scheduler, [
      "health",
      "observedAt",
      "diagnostic",
      "heartbeatAt",
      "intervalMs",
    ]) ||
    (scheduler.heartbeatAt !== null &&
      !isExactUtcInstant(scheduler.heartbeatAt)) ||
    !isPositiveSafeInteger(scheduler.intervalMs) ||
    !isRecord(storage) ||
    !isQueueStatusDimension(storage) ||
    !hasRequiredFields(storage, [
      "health",
      "observedAt",
      "diagnostic",
      "databaseSizeBytes",
    ]) ||
    !isNullableCount(storage.databaseSizeBytes) ||
    (storage.health === "unavailable") !==
      (storage.databaseSizeBytes === null) ||
    !isRecord(migration) ||
    !isQueueStatusDimension(migration) ||
    !hasRequiredFields(migration, [
      "health",
      "observedAt",
      "diagnostic",
      "schemaVersion",
      "supportedSchemaVersion",
      "migratedFrom",
      "backupCreated",
    ]) ||
    !isNullableCount(migration.schemaVersion) ||
    !isPositiveSafeInteger(migration.supportedSchemaVersion) ||
    !isNullableCount(migration.migratedFrom) ||
    typeof migration.backupCreated !== "boolean" ||
    !isRecord(hostConfiguration) ||
    !hasRequiredFields(hostConfiguration, [
      "version",
      "loadedAt",
      "file",
      "disk",
    ]) ||
    !isPositiveSafeInteger(hostConfiguration.version) ||
    !isExactUtcInstant(hostConfiguration.loadedAt) ||
    typeof hostConfiguration.file !== "string" ||
    hostConfiguration.file.length === 0 ||
    !isRecord(hostConfiguration.disk) ||
    !isQueueStatusDimension(hostConfiguration.disk) ||
    !hasRequiredFields(hostConfiguration.disk, [
      "health",
      "observedAt",
      "diagnostic",
      "matchesLoaded",
      "version",
    ]) ||
    (hostConfiguration.disk.matchesLoaded !== null &&
      typeof hostConfiguration.disk.matchesLoaded !== "boolean") ||
    !isNullableCount(hostConfiguration.disk.version) ||
    !isRecord(socket) ||
    !hasRequiredFields(socket, ["path", "mode"]) ||
    typeof socket.path !== "string" ||
    socket.path.length === 0 ||
    socket.mode !== "0600" ||
    !isRecord(durableRecords) ||
    !isQueueStatusDimension(durableRecords) ||
    !hasRequiredFields(durableRecords, [
      "health",
      "observedAt",
      "diagnostic",
      "counts",
    ]) ||
    (durableRecords.counts !== null &&
      (!isRecord(durableRecords.counts) ||
        !hasRequiredFields(
          durableRecords.counts,
          DURABLE_RECORD_COUNT_FIELDS,
        ) ||
        !fieldsEvery(
          durableRecords.counts,
          DURABLE_RECORD_COUNT_FIELDS,
          isNonNegativeSafeInteger,
        ))) ||
    !isRecord(queueDepth) ||
    !isQueueStatusDimension(queueDepth) ||
    !hasRequiredFields(queueDepth, [
      "health",
      "observedAt",
      "diagnostic",
      "byState",
    ]) ||
    !isRecord(queueDepth.byState) ||
    !hasRequiredFields(queueDepth.byState, JOB_STATE_COUNT_FIELDS) ||
    !fieldsEvery(queueDepth.byState, JOB_STATE_COUNT_FIELDS, isNullableCount) ||
    !isRecord(deadLetters) ||
    !isQueueStatusDimension(deadLetters) ||
    !hasRequiredFields(deadLetters, [
      "health",
      "observedAt",
      "diagnostic",
      "count",
    ]) ||
    !isNullableCount(deadLetters.count) ||
    !isRecord(capacity) ||
    !isQueueStatusDimension(capacity) ||
    !hasRequiredFields(capacity, [
      "health",
      "observedAt",
      "diagnostic",
      "configured",
      "activeAttempts",
      "executionHolds",
      "used",
      "available",
      "referencesTruncated",
    ]) ||
    !isPositiveSafeInteger(capacity.configured) ||
    !isNullableCount(capacity.activeAttempts) ||
    !isNullableCount(capacity.executionHolds) ||
    !isNullableCount(capacity.used) ||
    !isNullableCount(capacity.available) ||
    typeof capacity.referencesTruncated !== "boolean"
  ) {
    return false;
  }

  const unavailable = [
    recovery,
    scheduler,
    storage,
    migration,
    hostConfiguration.disk,
    durableRecords,
    queueDepth,
    deadLetters,
    capacity,
  ].some((dimension) => dimension.health === "unavailable");
  const degraded = [
    scheduler,
    storage,
    migration,
    hostConfiguration.disk,
    durableRecords,
    queueDepth,
    deadLetters,
    capacity,
  ].some((dimension) => dimension.health === "degraded");
  const expectedOverall = unavailable
    ? "partial"
    : recovery.health === "recovering"
      ? "recovering"
      : degraded
        ? "degraded"
        : "healthy";
  if (overall.health !== expectedOverall) return false;
  if (
    (durableRecords.health === "unavailable") !==
      (durableRecords.counts === null) ||
    (queueDepth.health === "unavailable") !==
      fieldsEvery(
        queueDepth.byState,
        JOB_STATE_COUNT_FIELDS,
        (count) => count === null,
      ) ||
    (queueDepth.health !== "unavailable" &&
      !fieldsEvery(
        queueDepth.byState,
        JOB_STATE_COUNT_FIELDS,
        (count) => count !== null,
      )) ||
    (deadLetters.health === "unavailable") !== (deadLetters.count === null) ||
    (capacity.health === "unavailable") !== (capacity.used === null) ||
    (capacity.used === null &&
      (capacity.activeAttempts !== null ||
        capacity.executionHolds !== null ||
        capacity.available !== null)) ||
    (capacity.used !== null &&
      (capacity.activeAttempts === null ||
        capacity.executionHolds === null ||
        capacity.available === null ||
        capacity.used !== capacity.activeAttempts + capacity.executionHolds ||
        capacity.available !==
          Math.max(0, capacity.configured - capacity.used)))
  ) {
    return false;
  }
  return true;
}

function isPositiveSafeInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function isDefinitionStatus(
  value: unknown,
): value is "disabled" | "enabled" | "archived" {
  return value === "disabled" || value === "enabled" || value === "archived";
}

function isDefinitionApplyResult(
  value: unknown,
): value is DefinitionApplyResult {
  if (!isRecord(value)) return false;
  return (
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    isDefinitionStatus(value.status) &&
    typeof value.changed === "boolean" &&
    typeof value.created === "boolean" &&
    (!value.created || value.changed)
  );
}

function isDefinitionEnableResult(
  value: unknown,
): value is DefinitionEnableResult {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    value.status === "enabled" &&
    typeof value.changed === "boolean"
  );
}

function isDefinitionLifecycleResult(
  value: unknown,
  expectedStatuses: readonly ("disabled" | "archived")[],
): value is
  DefinitionDisableResult | DefinitionArchiveResult | DefinitionRestoreResult {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    expectedStatuses.some((status) => value.status === status) &&
    typeof value.changed === "boolean"
  );
}

function isDefinitionPayload(value: unknown): boolean {
  try {
    const parsed = parseDefinitionApplyPayload(value);
    return (
      parsed.definitionId === undefined && parsed.baseRevision === undefined
    );
  } catch {
    return false;
  }
}

function isDefinitionInspectResult(
  value: unknown,
): value is DefinitionInspectResult {
  if (
    !isRecord(value) ||
    typeof value.definitionId !== "string" ||
    value.definitionId.length === 0 ||
    !isPositiveSafeInteger(value.revision) ||
    !isPositiveSafeInteger(value.currentRevision) ||
    !isDefinitionStatus(value.status) ||
    !isExactUtcInstant(value.createdAt) ||
    (value.executionTimeoutMs !== null &&
      !isPositiveSafeInteger(value.executionTimeoutMs)) ||
    (value.concurrencyKey !== null &&
      (typeof value.concurrencyKey !== "string" ||
        value.concurrencyKey.length === 0))
  ) {
    return false;
  }

  return isDefinitionPayload({
    command: value.command,
    triggerInputSchema: value.triggerInputSchema,
    resourceLimits: value.resourceLimits,
    retryPolicy: value.retryPolicy,
    ...(value.executionTimeoutMs === null
      ? {}
      : { executionTimeoutMs: value.executionTimeoutMs }),
    ...(value.concurrencyKey === null
      ? {}
      : { concurrencyKey: value.concurrencyKey }),
  });
}

function isDefinitionSummary(value: unknown): boolean {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isPositiveSafeInteger(value.currentRevision) &&
    isDefinitionStatus(value.status) &&
    isExactUtcInstant(value.createdAt) &&
    isExactUtcInstant(value.updatedAt) &&
    typeof value.commandExecutable === "string" &&
    value.commandExecutable.length > 0 &&
    isRecord(value.readiness) &&
    typeof value.readiness.ready === "boolean" &&
    Number.isSafeInteger(value.readiness.findingCount) &&
    (value.readiness.findingCount as number) >= 0 &&
    isExactUtcInstant(value.readiness.checkedAt) &&
    typeof value.readiness.nextAction === "string" &&
    value.readiness.nextAction.length > 0
  );
}

function isDefinitionRevisionSummary(value: unknown): boolean {
  return (
    isRecord(value) &&
    isPositiveSafeInteger(value.revision) &&
    isExactUtcInstant(value.createdAt)
  );
}

function hasValidContinuation(value: Record<string, unknown>): value is Record<
  string,
  unknown
> & {
  readonly hasMore: boolean;
  readonly nextAction: string;
  readonly nextCursor?: string;
} {
  if (
    typeof value.hasMore !== "boolean" ||
    typeof value.nextAction !== "string" ||
    value.nextAction.length === 0
  ) {
    return false;
  }
  if (value.hasMore) {
    return typeof value.nextCursor === "string" && value.nextCursor.length > 0;
  }
  return !Object.hasOwn(value, "nextCursor");
}

function isDefinitionListResponse(
  value: unknown,
): value is DefinitionListResponse {
  return (
    isRecord(value) &&
    Array.isArray(value.definitions) &&
    value.definitions.every((entry) => isDefinitionSummary(entry)) &&
    hasValidContinuation(value)
  );
}

function isDefinitionRevisionsResponse(
  value: unknown,
): value is DefinitionRevisionsResponse {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    Array.isArray(value.revisions) &&
    value.revisions.every((entry) => isDefinitionRevisionSummary(entry)) &&
    hasValidContinuation(value)
  );
}

function isDefinitionScheduleReferencesResponse(
  value: unknown,
): value is DefinitionScheduleReferencesResponse {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    isExactUtcInstant(value.checkedAt) &&
    Array.isArray(value.references) &&
    value.references.every(
      (reference) =>
        isRecord(reference) &&
        typeof reference.scheduleId === "string" &&
        reference.scheduleId.length > 0 &&
        isPositiveSafeInteger(reference.scheduleRevision) &&
        isScheduleStatus(reference.scheduleStatus) &&
        typeof reference.protectionActive === "boolean" &&
        typeof reference.compatible === "boolean" &&
        Number.isSafeInteger(reference.findingCount) &&
        (reference.findingCount as number) >= 0 &&
        (reference.finding === undefined ||
          isDiagnosticFinding(reference.finding)) &&
        (reference.compatible
          ? reference.findingCount === 0 && reference.finding === undefined
          : (reference.findingCount as number) > 0 &&
            reference.finding !== undefined) &&
        typeof reference.nextAction === "string" &&
        reference.nextAction.length > 0,
    ) &&
    hasValidContinuation(value)
  );
}

function isDefinitionApplyExport(
  value: unknown,
): value is DefinitionApplyExport {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    isDefinitionPayload(value.definition)
  );
}

function isScheduleStatus(value: unknown): boolean {
  return (
    value === "disabled" ||
    value === "enabled" ||
    value === "completed" ||
    value === "archived"
  );
}

function isSchedulePayload(value: unknown): boolean {
  if (!isRecord(value)) return false;
  try {
    const parsed = parseScheduleApplyPayload(value);
    return (
      parsed.scheduleId === undefined &&
      parsed.baseRevision === undefined &&
      canonicalScheduleApplyPayload(extractSchedulePayload(parsed)) ===
        canonicalJson(value)
    );
  } catch {
    return false;
  }
}

function isScheduleApplyResult(value: unknown): value is ScheduleApplyResult {
  return (
    isRecord(value) &&
    typeof value.scheduleId === "string" &&
    value.scheduleId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    isScheduleStatus(value.status) &&
    typeof value.changed === "boolean" &&
    typeof value.created === "boolean" &&
    (!value.created || value.changed)
  );
}

function isScheduleEnableResult(value: unknown): value is ScheduleEnableResult {
  return (
    isRecord(value) &&
    typeof value.scheduleId === "string" &&
    value.scheduleId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    value.status === "enabled" &&
    typeof value.changed === "boolean"
  );
}

function isScheduleLifecycleResult(
  value: unknown,
  statuses: readonly ("disabled" | "completed" | "archived")[],
): value is
  ScheduleDisableResult | ScheduleArchiveResult | ScheduleRestoreResult {
  return (
    isRecord(value) &&
    typeof value.scheduleId === "string" &&
    value.scheduleId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    statuses.some((status) => value.status === status) &&
    typeof value.changed === "boolean"
  );
}

function isScheduleOverlapBlocker(value: unknown): boolean {
  return (
    isRecord(value) &&
    typeof value.jobId === "string" &&
    value.jobId.length > 0 &&
    (value.state === "queued" ||
      value.state === "running" ||
      value.state === "retry_wait" ||
      value.state === "cancel_requested" ||
      value.state === "unknown") &&
    (value.executionHold === null ||
      (isRecord(value.executionHold) &&
        typeof value.executionHold.attemptId === "string" &&
        value.executionHold.attemptId.length > 0)) &&
    ((value.state === "unknown" && value.executionHold !== null) ||
      (value.state !== "unknown" && value.executionHold === null))
  );
}

function isScheduleOccurrence(value: unknown): boolean {
  return (
    isRecord(value) &&
    typeof value.occurrenceId === "string" &&
    value.occurrenceId.length > 0 &&
    typeof value.scheduleId === "string" &&
    value.scheduleId.length > 0 &&
    isPositiveSafeInteger(value.scheduleRevision) &&
    isExactUtcInstant(value.scheduledAt) &&
    typeof value.localMinute === "string" &&
    /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/u.test(value.localMinute) &&
    isExactUtcInstant(value.accountedAt) &&
    typeof value.timeZone === "string" &&
    value.timeZone.length > 0 &&
    (value.status === "fired" ||
      value.status === "missed" ||
      value.status === "overlap_skipped") &&
    (value.missReason === null ||
      value.missReason === "definition_disabled" ||
      value.missReason === "late_policy_skip" ||
      value.missReason === "trigger_input_invalid" ||
      value.missReason === "trigger_input_too_large") &&
    Number.isSafeInteger(value.latenessMs) &&
    (value.latenessMs as number) >= 0 &&
    (value.jobId === null ||
      (typeof value.jobId === "string" && value.jobId.length > 0)) &&
    (value.overlapBlocker === null ||
      isScheduleOverlapBlocker(value.overlapBlocker)) &&
    ((value.status === "fired" &&
      value.missReason === null &&
      value.jobId !== null &&
      value.overlapBlocker === null) ||
      (value.status === "missed" &&
        value.missReason !== null &&
        value.jobId === null &&
        value.overlapBlocker === null) ||
      (value.status === "overlap_skipped" &&
        value.missReason === null &&
        value.jobId === null &&
        value.overlapBlocker !== null))
  );
}

function isScheduleCompletion(value: unknown): boolean {
  return (
    isRecord(value) &&
    isExactUtcInstant(value.completedAt) &&
    isScheduleOccurrence(value.occurrence)
  );
}

function isScheduleInspectResult(
  value: unknown,
): value is ScheduleInspectResult {
  if (
    !isRecord(value) ||
    typeof value.scheduleId !== "string" ||
    value.scheduleId.length === 0 ||
    !isPositiveSafeInteger(value.revision) ||
    !isPositiveSafeInteger(value.currentRevision) ||
    !isScheduleStatus(value.status) ||
    !isExactUtcInstant(value.createdAt) ||
    (value.completion !== null && !isScheduleCompletion(value.completion)) ||
    (value.status === "completed" && value.completion === null)
  ) {
    return false;
  }
  return isSchedulePayload({
    ...(value.label === undefined ? {} : { label: value.label }),
    definitionId: value.definitionId,
    triggerInput: value.triggerInput,
    timeZone: value.timeZone,
    ...(value.at === undefined ? {} : { at: value.at }),
    ...(value.cron === undefined ? {} : { cron: value.cron }),
    latePolicy: value.latePolicy,
  });
}

function isScheduleSummary(value: unknown): boolean {
  return (
    isRecord(value) &&
    typeof value.scheduleId === "string" &&
    value.scheduleId.length > 0 &&
    isPositiveSafeInteger(value.currentRevision) &&
    isScheduleStatus(value.status) &&
    isExactUtcInstant(value.createdAt) &&
    isExactUtcInstant(value.updatedAt) &&
    (value.completion === null || isScheduleCompletion(value.completion)) &&
    (value.status !== "completed" || value.completion !== null) &&
    isSchedulePayload({
      ...(value.label === undefined ? {} : { label: value.label }),
      definitionId: value.definitionId,
      triggerInput: null,
      timeZone: value.timeZone,
      ...(value.at === undefined ? {} : { at: value.at }),
      ...(value.cron === undefined ? {} : { cron: value.cron }),
      latePolicy: value.latePolicy,
    })
  );
}

function isScheduleListResponse(value: unknown): value is ScheduleListResponse {
  return (
    isRecord(value) &&
    Array.isArray(value.schedules) &&
    value.schedules.every(isScheduleSummary) &&
    hasValidContinuation(value)
  );
}

function isScheduleRevisionsResponse(
  value: unknown,
): value is ScheduleRevisionsResponse {
  return (
    isRecord(value) &&
    typeof value.scheduleId === "string" &&
    value.scheduleId.length > 0 &&
    Array.isArray(value.revisions) &&
    value.revisions.every(isDefinitionRevisionSummary) &&
    hasValidContinuation(value)
  );
}

function isScheduleApplyExport(value: unknown): value is ScheduleApplyExport {
  return (
    isRecord(value) &&
    typeof value.scheduleId === "string" &&
    value.scheduleId.length > 0 &&
    isPositiveSafeInteger(value.revision) &&
    isSchedulePayload(value.schedule)
  );
}

function isDiagnosticFinding(value: unknown): boolean {
  return (
    isRecord(value) &&
    typeof value.code === "string" &&
    value.code.length > 0 &&
    value.severity === "error" &&
    typeof value.message === "string" &&
    value.message.length > 0 &&
    isRecord(value.evidence) &&
    Object.values(value.evidence).every(
      (entry) =>
        typeof entry === "string" ||
        typeof entry === "number" ||
        typeof entry === "boolean",
    ) &&
    typeof value.nextAction === "string" &&
    value.nextAction.length > 0
  );
}

function isDiagnosticSummaryEntry(value: unknown): boolean {
  return (
    isRecord(value) &&
    typeof value.code === "string" &&
    value.code.length > 0 &&
    value.severity === "error" &&
    isPositiveSafeInteger(value.count)
  );
}

function isJobState(value: unknown): boolean {
  return (
    value === "queued" ||
    value === "running" ||
    value === "retry_wait" ||
    value === "succeeded" ||
    value === "failed" ||
    value === "cancel_requested" ||
    value === "cancelled" ||
    value === "unknown"
  );
}

function isQueueEvent(value: unknown): value is QueueEvent {
  return (
    isRecord(value) &&
    isPositiveSafeInteger(value.sequence) &&
    isExactUtcInstant(value.createdAt) &&
    typeof value.eventCode === "string" &&
    value.eventCode.length > 0 &&
    ((value.definitionId === undefined &&
      value.definitionRevision === undefined) ||
      (typeof value.definitionId === "string" &&
        value.definitionId.length > 0 &&
        isPositiveSafeInteger(value.definitionRevision))) &&
    ((value.scheduleId === undefined && value.scheduleRevision === undefined) ||
      (typeof value.scheduleId === "string" &&
        value.scheduleId.length > 0 &&
        isPositiveSafeInteger(value.scheduleRevision))) &&
    (value.occurrenceId === undefined ||
      (typeof value.occurrenceId === "string" &&
        value.occurrenceId.length > 0 &&
        value.scheduleId !== undefined)) &&
    (value.jobId === undefined ||
      (typeof value.jobId === "string" && value.jobId.length > 0)) &&
    isRecord(value.details)
  );
}

function isEventCatchUpResponse(
  value: unknown,
): value is QueueEventCatchUpResponse {
  return (
    isRecord(value) &&
    Array.isArray(value.events) &&
    value.events.every((event) => isQueueEvent(event)) &&
    Number.isSafeInteger(value.availableFromSequence) &&
    (value.availableFromSequence as number) > 0 &&
    Number.isSafeInteger(value.availableThroughSequence) &&
    (value.availableThroughSequence as number) >= 0 &&
    (value.availableFromSequence as number) <=
      (value.availableThroughSequence as number) + 1 &&
    typeof value.hasMore === "boolean" &&
    typeof value.nextCursor === "string" &&
    value.nextCursor.length > 0 &&
    typeof value.nextAction === "string" &&
    value.nextAction.length > 0
  );
}

function isQueueEventWatchEventFrame(
  value: unknown,
): value is QueueEventWatchEventFrame {
  return (
    isRecord(value) &&
    value.type === "event" &&
    isQueueEvent(value.event) &&
    typeof value.cursor === "string" &&
    value.cursor.length > 0 &&
    (value.requestId === undefined ||
      (typeof value.requestId === "string" &&
        value.requestId.length > 0 &&
        Buffer.byteLength(value.requestId, "utf8") <= REQUEST_ID_BYTES))
  );
}

function isQueueEventWatchHeartbeatFrame(
  value: unknown,
): value is QueueEventWatchHeartbeatFrame {
  return (
    isRecord(value) &&
    value.type === "heartbeat" &&
    isExactUtcInstant(value.sentAt) &&
    typeof value.confirmedCursor === "string" &&
    value.confirmedCursor.length > 0 &&
    (value.requestId === undefined ||
      (typeof value.requestId === "string" &&
        value.requestId.length > 0 &&
        Buffer.byteLength(value.requestId, "utf8") <= REQUEST_ID_BYTES))
  );
}

function isJobListLatestAttempt(value: unknown): boolean {
  if (
    !isRecord(value) ||
    typeof value.attemptId !== "string" ||
    value.attemptId.length === 0 ||
    !isPositiveSafeInteger(value.attemptNumber) ||
    (value.state !== "running" &&
      value.state !== "succeeded" &&
      value.state !== "failed" &&
      value.state !== "timed_out" &&
      value.state !== "cancelled" &&
      value.state !== "unknown") ||
    !isExactUtcInstant(value.claimedAt) ||
    typeof value.stdoutArtifactId !== "string" ||
    value.stdoutArtifactId.length === 0 ||
    Buffer.byteLength(value.stdoutArtifactId, "utf8") > 256 ||
    typeof value.stderrArtifactId !== "string" ||
    value.stderrArtifactId.length === 0 ||
    Buffer.byteLength(value.stderrArtifactId, "utf8") > 256 ||
    value.stdoutArtifactId === value.stderrArtifactId ||
    (value.resultArtifactId !== undefined &&
      (typeof value.resultArtifactId !== "string" ||
        value.resultArtifactId.length === 0 ||
        Buffer.byteLength(value.resultArtifactId, "utf8") > 256))
  ) {
    return false;
  }
  if (value.state === "running") {
    return value.finishedAt === undefined && value.outcomeCode === undefined;
  }
  if (!isExactUtcInstant(value.finishedAt)) return false;
  if (value.state === "succeeded") {
    return value.outcomeCode === "COMMAND_SUCCEEDED";
  }
  if (value.state === "timed_out") {
    return value.outcomeCode === "EXECUTION_TIMED_OUT";
  }
  if (value.state === "cancelled") {
    return value.outcomeCode === "CANCELLATION_CONFIRMED";
  }
  if (value.state === "unknown") {
    return value.outcomeCode === "EXECUTION_OUTCOME_UNKNOWN";
  }
  return (
    value.outcomeCode === "COMMAND_EXITED_NONZERO" ||
    value.outcomeCode === "COMMAND_TERMINATED_BY_SIGNAL" ||
    value.outcomeCode === "COMMAND_START_FAILED" ||
    value.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" ||
    value.outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
    value.outcomeCode === "RESULT_PUBLICATION_INVALID"
  );
}

function isJobListResponse(value: unknown): value is JobListResponse {
  return (
    isRecord(value) &&
    Array.isArray(value.jobs) &&
    value.jobs.every(
      (job) =>
        isRecord(job) &&
        typeof job.jobId === "string" &&
        job.jobId.length > 0 &&
        isJobState(job.state) &&
        isExactUtcInstant(job.createdAt) &&
        isExactUtcInstant(job.queuedAt) &&
        typeof job.definitionId === "string" &&
        job.definitionId.length > 0 &&
        isPositiveSafeInteger(job.definitionRevision) &&
        (job.label === undefined ||
          labelValidationFailure(job.label) === undefined) &&
        (job.concurrencyKey === null ||
          (typeof job.concurrencyKey === "string" &&
            job.concurrencyKey.length > 0)) &&
        isRecord(job.origin) &&
        (job.origin.kind === "manual" || job.origin.kind === "schedule") &&
        (job.latestAttempt === null ||
          isJobListLatestAttempt(job.latestAttempt)),
    ) &&
    hasValidContinuation(value)
  );
}

function isDurableJob(value: unknown): value is DurableJob {
  if (
    !isRecord(value) ||
    typeof value.jobId !== "string" ||
    value.jobId.length === 0 ||
    typeof value.definitionId !== "string" ||
    value.definitionId.length === 0 ||
    !isPositiveSafeInteger(value.definitionRevision) ||
    (value.label !== undefined &&
      labelValidationFailure(value.label) !== undefined) ||
    !isJobState(value.state) ||
    !isExactUtcInstant(value.createdAt) ||
    !isExactUtcInstant(value.queuedAt) ||
    !Number.isSafeInteger(value.triggerInputBytes) ||
    (value.triggerInputBytes as number) < 0 ||
    typeof value.triggerInputSha256 !== "string" ||
    !/^[0-9a-f]{64}$/u.test(value.triggerInputSha256) ||
    typeof value.definitionSnapshotSha256 !== "string" ||
    !/^[0-9a-f]{64}$/u.test(value.definitionSnapshotSha256)
  ) {
    return false;
  }
  if (!isRecord(value.origin)) return false;
  if (value.origin.kind === "manual") {
    return Object.keys(value.origin).length === 1;
  }
  return (
    value.origin.kind === "schedule" &&
    typeof value.origin.scheduleId === "string" &&
    value.origin.scheduleId.length > 0 &&
    isPositiveSafeInteger(value.origin.scheduleRevision) &&
    typeof value.origin.occurrenceId === "string" &&
    value.origin.occurrenceId.length > 0 &&
    isExactUtcInstant(value.origin.scheduledAt) &&
    typeof value.origin.localMinute === "string" &&
    /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/u.test(value.origin.localMinute) &&
    typeof value.origin.timeZone === "string" &&
    value.origin.timeZone.length > 0 &&
    Number.isSafeInteger(value.origin.latenessMs) &&
    (value.origin.latenessMs as number) >= 0
  );
}

function losslessOutputPayloadBytes(value: unknown): Buffer | undefined {
  if (!isRecord(value)) return undefined;
  if (
    value.encoding === "utf8" &&
    typeof value.text === "string" &&
    isWellFormedUnicode(value.text) &&
    Object.keys(value).length === 2
  ) {
    return Buffer.from(value.text, "utf8");
  }
  if (
    value.encoding === "base64" &&
    typeof value.base64 === "string" &&
    Object.keys(value).length === 2
  ) {
    const bytes = Buffer.from(value.base64, "base64");
    return bytes.toString("base64") === value.base64 ? bytes : undefined;
  }
  return undefined;
}

function isArtifactRetentionView(value: Record<string, unknown>): boolean {
  return (
    (value.availability === "available" || value.availability === "expired") &&
    (value.sha256 === null ||
      (typeof value.sha256 === "string" &&
        /^[0-9a-f]{64}$/u.test(value.sha256))) &&
    (value.expiresAt === null || isExactUtcInstant(value.expiresAt)) &&
    (value.expiredAt === null || isExactUtcInstant(value.expiredAt)) &&
    (value.availability === "available"
      ? value.expiredAt === null
      : value.sha256 !== null &&
        value.expiresAt !== null &&
        value.expiredAt !== null)
  );
}

function isOutputView(value: unknown): value is OutputView {
  if (
    !isRecord(value) ||
    !isArtifactRetentionView(value) ||
    typeof value.artifactId !== "string" ||
    value.artifactId.length === 0 ||
    !Number.isSafeInteger(value.totalBytes) ||
    (value.totalBytes as number) < 0 ||
    !Number.isSafeInteger(value.omittedBytes) ||
    (value.omittedBytes as number) < 0
  ) {
    return false;
  }
  const first = losslessOutputPayloadBytes(value.first);
  const tail = losslessOutputPayloadBytes(value.tail);
  return (
    first !== undefined &&
    tail !== undefined &&
    first.length <= OUTPUT_FIRST_BYTES &&
    tail.length <= OUTPUT_TAIL_BYTES &&
    first.length + tail.length + (value.omittedBytes as number) ===
      value.totalBytes
  );
}

function isOutputReadResult(value: unknown): value is OutputReadResult {
  if (
    !isRecord(value) ||
    !isArtifactRetentionView(value) ||
    value.availability !== "available" ||
    typeof value.artifactId !== "string" ||
    value.artifactId.length === 0 ||
    !Number.isSafeInteger(value.startByte) ||
    (value.startByte as number) < 0 ||
    !Number.isSafeInteger(value.endByte) ||
    (value.endByte as number) < (value.startByte as number) ||
    !Number.isSafeInteger(value.totalBytes) ||
    (value.totalBytes as number) < (value.endByte as number) ||
    value.nextCursor !== value.endByte ||
    typeof value.nextAction !== "string" ||
    value.nextAction.length === 0
  ) {
    return false;
  }
  const payload = losslessOutputPayloadBytes(value.payload);
  return (
    payload !== undefined &&
    payload.length === (value.endByte as number) - (value.startByte as number)
  );
}

function isResultArtifactReference(value: unknown): boolean {
  return (
    isRecord(value) &&
    isArtifactRetentionView(value) &&
    value.expiresAt !== null &&
    typeof value.artifactId === "string" &&
    value.artifactId.length > 0 &&
    Buffer.byteLength(value.artifactId, "utf8") <= 256 &&
    Number.isSafeInteger(value.totalBytes) &&
    (value.totalBytes as number) >= 0 &&
    typeof value.sha256 === "string" &&
    /^[0-9a-f]{64}$/u.test(value.sha256)
  );
}

function isDurableAttempt(value: unknown): value is DurableAttempt {
  if (
    !isRecord(value) ||
    typeof value.attemptId !== "string" ||
    value.attemptId.length === 0 ||
    typeof value.jobId !== "string" ||
    value.jobId.length === 0 ||
    !isPositiveSafeInteger(value.attemptNumber) ||
    (value.state !== "running" &&
      value.state !== "succeeded" &&
      value.state !== "failed" &&
      value.state !== "timed_out" &&
      value.state !== "cancelled" &&
      value.state !== "unknown") ||
    !isExactUtcInstant(value.claimedAt) ||
    !isRecord(value.output) ||
    !isOutputView(value.output.stdout) ||
    !isOutputView(value.output.stderr) ||
    (value.result !== null && !isResultArtifactReference(value.result))
  ) {
    return false;
  }
  if (value.state === "running") {
    return value.finishedAt === undefined && value.outcome === undefined;
  }
  if (!isExactUtcInstant(value.finishedAt) || !isRecord(value.outcome)) {
    return false;
  }
  if (
    value.outcome.terminationEvidence !== undefined &&
    (value.state !== "unknown" ||
      value.outcome.terminationEvidence !== "host_reboot")
  ) {
    return false;
  }
  if (value.state === "unknown") {
    return (
      value.outcome.code === "EXECUTION_OUTCOME_UNKNOWN" &&
      typeof value.outcome.diagnostic === "string" &&
      value.outcome.diagnostic.length > 0 &&
      value.outcome.exitCode === null &&
      value.outcome.exitSignal === null &&
      (value.lateEvidence === undefined ||
        isLateTerminalEvidence(value.lateEvidence))
    );
  }
  if (value.state === "timed_out") {
    return (
      value.outcome.code === "EXECUTION_TIMED_OUT" &&
      typeof value.outcome.diagnostic === "string" &&
      value.outcome.diagnostic.length > 0 &&
      (value.outcome.exitCode === null ||
        (Number.isSafeInteger(value.outcome.exitCode) &&
          (value.outcome.exitCode as number) >= 0)) &&
      (value.outcome.exitSignal === null ||
        (typeof value.outcome.exitSignal === "string" &&
          value.outcome.exitSignal.length > 0))
    );
  }
  if (value.state === "cancelled") {
    return (
      value.outcome.code === "CANCELLATION_CONFIRMED" &&
      typeof value.outcome.diagnostic === "string" &&
      value.outcome.diagnostic.length > 0 &&
      (value.outcome.exitCode === null ||
        (Number.isSafeInteger(value.outcome.exitCode) &&
          (value.outcome.exitCode as number) >= 0)) &&
      (value.outcome.exitSignal === null ||
        (typeof value.outcome.exitSignal === "string" &&
          value.outcome.exitSignal.length > 0))
    );
  }
  return (
    (value.outcome.code === "COMMAND_SUCCEEDED" ||
      value.outcome.code === "COMMAND_EXITED_NONZERO" ||
      value.outcome.code === "COMMAND_TERMINATED_BY_SIGNAL" ||
      value.outcome.code === "COMMAND_START_FAILED" ||
      value.outcome.code === "OUTPUT_LIMIT_EXCEEDED" ||
      value.outcome.code === "RESULT_LIMIT_EXCEEDED" ||
      value.outcome.code === "RESULT_PUBLICATION_INVALID") &&
    typeof value.outcome.diagnostic === "string" &&
    value.outcome.diagnostic.length > 0 &&
    (value.outcome.exitCode === null ||
      (Number.isSafeInteger(value.outcome.exitCode) &&
        (value.outcome.exitCode as number) >= 0)) &&
    (value.outcome.exitSignal === null ||
      (typeof value.outcome.exitSignal === "string" &&
        value.outcome.exitSignal.length > 0)) &&
    (value.state === "succeeded"
      ? value.outcome.code === "COMMAND_SUCCEEDED" &&
        value.outcome.exitCode === 0 &&
        value.outcome.exitSignal === null
      : value.outcome.code === "COMMAND_EXITED_NONZERO"
        ? typeof value.outcome.exitCode === "number" &&
          value.outcome.exitCode > 0 &&
          value.outcome.exitSignal === null
        : value.outcome.code === "COMMAND_TERMINATED_BY_SIGNAL"
          ? value.outcome.exitCode === null && value.outcome.exitSignal !== null
          : value.outcome.code === "COMMAND_START_FAILED"
            ? value.outcome.exitCode === null &&
              value.outcome.exitSignal === null
            : (value.outcome.code === "OUTPUT_LIMIT_EXCEEDED" ||
                value.outcome.code === "RESULT_LIMIT_EXCEEDED" ||
                value.outcome.code === "RESULT_PUBLICATION_INVALID") &&
              !(
                value.outcome.exitCode !== null &&
                value.outcome.exitSignal !== null
              ))
  );
}

function isTerminalOutputMetadata(value: unknown): boolean {
  return (
    isRecord(value) &&
    isArtifactRetentionView(value) &&
    value.expiresAt !== null &&
    typeof value.artifactId === "string" &&
    value.artifactId.length > 0 &&
    Number.isSafeInteger(value.totalBytes) &&
    (value.totalBytes as number) >= 0
  );
}

function isLateTerminalEvidence(value: unknown): boolean {
  return (
    isRecord(value) &&
    isExactUtcInstant(value.attachedAt) &&
    isExactUtcInstant(value.finishedAt) &&
    isRecord(value.outcome) &&
    (value.outcome.code === "COMMAND_SUCCEEDED" ||
      value.outcome.code === "COMMAND_EXITED_NONZERO" ||
      value.outcome.code === "COMMAND_TERMINATED_BY_SIGNAL" ||
      value.outcome.code === "COMMAND_START_FAILED" ||
      value.outcome.code === "OUTPUT_LIMIT_EXCEEDED" ||
      value.outcome.code === "RESULT_LIMIT_EXCEEDED" ||
      value.outcome.code === "RESULT_PUBLICATION_INVALID") &&
    typeof value.outcome.diagnostic === "string" &&
    value.outcome.diagnostic.length > 0 &&
    (value.outcome.exitCode === null ||
      (Number.isSafeInteger(value.outcome.exitCode) &&
        (value.outcome.exitCode as number) >= 0)) &&
    (value.outcome.exitSignal === null ||
      (typeof value.outcome.exitSignal === "string" &&
        value.outcome.exitSignal.length > 0)) &&
    (value.output === null ||
      (isRecord(value.output) &&
        isTerminalOutputMetadata(value.output.stdout) &&
        isTerminalOutputMetadata(value.output.stderr))) &&
    (value.result === null || isResultArtifactReference(value.result))
  );
}

function isAutomaticRetry(value: unknown): value is AutomaticRetry {
  return (
    isRecord(value) &&
    typeof value.failedAttemptId === "string" &&
    value.failedAttemptId.length > 0 &&
    isPositiveSafeInteger(value.failedAttemptNumber) &&
    isPositiveSafeInteger(value.nextAttemptNumber) &&
    value.nextAttemptNumber === (value.failedAttemptNumber as number) + 1 &&
    isExactUtcInstant(value.eligibleAt) &&
    isPositiveSafeInteger(value.delayMs) &&
    (value.claimedAt === null || isExactUtcInstant(value.claimedAt))
  );
}

function isManualRetry(value: unknown): value is ManualRetry {
  return (
    isRecord(value) &&
    typeof value.attemptId === "string" &&
    value.attemptId.length > 0 &&
    isPositiveSafeInteger(value.attemptNumber) &&
    isExactUtcInstant(value.requestedAt) &&
    (value.claimedAt === null || isExactUtcInstant(value.claimedAt)) &&
    typeof value.duplicateEffectsAcknowledged === "boolean"
  );
}

function isCancellationRequest(value: unknown): value is CancellationRequest {
  if (
    !isRecord(value) ||
    typeof value.requestId !== "string" ||
    value.requestId.length === 0 ||
    typeof value.jobId !== "string" ||
    value.jobId.length === 0 ||
    !isExactUtcInstant(value.requestedAt)
  ) {
    return false;
  }
  if (value.attemptId === null) {
    return (
      value.status === "cancelled" &&
      value.signalDeliveredAt === null &&
      isExactUtcInstant(value.resolvedAt) &&
      value.resolvedAt === value.requestedAt
    );
  }
  return (
    typeof value.attemptId === "string" &&
    value.attemptId.length > 0 &&
    (value.status === "requested" ||
      value.status === "late" ||
      value.status === "cancelled" ||
      value.status === "superseded" ||
      value.status === "unknown") &&
    (value.signalDeliveredAt === null ||
      isExactUtcInstant(value.signalDeliveredAt)) &&
    (value.resolvedAt === null || isExactUtcInstant(value.resolvedAt)) &&
    (value.status === "requested"
      ? value.signalDeliveredAt === null && value.resolvedAt === null
      : value.resolvedAt !== null) &&
    ((value.status !== "cancelled" && value.status !== "superseded") ||
      value.signalDeliveredAt !== null) &&
    (value.status !== "late" || value.signalDeliveredAt === null)
  );
}

function isExecutionTimeout(value: unknown): value is ExecutionTimeout {
  return (
    isRecord(value) &&
    typeof value.requestId === "string" &&
    value.requestId.length > 0 &&
    typeof value.attemptId === "string" &&
    value.attemptId.length > 0 &&
    typeof value.jobId === "string" &&
    value.jobId.length > 0 &&
    isPositiveSafeInteger(value.timeoutMs) &&
    isExactUtcInstant(value.startedAt) &&
    (value.requestedAt === null || isExactUtcInstant(value.requestedAt)) &&
    (value.status === "pending" ||
      value.status === "requested" ||
      value.status === "not_reached" ||
      value.status === "late" ||
      value.status === "timed_out" ||
      value.status === "superseded" ||
      value.status === "unknown") &&
    (value.signalDeliveredAt === null ||
      isExactUtcInstant(value.signalDeliveredAt)) &&
    (value.resolvedAt === null || isExactUtcInstant(value.resolvedAt)) &&
    (value.automaticRetryEligible === null ||
      typeof value.automaticRetryEligible === "boolean")
  );
}

function isExecutionHold(value: unknown): boolean {
  return (
    isRecord(value) &&
    typeof value.attemptId === "string" &&
    typeof value.jobId === "string" &&
    typeof value.definitionId === "string" &&
    isPositiveSafeInteger(value.definitionRevision) &&
    (value.concurrencyKey === null ||
      typeof value.concurrencyKey === "string") &&
    (value.status === "active" || value.status === "released") &&
    isExactUtcInstant(value.createdAt) &&
    (value.releasedAt === null || isExactUtcInstant(value.releasedAt)) &&
    (value.releaseReason === null ||
      value.releaseReason === "late_terminal_evidence" ||
      value.releaseReason === "duplicate_effects_acknowledged") &&
    typeof value.duplicateEffectsAcknowledged === "boolean"
  );
}

function isJobInspectionSnapshot(value: unknown): boolean {
  if (
    !isRecord(value) ||
    !Object.prototype.hasOwnProperty.call(value, "triggerInput")
  ) {
    return false;
  }
  try {
    canonicalJson(value.triggerInput);
    return isDefinitionPayload(value.definition);
  } catch {
    return false;
  }
}

function isJobInspection(value: unknown): value is JobInspection {
  return (
    isRecord(value) &&
    isDurableJob(value.job) &&
    isJobInspectionSnapshot(value.snapshot) &&
    Array.isArray(value.attempts) &&
    value.attempts.every((attempt) => isDurableAttempt(attempt)) &&
    Array.isArray(value.automaticRetries) &&
    value.automaticRetries.every((retry) => isAutomaticRetry(retry)) &&
    Array.isArray(value.manualRetries) &&
    value.manualRetries.every((retry) => isManualRetry(retry)) &&
    typeof value.deadLetter === "boolean" &&
    value.deadLetter === ((value.job as DurableJob).state === "failed") &&
    (value.executionHold === null || isExecutionHold(value.executionHold)) &&
    (value.cancellation === null ||
      isCancellationRequest(value.cancellation)) &&
    (value.executionTimeout === null ||
      isExecutionTimeout(value.executionTimeout))
  );
}

function isCancellationRequestResult(
  value: unknown,
): value is CancellationRequestResult {
  return (
    isRecord(value) &&
    typeof value.changed === "boolean" &&
    isDurableJob(value.job) &&
    isCancellationRequest(value.cancellation)
  );
}

function isManualRetryResult(value: unknown): value is ManualRetryResult {
  return (
    isRecord(value) &&
    typeof value.changed === "boolean" &&
    isDurableJob(value.job) &&
    isManualRetry(value.manualRetry)
  );
}

function isExecutionHoldReleaseResult(
  value: unknown,
): value is ExecutionHoldReleaseResult {
  return (
    isRecord(value) &&
    typeof value.changed === "boolean" &&
    isDurableJob(value.job) &&
    isExecutionHold(value.executionHold)
  );
}

function isTriggerValidationPage(
  value: unknown,
): value is TriggerValidationPage {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isPositiveSafeInteger(value.definitionRevision) &&
    isExactUtcInstant(value.checkedAt) &&
    Number.isSafeInteger(value.inputBytes) &&
    (value.inputBytes as number) >= 0 &&
    isPositiveSafeInteger(value.effectiveInputByteLimit) &&
    Array.isArray(value.summary) &&
    value.summary.every((entry) => isDiagnosticSummaryEntry(entry)) &&
    Array.isArray(value.findings) &&
    value.findings.every((entry) => isDiagnosticFinding(entry)) &&
    hasValidContinuation(value)
  );
}

function isDefinitionProtectionPage(
  value: unknown,
): value is DefinitionProtectionPage {
  return (
    isRecord(value) &&
    (value.operation === "definition apply" ||
      value.operation === "definition archive") &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isDefinitionStatus(value.definitionStatus) &&
    isPositiveSafeInteger(value.currentRevision) &&
    isPositiveSafeInteger(value.candidateRevision) &&
    isExactUtcInstant(value.checkedAt) &&
    Array.isArray(value.summary) &&
    value.summary.every((entry) => isDiagnosticSummaryEntry(entry)) &&
    Array.isArray(value.findings) &&
    value.findings.every((entry) => isDiagnosticFinding(entry)) &&
    hasValidContinuation(value)
  );
}

function isDefinitionReadinessPage(
  value: unknown,
): value is DefinitionReadinessPage {
  return (
    isRecord(value) &&
    typeof value.definitionId === "string" &&
    value.definitionId.length > 0 &&
    isDefinitionStatus(value.status) &&
    isPositiveSafeInteger(value.revision) &&
    isPositiveSafeInteger(value.currentRevision) &&
    typeof value.ready === "boolean" &&
    isExactUtcInstant(value.checkedAt) &&
    Array.isArray(value.summary) &&
    value.summary.every((entry) => isDiagnosticSummaryEntry(entry)) &&
    Array.isArray(value.findings) &&
    value.findings.every((entry) => isDiagnosticFinding(entry)) &&
    hasValidContinuation(value)
  );
}

function isQueueCheckReference(value: unknown): boolean {
  return (
    isRecord(value) &&
    (value.kind === "definition" ||
      value.kind === "host_configuration" ||
      value.kind === "path_root" ||
      value.kind === "socket" ||
      value.kind === "startup_adapter" ||
      value.kind === "storage") &&
    typeof value.id === "string" &&
    value.id.length > 0
  );
}

function isQueueCheckPage(value: unknown): value is QueueCheckPage {
  if (
    !isRecord(value) ||
    typeof value.healthy !== "boolean" ||
    !isExactUtcInstant(value.checkedAt) ||
    !Array.isArray(value.summary) ||
    !value.summary.every(
      (entry) =>
        isRecord(entry) &&
        typeof entry.code === "string" &&
        entry.code.length > 0 &&
        (entry.severity === "error" || entry.severity === "info") &&
        isPositiveSafeInteger(entry.count),
    ) ||
    !Array.isArray(value.sources) ||
    !value.sources.every(
      (source) =>
        isRecord(source) &&
        (source.source === "host_configuration" ||
          source.source === "startup_adapter" ||
          source.source === "socket" ||
          source.source === "storage" ||
          source.source === "path_root" ||
          source.source === "definition") &&
        (source.health === "healthy" ||
          source.health === "degraded" ||
          source.health === "unavailable") &&
        isNonNegativeSafeInteger(source.checkedCount) &&
        isNonNegativeSafeInteger(source.findingCount),
    ) ||
    !isNonNegativeSafeInteger(value.findingCount) ||
    !isPositiveSafeInteger(value.limit) ||
    !Array.isArray(value.findings) ||
    !value.findings.every(
      (finding) =>
        isRecord(finding) &&
        (finding.source === "host_configuration" ||
          finding.source === "startup_adapter" ||
          finding.source === "socket" ||
          finding.source === "storage" ||
          finding.source === "path_root" ||
          finding.source === "definition") &&
        typeof finding.code === "string" &&
        finding.code.length > 0 &&
        (finding.severity === "error" || finding.severity === "info") &&
        typeof finding.message === "string" &&
        finding.message.length > 0 &&
        isRecord(finding.evidence) &&
        Object.values(finding.evidence).every(
          (entry) =>
            typeof entry === "string" ||
            typeof entry === "number" ||
            typeof entry === "boolean",
        ) &&
        Array.isArray(finding.references) &&
        finding.references.every((reference) =>
          isQueueCheckReference(reference),
        ) &&
        typeof finding.nextAction === "string" &&
        finding.nextAction.length > 0,
    ) ||
    !hasValidContinuation(value)
  ) {
    return false;
  }
  if (
    value.healthy !==
    !value.summary.some(
      (entry) => isRecord(entry) && entry.severity === "error",
    )
  ) {
    return false;
  }
  if (value.hasMore) {
    return (
      isRecord(value.nextRequest) &&
      value.nextRequest.protocolVersion === PROTOCOL_MAJOR &&
      value.nextRequest.operation === "check" &&
      value.nextRequest.limit === value.limit &&
      value.nextRequest.cursor === value.nextCursor
    );
  }
  return !Object.hasOwn(value, "nextRequest");
}

function isQueueDiagnostic(value: unknown): value is QueueDiagnostic {
  if (!isRecord(value) || !isRecord(value.evidence)) return false;
  return (
    typeof value.code === "string" &&
    value.code.length > 0 &&
    typeof value.message === "string" &&
    value.message.length > 0 &&
    Object.values(value.evidence).every(
      (entry) =>
        typeof entry === "string" ||
        typeof entry === "number" ||
        typeof entry === "boolean",
    ) &&
    typeof value.nextAction === "string" &&
    value.nextAction.length > 0 &&
    (value.readiness === undefined ||
      isDefinitionReadinessPage(value.readiness)) &&
    (value.validation === undefined ||
      isTriggerValidationPage(value.validation)) &&
    (value.protection === undefined ||
      isDefinitionProtectionPage(value.protection))
  );
}

function malformedResponse(reason: string): QueueDiagnosticError {
  return protocolError(
    "PROTOCOL_RESPONSE_MALFORMED",
    "Queue daemon returned a malformed response.",
    { reason },
    "Restart the Queue daemon and retry the command.",
  );
}

function parseWatchFrame(input: Buffer): QueueEventWatchFrame {
  if (input.length > PROTOCOL_FRAME_BYTES) {
    throw malformedResponse("response exceeds protocol frame limit");
  }

  let text: string;
  let parsed: unknown;
  try {
    text = utf8Decoder.decode(input);
    parsed = JSON.parse(text) as unknown;
  } catch (error) {
    throw new QueueDiagnosticError(
      malformedResponse("invalid UTF-8 JSON").diagnostic,
      { cause: error },
    );
  }
  if (
    analyzeDuplicateObjectFields(text).first !== undefined ||
    !isRecord(parsed)
  ) {
    throw malformedResponse("expected an unambiguous response object");
  }
  if (parsed.protocolVersion !== PROTOCOL_MAJOR) {
    throw malformedResponse("unexpected response protocolVersion");
  }

  let requestId: string | undefined;
  if (Object.hasOwn(parsed, "requestId")) {
    if (
      typeof parsed.requestId !== "string" ||
      parsed.requestId.length === 0 ||
      Buffer.byteLength(parsed.requestId, "utf8") > REQUEST_ID_BYTES
    ) {
      throw malformedResponse("invalid response requestId");
    }
    requestId = parsed.requestId;
  }

  if (parsed.ok === false && isQueueDiagnostic(parsed.error)) {
    throw new QueueDiagnosticError(parsed.error);
  }
  if (parsed.ok !== true) {
    throw malformedResponse("invalid response result or error shape");
  }
  if (isQueueEventWatchEventFrame(parsed)) {
    return {
      type: "event",
      event: parsed.event,
      cursor: parsed.cursor,
      ...(requestId === undefined ? {} : { requestId }),
    };
  }
  if (isQueueEventWatchHeartbeatFrame(parsed)) {
    return {
      type: "heartbeat",
      sentAt: parsed.sentAt,
      confirmedCursor: parsed.confirmedCursor,
      ...(requestId === undefined ? {} : { requestId }),
    };
  }
  throw malformedResponse("invalid watch frame shape");
}

function queueDaemonUnavailableDiagnostic(
  socketPath: string,
  error: NodeJS.ErrnoException,
  retryOperation: "status" | "check" = "status",
): QueueDiagnosticError {
  return new QueueDiagnosticError(
    {
      code: "QUEUE_DAEMON_UNAVAILABLE",
      message: "Queue daemon is unavailable.",
      evidence: {
        socketPath,
        errorCode: error.code ?? "UNKNOWN",
      },
      nextAction: `Start the Queue with 'omqueue daemon run', then retry 'omqueue ${retryOperation}'.`,
    },
    { cause: error },
  );
}

function watchClosedDiagnostic(): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "QUEUE_WATCH_CLOSED",
    message: "Queue watch stream closed.",
    evidence: {},
    nextAction:
      "Reconnect watch using the last confirmed watch cursor to resume observation.",
  });
}

function parseResponse<T extends ProtocolSuccessResult>(
  input: Buffer,
  resultValidator?: (value: unknown) => value is T,
): ProtocolResponse<T> {
  if (input.length > PROTOCOL_FRAME_BYTES + 1) {
    throw malformedResponse("response exceeds protocol frame limit");
  }
  const newline = input.indexOf(0x0a);
  if (newline < 0 || newline !== input.length - 1) {
    throw malformedResponse(
      newline < 0 ? "missing NDJSON newline" : "extra response frame data",
    );
  }

  let text: string;
  let parsed: unknown;
  try {
    text = utf8Decoder.decode(input.subarray(0, -1));
    parsed = JSON.parse(text) as unknown;
  } catch (error) {
    throw new QueueDiagnosticError(
      malformedResponse("invalid UTF-8 JSON").diagnostic,
      { cause: error },
    );
  }
  if (
    analyzeDuplicateObjectFields(text).first !== undefined ||
    !isRecord(parsed)
  ) {
    throw malformedResponse("expected an unambiguous response object");
  }
  if (parsed.protocolVersion !== PROTOCOL_MAJOR) {
    throw malformedResponse("unexpected response protocolVersion");
  }

  let requestId: string | undefined;
  if (Object.hasOwn(parsed, "requestId")) {
    if (
      typeof parsed.requestId !== "string" ||
      parsed.requestId.length === 0 ||
      Buffer.byteLength(parsed.requestId, "utf8") > REQUEST_ID_BYTES
    ) {
      throw malformedResponse("invalid response requestId");
    }
    requestId = parsed.requestId;
  }

  if (parsed.ok === true) {
    if (resultValidator && !resultValidator(parsed.result)) {
      throw malformedResponse("invalid response result shape");
    }
    return {
      ok: true,
      protocolVersion: PROTOCOL_MAJOR,
      ...(requestId === undefined ? {} : { requestId }),
      result: parsed.result as T,
    };
  }
  if (parsed.ok === false && isQueueDiagnostic(parsed.error)) {
    return {
      ok: false,
      protocolVersion: PROTOCOL_MAJOR,
      ...(requestId === undefined ? {} : { requestId }),
      error: parsed.error,
    };
  }
  throw malformedResponse("invalid response result or error shape");
}

async function requestWithShape<T extends ProtocolSuccessResult>(
  env: NodeJS.ProcessEnv,
  request: object,
  resultValidator?: (value: unknown) => value is T,
): Promise<T> {
  const roots = await locateXdgRoots(env);
  const socketPath = `${roots.runtimeRoot}/${QUEUE_SOCKET_NAME}`;
  const response = await new Promise<ProtocolResponse<T>>((resolve, reject) => {
    const socket = connect(socketPath);
    const chunks: Buffer[] = [];
    let receivedBytes = 0;
    let responseLimitError: QueueDiagnosticError | undefined;
    socket.once("connect", () => {
      socket.end(`${JSON.stringify(request)}\n`);
    });
    socket.on("data", (chunk: Buffer) => {
      if (responseLimitError !== undefined) return;
      if (receivedBytes + chunk.length > PROTOCOL_FRAME_BYTES + 1) {
        responseLimitError = protocolError(
          "PROTOCOL_RESPONSE_TOO_LARGE",
          "Queue daemon response exceeds the 2 MiB frame limit.",
          { maximumBytes: PROTOCOL_FRAME_BYTES },
          "Restart the Queue daemon and retry the command.",
        );
        socket.destroy();
        return;
      }
      chunks.push(chunk);
      receivedBytes += chunk.length;
    });
    socket.once("error", (error: NodeJS.ErrnoException) => {
      reject(
        queueDaemonUnavailableDiagnostic(
          socketPath,
          error,
          "operation" in request && request.operation === "check"
            ? "check"
            : "status",
        ),
      );
    });
    socket.once("close", () => {
      try {
        if (responseLimitError !== undefined) throw responseLimitError;
        resolve(
          parseResponse(Buffer.concat(chunks, receivedBytes), resultValidator),
        );
      } catch (error) {
        reject(error);
      }
    });
  });

  if (!response.ok) {
    throw new QueueDiagnosticError(response.error);
  }
  return response.result;
}

export async function requestQueueStatus(
  env: NodeJS.ProcessEnv,
): Promise<QueueStatus> {
  return requestWithShape<QueueStatus>(
    env,
    { protocolVersion: PROTOCOL_MAJOR, operation: "status" },
    isQueueStatus,
  );
}

export async function requestQueueCheck(
  env: NodeJS.ProcessEnv,
  limit?: number,
  cursor?: string,
): Promise<QueueCheckPage> {
  return requestWithShape<QueueCheckPage>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "check",
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isQueueCheckPage,
  );
}

function isStartupBlockers(value: unknown): value is StartupRemovalBlockers {
  return (
    isRecord(value) &&
    Number.isSafeInteger(value.activeAttemptCount) &&
    (value.activeAttemptCount as number) >= 0 &&
    (value.executionHoldCount === undefined ||
      (Number.isSafeInteger(value.executionHoldCount) &&
        (value.executionHoldCount as number) >= 0)) &&
    (value.blockerCount === undefined ||
      (Number.isSafeInteger(value.blockerCount) &&
        (value.blockerCount as number) >= 0)) &&
    Number.isSafeInteger(value.limit) &&
    (value.limit as number) > 0 &&
    Array.isArray(value.activeAttempts) &&
    (value.executionHolds === undefined ||
      Array.isArray(value.executionHolds)) &&
    (value.blockers === undefined || Array.isArray(value.blockers)) &&
    [
      ...value.activeAttempts,
      ...(value.executionHolds ?? []),
      ...(value.blockers ?? []),
    ].every(
      (blocker) =>
        isRecord(blocker) &&
        typeof blocker.attemptId === "string" &&
        blocker.attemptId.length > 0 &&
        typeof blocker.jobId === "string" &&
        blocker.jobId.length > 0 &&
        (blocker.kind === undefined ||
          blocker.kind === "active_attempt" ||
          blocker.kind === "execution_hold"),
    ) &&
    typeof value.admissionPaused === "boolean" &&
    typeof value.hasMore === "boolean" &&
    (value.nextCursor === undefined ||
      (typeof value.nextCursor === "string" && value.nextCursor.length > 0))
  );
}

export async function requestStartupRemovalPreflight(
  env: NodeJS.ProcessEnv,
  daemonOwnerId: string,
  daemonPid: number,
  limit = DEFAULT_LIST_LIMIT,
  cursor?: string,
): Promise<StartupRemovalBlockers> {
  return requestWithShape<StartupRemovalBlockers>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "startup removal preflight",
      daemonOwnerId,
      daemonPid,
      limit,
      ...(cursor === undefined ? {} : { cursor }),
    },
    isStartupBlockers,
  );
}

export async function requestStartupStopPreflight(
  env: NodeJS.ProcessEnv,
  daemonOwnerId: string,
  daemonPid: number,
  limit = DEFAULT_LIST_LIMIT,
  cursor?: string,
): Promise<StartupRemovalBlockers> {
  return requestWithShape<StartupRemovalBlockers>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "startup stop preflight",
      daemonOwnerId,
      daemonPid,
      limit,
      ...(cursor === undefined ? {} : { cursor }),
    },
    isStartupBlockers,
  );
}

export async function requestStartupStopCancel(
  env: NodeJS.ProcessEnv,
  daemonOwnerId: string,
  daemonPid: number,
): Promise<StartupRemovalCancellation> {
  return requestWithShape<StartupRemovalCancellation>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "startup stop cancel",
      daemonOwnerId,
      daemonPid,
    },
    (value): value is StartupRemovalCancellation =>
      isRecord(value) && value.admissionPaused === false,
  );
}

export async function requestStartupRemovalCancel(
  env: NodeJS.ProcessEnv,
  daemonOwnerId: string,
  daemonPid: number,
): Promise<StartupRemovalCancellation> {
  return requestWithShape<StartupRemovalCancellation>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "startup removal cancel",
      daemonOwnerId,
      daemonPid,
    },
    (value): value is StartupRemovalCancellation =>
      isRecord(value) && value.admissionPaused === false,
  );
}

export async function requestQueueDefinitionApply(
  env: NodeJS.ProcessEnv,
  definition: DefinitionApplyDocument,
  limit?: number,
  cursor?: string,
): Promise<DefinitionApplyResult> {
  return requestWithShape<DefinitionApplyResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition apply",
      definition,
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isDefinitionApplyResult,
  );
}

export async function requestQueueDefinitionEnable(
  env: NodeJS.ProcessEnv,
  definitionId: string,
): Promise<DefinitionEnableResult> {
  return requestWithShape<DefinitionEnableResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition enable",
      definitionId,
    },
    isDefinitionEnableResult,
  );
}

export async function requestQueueDefinitionDisable(
  env: NodeJS.ProcessEnv,
  definitionId: string,
): Promise<DefinitionDisableResult> {
  return requestWithShape<DefinitionDisableResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition disable",
      definitionId,
    },
    (value): value is DefinitionDisableResult =>
      isDefinitionLifecycleResult(value, ["disabled", "archived"]),
  );
}

export async function requestQueueDefinitionArchive(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  limit?: number,
  cursor?: string,
): Promise<DefinitionArchiveResult> {
  return requestWithShape<DefinitionArchiveResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition archive",
      definitionId,
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    (value): value is DefinitionArchiveResult =>
      isDefinitionLifecycleResult(value, ["archived"]),
  );
}

export async function requestQueueDefinitionRestore(
  env: NodeJS.ProcessEnv,
  definitionId: string,
): Promise<DefinitionRestoreResult> {
  return requestWithShape<DefinitionRestoreResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition restore",
      definitionId,
    },
    (value): value is DefinitionRestoreResult =>
      isDefinitionLifecycleResult(value, ["disabled"]),
  );
}

export async function requestQueueDefinitionInspect(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  revision?: number,
): Promise<DefinitionInspectResult> {
  return requestWithShape<DefinitionInspectResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition inspect",
      definitionId,
      ...(revision === undefined ? {} : { revision }),
    },
    isDefinitionInspectResult,
  );
}

export async function requestQueueScheduleApply(
  env: NodeJS.ProcessEnv,
  schedule: ScheduleApplyDocument,
): Promise<ScheduleApplyResult> {
  return requestWithShape<ScheduleApplyResult>(
    env,
    { protocolVersion: PROTOCOL_MAJOR, operation: "schedule apply", schedule },
    isScheduleApplyResult,
  );
}

export async function requestQueueScheduleEnable(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
): Promise<ScheduleEnableResult> {
  return requestWithShape<ScheduleEnableResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule enable",
      scheduleId,
    },
    isScheduleEnableResult,
  );
}

export async function requestQueueScheduleDisable(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
): Promise<ScheduleDisableResult> {
  return requestWithShape<ScheduleDisableResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule disable",
      scheduleId,
    },
    (value): value is ScheduleDisableResult =>
      isScheduleLifecycleResult(value, ["disabled", "completed", "archived"]),
  );
}

export async function requestQueueScheduleArchive(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
): Promise<ScheduleArchiveResult> {
  return requestWithShape<ScheduleArchiveResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule archive",
      scheduleId,
    },
    (value): value is ScheduleArchiveResult =>
      isScheduleLifecycleResult(value, ["archived"]),
  );
}

export async function requestQueueScheduleRestore(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
): Promise<ScheduleRestoreResult> {
  return requestWithShape<ScheduleRestoreResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule restore",
      scheduleId,
    },
    (value): value is ScheduleRestoreResult =>
      isScheduleLifecycleResult(value, ["disabled"]),
  );
}

export async function requestQueueScheduleInspect(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
  revision?: number,
): Promise<ScheduleInspectResult> {
  return requestWithShape<ScheduleInspectResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule inspect",
      scheduleId,
      ...(revision === undefined ? {} : { revision }),
    },
    isScheduleInspectResult,
  );
}

export async function requestQueueScheduleList(
  env: NodeJS.ProcessEnv,
  limit?: number,
  cursor?: string,
  status?: string,
  label?: string,
): Promise<ScheduleListResponse> {
  return requestWithShape<ScheduleListResponse>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule list",
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
      ...(status === undefined ? {} : { status }),
      ...(label === undefined ? {} : { label }),
    },
    isScheduleListResponse,
  );
}

export async function requestQueueScheduleRevisions(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
  limit?: number,
  cursor?: string,
): Promise<ScheduleRevisionsResponse> {
  return requestWithShape<ScheduleRevisionsResponse>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule revisions",
      scheduleId,
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isScheduleRevisionsResponse,
  );
}

export async function requestQueueScheduleExport(
  env: NodeJS.ProcessEnv,
  scheduleId: string,
  revision?: number,
): Promise<ScheduleApplyExport> {
  return requestWithShape<ScheduleApplyExport>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "schedule export",
      scheduleId,
      ...(revision === undefined ? {} : { revision }),
    },
    isScheduleApplyExport,
  );
}

export async function requestQueueJobList(
  env: NodeJS.ProcessEnv,
  limit?: number,
  cursor?: string,
  state?: string,
  concurrencyKey?: string,
  label?: string,
): Promise<JobListResponse> {
  return requestWithShape<JobListResponse>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "job list",
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
      ...(state === undefined ? {} : { state }),
      ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
      ...(label === undefined ? {} : { label }),
    },
    isJobListResponse,
  );
}

export async function requestQueueJobInspect(
  env: NodeJS.ProcessEnv,
  jobId: string,
): Promise<JobInspection> {
  return requestWithShape<JobInspection>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "job inspect",
      jobId,
    },
    isJobInspection,
  );
}

export async function requestQueueJobCancel(
  env: NodeJS.ProcessEnv,
  jobId: string,
): Promise<CancellationRequestResult> {
  return requestWithShape<CancellationRequestResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "job cancel",
      jobId,
    },
    isCancellationRequestResult,
  );
}

export async function requestQueueJobRetry(
  env: NodeJS.ProcessEnv,
  jobId: string,
  recoveryKey: string,
  acknowledgeDuplicateEffects = false,
): Promise<ManualRetryResult> {
  return requestWithShape<ManualRetryResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "job retry",
      jobId,
      recoveryKey,
      ...(acknowledgeDuplicateEffects
        ? { acknowledgeDuplicateEffects: true }
        : {}),
    },
    isManualRetryResult,
  );
}

export async function requestQueueExecutionHoldRelease(
  env: NodeJS.ProcessEnv,
  jobId: string,
  acknowledgeDuplicateEffects = true,
): Promise<ExecutionHoldReleaseResult> {
  return requestWithShape<ExecutionHoldReleaseResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "job execution-hold release",
      jobId,
      ...(acknowledgeDuplicateEffects
        ? { acknowledgeDuplicateEffects: true }
        : {}),
    },
    isExecutionHoldReleaseResult,
  );
}

export async function requestQueueOutputRead(
  env: NodeJS.ProcessEnv,
  artifactId: string,
  cursor = 0,
): Promise<OutputReadResult> {
  return requestWithShape<OutputReadResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "output read",
      artifactId,
      cursor,
    },
    isOutputReadResult,
  );
}

export async function requestQueueDefinitionList(
  env: NodeJS.ProcessEnv,
  limit?: number,
  cursor?: string,
): Promise<DefinitionListResponse> {
  return requestWithShape<DefinitionListResponse>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition list",
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isDefinitionListResponse,
  );
}

export async function requestQueueDefinitionRevisions(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  limit?: number,
  cursor?: string,
): Promise<DefinitionRevisionsResponse> {
  return requestWithShape<DefinitionRevisionsResponse>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition revisions",
      definitionId,
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isDefinitionRevisionsResponse,
  );
}

export async function requestQueueDefinitionScheduleReferences(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  revision?: number,
  limit?: number,
  cursor?: string,
): Promise<DefinitionScheduleReferencesResponse> {
  return requestWithShape<DefinitionScheduleReferencesResponse>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition schedule references",
      definitionId,
      ...(revision === undefined ? {} : { revision }),
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isDefinitionScheduleReferencesResponse,
  );
}

export async function requestQueueDefinitionReadiness(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  revision?: number,
  limit?: number,
  cursor?: string,
): Promise<DefinitionReadinessPage> {
  return requestWithShape<DefinitionReadinessPage>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition readiness",
      definitionId,
      ...(revision === undefined ? {} : { revision }),
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isDefinitionReadinessPage,
  );
}

export async function requestQueueTrigger(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  idempotencyKey: string,
  input: unknown,
  limit?: number,
  cursor?: string,
  label?: string,
): Promise<DurableJob> {
  return requestWithShape<DurableJob>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "trigger",
      definitionId,
      idempotencyKey,
      input,
      ...(label === undefined ? {} : { label }),
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isDurableJob,
  );
}

export async function requestQueueEventCatchUp(
  env: NodeJS.ProcessEnv,
  limit?: number,
  cursor?: string,
): Promise<QueueEventCatchUpResponse> {
  return requestWithShape<QueueEventCatchUpResponse>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "event catch-up",
      ...(limit === undefined ? {} : { limit }),
      ...(cursor === undefined ? {} : { cursor }),
    },
    isEventCatchUpResponse,
  );
}

export async function openQueueEventWatch(
  env: NodeJS.ProcessEnv,
  cursor?: string,
): Promise<QueueEventWatchConnection> {
  const roots = await locateXdgRoots(env);
  const socketPath = `${roots.runtimeRoot}/${QUEUE_SOCKET_NAME}`;
  return await new Promise<QueueEventWatchConnection>((resolve, reject) => {
    const socket = connect(socketPath);
    let settled = false;
    let closed = false;
    let userClosed = false;
    const frameAccumulator = new ProtocolFrameAccumulator();
    let terminalError: QueueDiagnosticError | undefined;
    const queuedFrames: QueueEventWatchFrame[] = [];
    const waiters: Array<{
      readonly resolve: (frame: QueueEventWatchFrame) => void;
      readonly reject: (error: unknown) => void;
    }> = [];

    const rejectWaiters = (error: QueueDiagnosticError): void => {
      while (waiters.length > 0) {
        waiters.shift()?.reject(error);
      }
    };

    const fail = (error: QueueDiagnosticError): void => {
      if (terminalError !== undefined) return;
      terminalError = error;
      rejectWaiters(error);
      socket.destroy();
    };

    const connection: QueueEventWatchConnection = {
      nextFrame(): Promise<QueueEventWatchFrame> {
        const frame = queuedFrames.shift();
        if (frame !== undefined) return Promise.resolve(frame);
        if (terminalError !== undefined) return Promise.reject(terminalError);
        return new Promise<QueueEventWatchFrame>(
          (resolveFrame, rejectFrame) => {
            waiters.push({ resolve: resolveFrame, reject: rejectFrame });
          },
        );
      },
      acknowledge(cursorText): Promise<void> {
        if (terminalError !== undefined) return Promise.reject(terminalError);
        if (closed || socket.destroyed) {
          return Promise.reject(watchClosedDiagnostic());
        }
        const line = `${JSON.stringify({ type: "ack", cursor: cursorText })}\n`;
        if (Buffer.byteLength(line, "utf8") > PROTOCOL_FRAME_BYTES + 1) {
          return Promise.reject(
            watchAckInvalid(
              {
                path: "/cursor",
                reason: "acknowledgement exceeds frame limit",
              },
              "Shorten the acknowledgement cursor frame below 2 MiB, or reconnect watch using the last confirmed cursor.",
            ),
          );
        }
        return new Promise<void>((resolveWrite) => {
          socket.write(line, () => resolveWrite());
        });
      },
      close(): Promise<void> {
        userClosed = true;
        if (closed || socket.destroyed) {
          return Promise.resolve();
        }
        return new Promise<void>((resolveClose) => {
          socket.once("close", () => resolveClose());
          socket.end();
        });
      },
    };

    socket.once("connect", () => {
      const line = `${JSON.stringify({
        protocolVersion: PROTOCOL_MAJOR,
        operation: "watch",
        ...(cursor === undefined ? {} : { cursor }),
      })}\n`;
      socket.write(line, () => {
        if (!settled) {
          settled = true;
          resolve(connection);
        }
      });
    });

    socket.on("data", (chunk: Buffer) => {
      if (terminalError !== undefined) return;
      const appendResult = frameAccumulator.append(chunk, (frame) => {
        try {
          const parsed = parseWatchFrame(frame);
          const waiter = waiters.shift();
          if (waiter !== undefined) {
            waiter.resolve(parsed);
          } else {
            queuedFrames.push(parsed);
          }
          return true;
        } catch (error) {
          fail(
            isQueueDiagnosticError(error)
              ? error
              : new QueueDiagnosticError(ordinaryUnexpectedError()),
          );
          return false;
        }
      });
      if (appendResult === "frame_too_large") {
        fail(
          protocolError(
            "PROTOCOL_RESPONSE_TOO_LARGE",
            "Queue watch frame exceeds the protocol frame limit.",
            { maximumBytes: PROTOCOL_FRAME_BYTES },
            "Reconnect watch after reducing the emitted Queue-event detail.",
          ),
        );
      }
    });

    socket.once("error", (error: NodeJS.ErrnoException) => {
      const diagnostic = queueDaemonUnavailableDiagnostic(socketPath, error);
      if (!settled) {
        settled = true;
        reject(diagnostic);
        return;
      }
      fail(diagnostic);
    });

    socket.once("close", () => {
      closed = true;
      if (!settled) {
        settled = true;
        reject(terminalError ?? watchClosedDiagnostic());
        return;
      }
      if (terminalError !== undefined || userClosed) return;
      terminalError = watchClosedDiagnostic();
      rejectWaiters(terminalError);
    });
  });
}

export async function requestQueueDefinitionExport(
  env: NodeJS.ProcessEnv,
  definitionId: string,
  revision?: number,
): Promise<DefinitionApplyExport> {
  return requestWithShape<DefinitionApplyExport>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition export",
      definitionId,
      ...(revision === undefined ? {} : { revision }),
    },
    isDefinitionApplyExport,
  );
}
