import { connect, createServer, type Server } from "node:net";
import { TextDecoder } from "node:util";
import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import { locateXdgRoots } from "./host-config.js";
import {
  buildDefinitionReadinessPage,
  pageDiagnosticFindingLimit,
  type DefinitionReadinessPage,
} from "./definition-readiness.js";
import {
  parseDefinitionApplyPayload,
  type DefinitionApplyDocument,
} from "./definition.js";
import type {
  DefinitionApplyExport,
  DefinitionApplyResult,
  DefinitionArchiveResult,
  DefinitionDisableResult,
  DefinitionEnableResult,
  DefinitionInspectResult,
  DefinitionListPage,
  DefinitionRevisionListPage,
  DefinitionListCursor,
  DefinitionRevisionsCursor,
  DefinitionRestoreResult,
  QueueState,
  QueueEvent,
  QueueEventCatchUpBatch,
  QueueEventCursor,
} from "./definition-store.js";
import {
  buildTriggerValidationPage,
  isWellFormedUnicode,
  pageTriggerDiagnosticFindingLimit,
  type DurableJob,
  type TriggerValidationPage,
} from "./trigger.js";

export const PROTOCOL_MAJOR = 1 as const;
export const PROTOCOL_FRAME_BYTES = 2 * 1024 * 1024;
export const QUEUE_SOCKET_NAME = "queue.sock";

const DEFAULT_LIST_LIMIT = 50;
const MAX_LIST_LIMIT = 200;

export interface QueueStatus {
  readonly queue: {
    readonly state: "ready";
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
  readonly hostConfiguration: {
    readonly version: number;
    readonly loadedAt: string;
    readonly file: string;
  };
  readonly socket: {
    readonly path: string;
    readonly mode: "0600";
  };
}

interface ProtocolStatusRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "status";
}

interface ProtocolDefinitionApplyRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition apply";
  readonly definition: DefinitionApplyDocument;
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
}

interface ProtocolDefinitionRestoreRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "definition restore";
  readonly definitionId: string;
}

interface ProtocolTriggerRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "trigger";
  readonly definitionId: string;
  readonly idempotencyKey: string;
  readonly input: unknown;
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

type ProtocolRequest =
  | ProtocolStatusRequest
  | ProtocolDefinitionApplyRequest
  | ProtocolDefinitionInspectRequest
  | ProtocolDefinitionListRequest
  | ProtocolDefinitionRevisionsRequest
  | ProtocolDefinitionReadinessRequest
  | ProtocolDefinitionEnableRequest
  | ProtocolDefinitionDisableRequest
  | ProtocolDefinitionArchiveRequest
  | ProtocolDefinitionRestoreRequest
  | ProtocolDefinitionExportRequest
  | ProtocolTriggerRequest
  | ProtocolEventCatchUpRequest;

interface DefinitionListResponse {
  readonly definitions: DefinitionListPage["definitions"];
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

export interface QueueEventCatchUpResponse {
  readonly events: readonly QueueEvent[];
  readonly availableFromSequence: number;
  readonly availableThroughSequence: number;
  readonly hasMore: boolean;
  readonly nextCursor: string;
  readonly nextAction: string;
}

type ProtocolSuccessResult =
  | QueueStatus
  | DefinitionApplyResult
  | DefinitionEnableResult
  | DefinitionDisableResult
  | DefinitionArchiveResult
  | DefinitionRestoreResult
  | DefinitionInspectResult
  | DefinitionListResponse
  | DefinitionRevisionsResponse
  | DefinitionReadinessPage
  | DefinitionApplyExport
  | DurableJob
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

interface TriggerValidationCursorPayload {
  readonly schema: 1;
  readonly operation: "trigger validation";
  readonly definitionId: string;
  readonly idempotencyKeyHash: string;
  readonly inputHash: string;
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

interface EventCatchUpCursorPayload {
  readonly schema: 1;
  readonly operation: "event catch-up";
  readonly limit: number;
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

function encodeEventCatchUpCursor(payload: EventCatchUpCursorPayload): string {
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

function parseApplyRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
): ProtocolDefinitionApplyRequest {
  strictUnknownRootFields(
    parsed,
    ["protocolVersion", "requestId", "operation", "definition"],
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
  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "definition apply",
    definition,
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
    cursor.limit !== limit
  ) {
    throw requestError(
      protocolError(
        "PROTOCOL_CURSOR_MISMATCH",
        "Queue cursor does not match the current Trigger validation query.",
        { path: "/cursor" },
        "Repeat the exact Definition, Idempotency key, Trigger input, and limit that produced this cursor.",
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
    definitionRevision: cursor.definitionRevision as number,
    limit,
    offset: cursor.offset as number,
    fingerprint: cursor.fingerprint,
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
    limit,
    ...(canonicalCursor === undefined ? {} : { cursor: canonicalCursor }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function parseLifecycleRequest(
  parsed: Record<string, unknown>,
  requestId: string | undefined,
  operation: "definition disable" | "definition archive" | "definition restore",
):
  | ProtocolDefinitionDisableRequest
  | ProtocolDefinitionArchiveRequest
  | ProtocolDefinitionRestoreRequest {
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

  if (parsed.operation === "status") {
    return parseStatusRequest(parsed, requestId);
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
  if (parsed.operation === "definition enable") {
    return parseEnableRequest(parsed, requestId);
  }
  if (
    parsed.operation === "definition disable" ||
    parsed.operation === "definition archive" ||
    parsed.operation === "definition restore"
  ) {
    return parseLifecycleRequest(parsed, requestId, parsed.operation);
  }
  if (parsed.operation === "definition export") {
    return parseExportRequest(parsed, requestId);
  }
  if (parsed.operation === "trigger") {
    return parseTriggerRequest(parsed, requestId);
  }
  if (parsed.operation === "event catch-up") {
    return parseEventCatchUpRequest(parsed, requestId);
  }

  throw requestError(
    protocolError(
      "PROTOCOL_OPERATION_UNSUPPORTED",
      "Queue-protocol operation is unsupported.",
      {
        operation: parsed.operation,
        supportedOperation:
          "status | definition apply | definition inspect | definition list | definition revisions | definition readiness | definition enable | definition disable | definition archive | definition restore | definition export | trigger | event catch-up",
      },
      "Set 'operation' to one of: status | definition apply | definition inspect | definition list | definition revisions | definition readiness | definition enable | definition disable | definition archive | definition restore | definition export | trigger | event catch-up.",
    ),
    requestId,
  );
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

function triggerValidationContinuationAction(
  limit: number,
  nextCursor: string | undefined,
): string {
  if (nextCursor === undefined) {
    return "No further Trigger validation page is available; this result is complete.";
  }
  return `Repeat the same Trigger request with unchanged definitionId, idempotencyKey, and input, setting limit=${limit} and cursor=${JSON.stringify(nextCursor)} to fetch the next validation page.`;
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

export function createQueueProtocolServer(
  status: QueueStatus,
  definitionState: QueueState,
): Server {
  return createServer({ allowHalfOpen: true }, (socket) => {
    const chunks: Buffer[] = [];
    let frameBytes = 0;
    let terminated = false;
    let responded = false;

    socket.on("error", () => socket.destroy());

    const respond = (response: ProtocolResponse): void => {
      if (responded) return;
      responded = true;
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
              "Request a smaller page or reduce the Definition document before retrying.",
          },
        } satisfies ErrorResponse);
      }
      socket.end(line, () => socket.destroy());
    };
    const reject = (diagnostic: QueueDiagnostic, requestId?: string): void => {
      respond({
        ok: false,
        protocolVersion: PROTOCOL_MAJOR,
        ...(requestId === undefined ? {} : { requestId }),
        error: diagnostic,
      });
    };
    const rejectError = (
      error: QueueDiagnosticError,
      requestId?: string,
    ): void => {
      reject(error.diagnostic, requestId);
    };

    socket.on("data", (chunk: Buffer) => {
      if (responded) return;
      if (terminated) {
        rejectError(
          protocolError(
            "PROTOCOL_EXTRA_REQUEST",
            "Ordinary Queue-protocol connection contains data after its request frame.",
            { reason: "extra data after first NDJSON frame" },
            "Open a new connection for each ordinary Queue-protocol request.",
          ),
          availableRequestIdentity(Buffer.concat(chunks, frameBytes)),
        );
        return;
      }

      const newline = chunk.indexOf(0x0a);
      const framePart = newline < 0 ? chunk : chunk.subarray(0, newline);
      if (frameBytes + framePart.length > PROTOCOL_FRAME_BYTES) {
        rejectError(
          protocolError(
            "PROTOCOL_FRAME_TOO_LARGE",
            "Queue-protocol request exceeds the 2 MiB frame limit.",
            { maximumBytes: PROTOCOL_FRAME_BYTES },
            "Reduce the request to at most 2 MiB and send it on a new connection.",
          ),
        );
        return;
      }
      chunks.push(framePart);
      frameBytes += framePart.length;

      if (newline >= 0) {
        terminated = true;
        if (newline !== chunk.length - 1) {
          rejectError(
            protocolError(
              "PROTOCOL_EXTRA_REQUEST",
              "Ordinary Queue-protocol connection contains data after its request frame.",
              { reason: "extra data after first NDJSON frame" },
              "Open a new connection for each ordinary Queue-protocol request.",
            ),
            availableRequestIdentity(Buffer.concat(chunks, frameBytes)),
          );
        }
      }
    });

    socket.once("end", () => {
      if (responded) return;
      if (!terminated) {
        rejectError(
          protocolError(
            "PROTOCOL_FRAME_MALFORMED",
            "Queue-protocol request is not one newline-terminated frame.",
            { reason: "missing NDJSON newline" },
            "Send one JSON request object followed by a newline, then close the request side of the connection.",
          ),
          availableRequestIdentity(Buffer.concat(chunks, frameBytes)),
        );
        return;
      }

      const frame = Buffer.concat(chunks, frameBytes);
      const requestIdentity = availableRequestIdentity(frame);
      try {
        const request = parseRequest(frame);
        let result: ProtocolSuccessResult | undefined;

        if (request.operation === "status") {
          result = status;
        } else if (request.operation === "definition apply") {
          result = definitionState.applyDefinition(request.definition);
        } else if (request.operation === "definition enable") {
          result = definitionState.enableDefinition(request.definitionId);
        } else if (request.operation === "definition disable") {
          result = definitionState.disableDefinition(request.definitionId);
        } else if (request.operation === "definition archive") {
          result = definitionState.archiveDefinition(request.definitionId);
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
          const nextCursor =
            page.hasMore && page.nextAfterDefinitionId !== undefined
              ? encodeDefinitionListCursor({
                  schema: 1,
                  operation: "definition list",
                  limit,
                  afterDefinitionId: page.nextAfterDefinitionId,
                })
              : undefined;
          result = {
            definitions: page.definitions,
            hasMore: page.hasMore,
            ...(nextCursor === undefined ? {} : { nextCursor }),
            nextAction: listContinuationAction(
              "definition list",
              limit,
              nextCursor,
            ),
          } as DefinitionListResponse;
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
              : (decodeCursor(
                  request.cursor,
                ) as DefinitionReadinessCursorPayload);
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
        } else {
          const cursorPayload =
            request.cursor === undefined
              ? undefined
              : (decodeCursor(
                  request.cursor,
                ) as TriggerValidationCursorPayload);
          const admission = definitionState.triggerJob(
            request.definitionId,
            request.idempotencyKey,
            request.input,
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
            nextAction:
              "Contact support with the request payload and operation.",
          });
        }

        respond({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          result,
        });
      } catch (error) {
        if (error instanceof ProtocolRequestError) {
          reject(error.diagnostic, error.requestId ?? requestIdentity);
        } else {
          reject(
            isQueueDiagnosticError(error)
              ? error.diagnostic
              : {
                  code: "OMQUEUE_INTERNAL_ERROR",
                  message: "OMQueue encountered an unexpected protocol error.",
                  evidence: {},
                  nextAction: "Close the connection and retry the request.",
                },
            requestIdentity,
          );
        }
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

function isQueueStatus(value: unknown): value is QueueStatus {
  if (!isRecord(value)) return false;
  const queue = value.queue;
  const protocol = value.protocol;
  const daemon = value.daemon;
  const hostConfiguration = value.hostConfiguration;
  const socket = value.socket;
  return (
    isRecord(queue) &&
    queue.state === "ready" &&
    isRecord(protocol) &&
    protocol.major === PROTOCOL_MAJOR &&
    isRecord(daemon) &&
    typeof daemon.version === "string" &&
    daemon.version.length > 0 &&
    typeof daemon.ownerId === "string" &&
    daemon.ownerId.length > 0 &&
    Number.isSafeInteger(daemon.pid) &&
    (daemon.pid as number) > 0 &&
    isExactUtcInstant(daemon.startedAt) &&
    typeof daemon.processStartEvidence === "string" &&
    daemon.processStartEvidence.length > 0 &&
    isRecord(hostConfiguration) &&
    Number.isSafeInteger(hostConfiguration.version) &&
    (hostConfiguration.version as number) > 0 &&
    isExactUtcInstant(hostConfiguration.loadedAt) &&
    typeof hostConfiguration.file === "string" &&
    hostConfiguration.file.length > 0 &&
    isRecord(socket) &&
    typeof socket.path === "string" &&
    socket.path.length > 0 &&
    socket.mode === "0600"
  );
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
    isExactUtcInstant(value.updatedAt)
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

function isDurableJob(value: unknown): value is DurableJob {
  if (
    !isRecord(value) ||
    typeof value.jobId !== "string" ||
    value.jobId.length === 0 ||
    typeof value.definitionId !== "string" ||
    value.definitionId.length === 0 ||
    !isPositiveSafeInteger(value.definitionRevision) ||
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
  return true;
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
      isTriggerValidationPage(value.validation))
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
        new QueueDiagnosticError(
          {
            code: "QUEUE_DAEMON_UNAVAILABLE",
            message: "Queue daemon is unavailable.",
            evidence: {
              socketPath,
              errorCode: error.code ?? "UNKNOWN",
            },
            nextAction:
              "Start the Queue with 'omqueue daemon run', then retry 'omqueue status'.",
          },
          { cause: error },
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

export async function requestQueueDefinitionApply(
  env: NodeJS.ProcessEnv,
  definition: DefinitionApplyDocument,
): Promise<DefinitionApplyResult> {
  return requestWithShape<DefinitionApplyResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition apply",
      definition,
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
): Promise<DefinitionArchiveResult> {
  return requestWithShape<DefinitionArchiveResult>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "definition archive",
      definitionId,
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
): Promise<DurableJob> {
  return requestWithShape<DurableJob>(
    env,
    {
      protocolVersion: PROTOCOL_MAJOR,
      operation: "trigger",
      definitionId,
      idempotencyKey,
      input,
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
