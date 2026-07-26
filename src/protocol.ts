import { connect, createServer, type Server } from "node:net";
import { TextDecoder } from "node:util";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import { locateXdgRoots } from "./host-config.js";

export const PROTOCOL_MAJOR = 1 as const;
export const PROTOCOL_FRAME_BYTES = 2 * 1024 * 1024;
export const QUEUE_SOCKET_NAME = "queue.sock";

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

interface ProtocolRequest {
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly operation: "status";
}

interface SuccessResponse {
  readonly ok: true;
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly result: QueueStatus;
}

interface ErrorResponse {
  readonly ok: false;
  readonly protocolVersion: typeof PROTOCOL_MAJOR;
  readonly requestId?: string;
  readonly error: QueueDiagnostic;
}

type ProtocolResponse = SuccessResponse | ErrorResponse;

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

  const allowedFields = ["protocolVersion", "requestId", "operation"];
  const unknownField = Object.keys(parsed).find(
    (field) => !allowedFields.includes(field),
  );
  if (unknownField !== undefined) {
    const unknownFieldIsBounded =
      Buffer.byteLength(unknownField, "utf8") <= REQUEST_NAME_BYTES;
    throw requestError(
      protocolError(
        "PROTOCOL_REQUEST_INVALID",
        "Queue-protocol request contains an unknown field.",
        {
          path: unknownFieldIsBounded ? `/${unknownField}` : "/",
          reason: unknownFieldIsBounded
            ? "unknown field"
            : "unknown field name exceeds diagnostic limit",
        },
        unknownFieldIsBounded
          ? `Remove unknown field '/${unknownField}', then retry.`
          : "Remove the unrecognized root field, shorten field names, then retry.",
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
  if (parsed.operation !== "status") {
    throw requestError(
      protocolError(
        "PROTOCOL_OPERATION_UNSUPPORTED",
        "Queue-protocol operation is unsupported.",
        { operation: parsed.operation, supportedOperation: "status" },
        "Set 'operation' to 'status', then retry on a new connection.",
      ),
      requestId,
    );
  }

  return {
    protocolVersion: PROTOCOL_MAJOR,
    operation: "status",
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function responseLine(response: ProtocolResponse): string {
  return `${JSON.stringify(response)}\n`;
}

export function createQueueProtocolServer(status: QueueStatus): Server {
  return createServer({ allowHalfOpen: true }, (socket) => {
    const chunks: Buffer[] = [];
    let frameBytes = 0;
    let terminated = false;
    let responded = false;

    socket.on("error", () => socket.destroy());

    const respond = (response: ProtocolResponse): void => {
      if (responded) return;
      responded = true;
      socket.end(responseLine(response), () => socket.destroy());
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

      try {
        const request = parseRequest(Buffer.concat(chunks, frameBytes));
        respond({
          ok: true,
          protocolVersion: PROTOCOL_MAJOR,
          ...(request.requestId === undefined
            ? {}
            : { requestId: request.requestId }),
          result: status,
        });
      } catch (error) {
        if (error instanceof ProtocolRequestError) {
          reject(error.diagnostic, error.requestId);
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
    value.nextAction.length > 0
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

function parseResponse(input: Buffer): ProtocolResponse {
  if (input.length > PROTOCOL_FRAME_BYTES + 1) {
    throw protocolError(
      "PROTOCOL_RESPONSE_TOO_LARGE",
      "Queue daemon response exceeds the 2 MiB frame limit.",
      { maximumBytes: PROTOCOL_FRAME_BYTES },
      "Restart the Queue daemon and retry the command.",
    );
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

  if (parsed.ok === true && isQueueStatus(parsed.result)) {
    return {
      ok: true,
      protocolVersion: PROTOCOL_MAJOR,
      ...(requestId === undefined ? {} : { requestId }),
      result: parsed.result,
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

export async function requestQueueStatus(
  env: NodeJS.ProcessEnv,
): Promise<QueueStatus> {
  const roots = await locateXdgRoots(env);
  const socketPath = `${roots.runtimeRoot}/${QUEUE_SOCKET_NAME}`;
  const response = await new Promise<ProtocolResponse>((resolve, reject) => {
    const socket = connect(socketPath);
    const chunks: Buffer[] = [];
    let receivedBytes = 0;
    let responseLimitError: QueueDiagnosticError | undefined;
    socket.once("connect", () => {
      socket.end(
        `${JSON.stringify({ protocolVersion: PROTOCOL_MAJOR, operation: "status" })}\n`,
      );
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
        resolve(parseResponse(Buffer.concat(chunks, receivedBytes)));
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
