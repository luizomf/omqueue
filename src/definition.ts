import { createHash } from "node:crypto";
import { TextDecoder } from "node:util";
import { Ajv2020, type AnySchema } from "ajv/dist/2020.js";
import { QueueDiagnosticError } from "./diagnostic.js";

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const JSON_SCHEMA_DRAFT_2020_12 =
  "https://json-schema.org/draft/2020-12/schema";

export interface DefinitionCommand {
  readonly executable: string;
  readonly arguments: readonly string[];
  readonly workingDirectory: string;
}

export interface DefinitionResourceLimits {
  readonly triggerInputBytes: number;
  readonly attemptOutputBytes: number;
  readonly resultArtifactBytes: number;
}

export interface DefinitionRetryPolicy {
  readonly maxAttempts: number;
}

export interface DefinitionApplyPayload {
  readonly command: DefinitionCommand;
  readonly triggerInputSchema: unknown;
  readonly resourceLimits: DefinitionResourceLimits;
  readonly retryPolicy: DefinitionRetryPolicy;
  readonly executionTimeoutMs?: number;
  readonly concurrencyKey?: string;
}

export interface DefinitionApplyDocument extends DefinitionApplyPayload {
  readonly definitionId?: string;
  readonly baseRevision?: number;
}

export interface DefinitionRevisionSnapshot extends DefinitionApplyPayload {
  readonly revision: number;
  readonly createdAt: string;
}

function invalid(
  path: string,
  reason: string,
  nextAction: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "DEFINITION_APPLY_INVALID",
    message: "Definition apply document is invalid.",
    evidence: { path, reason },
    nextAction,
  });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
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
          throw invalid(
            "/",
            `duplicate object field '${key}'`,
            `Keep exactly one '${key}' field in that object, then apply the document again.`,
          );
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

function parseJsonText(input: Uint8Array | string): unknown {
  let text: string;
  let parsed: unknown;
  try {
    text =
      typeof input === "string"
        ? input
        : utf8Decoder.decode(input, { stream: false });
    parsed = JSON.parse(text) as unknown;
  } catch (error) {
    throw invalid(
      "/",
      "document is not valid UTF-8 JSON",
      "Send one UTF-8 JSON apply document.",
    );
  }
  assertUniqueObjectFields(text);
  return parsed;
}

function strictObject(
  value: unknown,
  path: string,
  allowedFields: readonly string[],
): Record<string, unknown> {
  if (!isRecord(value)) {
    throw invalid(
      path,
      "expected an object",
      `Set '${path}' to an object with fields: ${allowedFields.join(", ")}.`,
    );
  }

  for (const field of Object.keys(value)) {
    if (!allowedFields.includes(field)) {
      throw invalid(
        path === "/" ? `/${field}` : `${path}/${field}`,
        "unknown field",
        `Remove unknown field '${path === "/" ? `/${field}` : `${path}/${field}`}`,
      );
    }
  }

  return value;
}

function positiveSafeInteger(value: unknown, path: string): number {
  if (!Number.isSafeInteger(value) || (value as number) <= 0) {
    throw invalid(
      path,
      "expected a positive safe integer",
      `Set '${path}' to a positive safe integer no greater than ${Number.MAX_SAFE_INTEGER}.`,
    );
  }
  return value as number;
}

function nonEmptyString(value: unknown, path: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw invalid(
      path,
      "expected a non-empty string",
      `Set '${path}' to a non-empty string.`,
    );
  }
  if (value.includes("\0")) {
    throw invalid(
      path,
      "string contains a null byte",
      `Remove the null byte from '${path}'.`,
    );
  }
  return value;
}

function parseDefinitionCommand(
  value: unknown,
  path: string,
): DefinitionCommand {
  const command = strictObject(value, path, [
    "executable",
    "arguments",
    "workingDirectory",
  ]);

  const executable = nonEmptyString(command.executable, `${path}/executable`);
  if (!Array.isArray(command.arguments)) {
    throw invalid(
      `${path}/arguments`,
      "expected an argument vector array",
      `Set '${path}/arguments' to an array of UTF-8 strings.`,
    );
  }

  for (let index = 0; index < command.arguments.length; index += 1) {
    const argument = command.arguments[index];
    if (typeof argument !== "string" || argument.includes("\0")) {
      throw invalid(
        `${path}/arguments/${index}`,
        typeof argument === "string"
          ? "argument contains a null byte"
          : "expected a UTF-8 string",
        `Set '${path}/arguments/${index}' to a string argument without null bytes.`,
      );
    }
  }

  const workingDirectory = nonEmptyString(
    command.workingDirectory,
    `${path}/workingDirectory`,
  );

  return {
    executable,
    arguments: command.arguments,
    workingDirectory,
  } as const;
}

function validateSelfContainedJsonSchema(value: unknown, path: string): void {
  if (value !== true && value !== false && !isRecord(value)) {
    throw invalid(
      path,
      "expected a JSON Schema object or boolean",
      `Set '${path}' to a valid JSON Schema Draft 2020-12 document.`,
    );
  }

  if (isRecord(value) && value.$schema !== JSON_SCHEMA_DRAFT_2020_12) {
    throw invalid(
      `${path}/$schema`,
      value.$schema === undefined
        ? "missing Draft 2020-12 schema identifier"
        : "expected Draft 2020-12 schema identifier",
      `Set '${path}/$schema' to '${JSON_SCHEMA_DRAFT_2020_12}'.`,
    );
  }

  const inspectSchema = (schema: unknown, schemaPath: string): void => {
    if (schema === true || schema === false || !isRecord(schema)) return;

    if (
      Object.hasOwn(schema, "$schema") &&
      schema.$schema !== JSON_SCHEMA_DRAFT_2020_12
    ) {
      throw invalid(
        `${schemaPath}/$schema`,
        "expected Draft 2020-12 schema identifier",
        `Set '${schemaPath}/$schema' to '${JSON_SCHEMA_DRAFT_2020_12}'.`,
      );
    }
    for (const field of ["$ref", "$dynamicRef"] as const) {
      const reference = schema[field];
      if (
        reference !== undefined &&
        (typeof reference !== "string" || !reference.startsWith("#"))
      ) {
        throw invalid(
          `${schemaPath}/${field}`,
          "expected an internal JSON Schema reference",
          `Set '${schemaPath}/${field}' to an internal JSON Schema reference beginning with '#'.`,
        );
      }
    }
    const singleSchemaFields = [
      "additionalProperties",
      "contains",
      "contentSchema",
      "else",
      "if",
      "items",
      "not",
      "propertyNames",
      "then",
      "unevaluatedItems",
      "unevaluatedProperties",
    ] as const;
    for (const field of singleSchemaFields) {
      if (Object.hasOwn(schema, field)) {
        inspectSchema(schema[field], `${schemaPath}/${field}`);
      }
    }

    const schemaArrayFields = [
      "allOf",
      "anyOf",
      "oneOf",
      "prefixItems",
    ] as const;
    for (const field of schemaArrayFields) {
      const entries = schema[field];
      if (!Array.isArray(entries)) continue;
      entries.forEach((entry, index) =>
        inspectSchema(entry, `${schemaPath}/${field}/${index}`),
      );
    }

    const schemaMapFields = [
      "$defs",
      "dependentSchemas",
      "patternProperties",
      "properties",
    ] as const;
    for (const field of schemaMapFields) {
      const entries = schema[field];
      if (!isRecord(entries)) continue;
      for (const [name, entry] of Object.entries(entries)) {
        inspectSchema(entry, `${schemaPath}/${field}/${name}`);
      }
    }
  };

  inspectSchema(value, path);
  try {
    const compiler = new Ajv2020({
      allErrors: true,
      strict: false,
      validateFormats: false,
    });
    compiler.compile(value as AnySchema);
  } catch (error) {
    const reason =
      error instanceof Error
        ? error.message.slice(0, 512)
        : "schema compilation failed";
    throw invalid(
      path,
      `invalid JSON Schema Draft 2020-12 document: ${reason}`,
      `Correct '${path}' as a self-contained Draft 2020-12 schema, then apply the document again.`,
    );
  }
}

function parseResourceLimits(
  value: unknown,
  path: string,
): DefinitionResourceLimits {
  const limits = strictObject(value, path, [
    "triggerInputBytes",
    "attemptOutputBytes",
    "resultArtifactBytes",
  ]);

  return {
    triggerInputBytes: positiveSafeInteger(
      limits.triggerInputBytes,
      `${path}/triggerInputBytes`,
    ),
    attemptOutputBytes: positiveSafeInteger(
      limits.attemptOutputBytes,
      `${path}/attemptOutputBytes`,
    ),
    resultArtifactBytes: positiveSafeInteger(
      limits.resultArtifactBytes,
      `${path}/resultArtifactBytes`,
    ),
  };
}

function parseRetryPolicy(value: unknown, path: string): DefinitionRetryPolicy {
  const policy = strictObject(value, path, ["maxAttempts"]);
  return {
    maxAttempts: positiveSafeInteger(policy.maxAttempts, `${path}/maxAttempts`),
  };
}

function parseOptionalNonNegativeInteger(
  value: unknown,
  path: string,
): number | undefined {
  if (value === undefined) return undefined;
  return positiveSafeInteger(value, path);
}

function parseOptionalConcurrencyKey(
  value: unknown,
  path: string,
): string | undefined {
  if (value === undefined) return undefined;
  return nonEmptyString(value, path);
}

export function parseDefinitionApplyDocument(
  input: Uint8Array | string,
): DefinitionApplyDocument {
  return parseDefinitionApplyPayload(parseJsonText(input));
}

export function parseDefinitionApplyPayload(
  value: unknown,
): DefinitionApplyDocument {
  const document = strictObject(value, "/", [
    "definitionId",
    "baseRevision",
    "command",
    "triggerInputSchema",
    "resourceLimits",
    "retryPolicy",
    "executionTimeoutMs",
    "concurrencyKey",
  ]);

  const definitionId = document.definitionId;
  const baseRevisionInput = document.baseRevision;
  const baseRevision =
    baseRevisionInput === undefined
      ? undefined
      : positiveSafeInteger(baseRevisionInput, "/baseRevision");

  if (definitionId !== undefined && typeof definitionId !== "string") {
    throw invalid(
      "/definitionId",
      "expected a non-empty string when present",
      "Set '/definitionId' to the stable Definition identity.",
    );
  }
  if (definitionId === "") {
    throw invalid(
      "/definitionId",
      "Definition identity must be non-empty",
      "Set '/definitionId' to a non-empty string.",
    );
  }

  if (baseRevision !== undefined && definitionId === undefined) {
    throw invalid(
      "/baseRevision",
      "baseRevision requires definitionId",
      "Set '/definitionId' when sending baseRevision for an update.",
    );
  }

  if (definitionId !== undefined && baseRevision === undefined) {
    throw invalid(
      "/baseRevision",
      "baseRevision is required when definitionId is present",
      "Set '/baseRevision' to the expected current revision, or omit both fields for a new Definition.",
    );
  }

  const command = parseDefinitionCommand(document.command, "/command");
  if (document.triggerInputSchema === undefined) {
    throw invalid(
      "/triggerInputSchema",
      "required field is missing",
      "Add '/triggerInputSchema' to the apply document.",
    );
  }
  validateSelfContainedJsonSchema(
    document.triggerInputSchema,
    "/triggerInputSchema",
  );

  const resourceLimits = parseResourceLimits(
    document.resourceLimits,
    "/resourceLimits",
  );

  const retryPolicy = parseRetryPolicy(document.retryPolicy, "/retryPolicy");

  const concurrencyKey = parseOptionalConcurrencyKey(
    document.concurrencyKey,
    "/concurrencyKey",
  );

  const executionTimeoutMs = parseOptionalNonNegativeInteger(
    document.executionTimeoutMs,
    "/executionTimeoutMs",
  );

  const sanitized: DefinitionApplyDocument = {
    command,
    triggerInputSchema: document.triggerInputSchema,
    resourceLimits,
    retryPolicy,
    ...(executionTimeoutMs === undefined ? {} : { executionTimeoutMs }),
    ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
    ...(definitionId === undefined ? {} : { definitionId }),
    ...(baseRevision === undefined ? {} : { baseRevision }),
  };

  return sanitized;
}

function stableSortValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((entry) => stableSortValue(entry));
  }
  if (!isRecord(value)) return value;

  const keys = Object.keys(value).sort();
  const sorted = Object.create(null) as Record<string, unknown>;
  for (const key of keys) {
    sorted[key] = stableSortValue(value[key]);
  }
  return sorted;
}

export function canonicalDefinitionApplyPayload(
  payload: DefinitionApplyPayload,
): string {
  return `${JSON.stringify(stableSortValue(payload))}`;
}

export function hashDefinitionApplyPayload(
  payload: DefinitionApplyPayload,
): string {
  return createHash("sha256")
    .update(canonicalDefinitionApplyPayload(payload))
    .digest("hex");
}

export function extractDefinitionPayload(
  document: DefinitionApplyDocument,
): DefinitionApplyPayload {
  return {
    command: document.command,
    triggerInputSchema: document.triggerInputSchema,
    resourceLimits: document.resourceLimits,
    retryPolicy: document.retryPolicy,
    ...(document.executionTimeoutMs === undefined
      ? {}
      : { executionTimeoutMs: document.executionTimeoutMs }),
    ...(document.concurrencyKey === undefined
      ? {}
      : { concurrencyKey: document.concurrencyKey }),
  };
}

export function exportDefinitionApplyDocument(
  payload: DefinitionApplyPayload,
): DefinitionApplyDocument {
  return extractDefinitionPayload(payload);
}
