import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import type {
  DefinitionApplyDocument,
  DefinitionApplyPayload,
  DefinitionCommand,
  DefinitionResourceLimits,
  DefinitionRetryPolicy,
} from "./definition.js";
import {
  extractDefinitionPayload,
  hashDefinitionApplyPayload,
} from "./definition.js";
import {
  buildDefinitionReadinessPage,
  evaluateDefinitionReadiness,
  hasDefinitionHostCeilingFinding,
  type DefinitionReadinessContext,
  type DefinitionReadinessEvaluation,
  type DefinitionStatus,
} from "./definition-readiness.js";
import { isQueueDiagnosticError, QueueDiagnosticError } from "./diagnostic.js";

export interface DefinitionSummary {
  readonly definitionId: string;
  readonly currentRevision: number;
  readonly status: DefinitionStatus;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface DefinitionRevisionSummary {
  readonly revision: number;
  readonly createdAt: string;
}

export interface DefinitionInspectResult {
  readonly definitionId: string;
  readonly revision: number;
  readonly currentRevision: number;
  readonly status: DefinitionStatus;
  readonly createdAt: string;
  readonly command: DefinitionCommand;
  readonly triggerInputSchema: unknown;
  readonly resourceLimits: DefinitionResourceLimits;
  readonly retryPolicy: DefinitionRetryPolicy;
  readonly executionTimeoutMs: number | null;
  readonly concurrencyKey: string | null;
}

export interface DefinitionApplyResult {
  readonly definitionId: string;
  readonly revision: number;
  readonly status: DefinitionStatus;
  readonly changed: boolean;
  readonly created: boolean;
}

export interface DefinitionEnableResult {
  readonly definitionId: string;
  readonly revision: number;
  readonly status: "enabled";
  readonly changed: boolean;
}

export interface DefinitionListPage {
  readonly definitions: readonly DefinitionSummary[];
  readonly hasMore: boolean;
  readonly nextAfterDefinitionId: string | undefined;
}

export interface DefinitionRevisionListPage {
  readonly definitionId: string;
  readonly revisions: readonly DefinitionRevisionSummary[];
  readonly hasMore: boolean;
  readonly nextAfterRevision: number | undefined;
}

export interface DefinitionApplyExport {
  readonly definitionId: string;
  readonly revision: number;
  readonly definition: DefinitionApplyPayload;
}

export interface DefinitionListCursor {
  readonly lastDefinitionId: string;
}

export interface DefinitionRevisionsCursor {
  readonly lastRevision: number;
}

interface DefinitionSummaryRow {
  readonly definition_id: string;
  readonly current_revision: number;
  readonly status: string;
  readonly created_at: string;
  readonly updated_at: string;
}

interface DefinitionRevisionSummaryRow {
  readonly revision: number;
  readonly created_at: string;
}

interface DefinitionRevisionRow {
  readonly definition_id: string;
  readonly revision: number;
  readonly current_revision: number;
  readonly status: string;
  readonly created_at: string;
  readonly command_executable: string;
  readonly command_arguments_json: string;
  readonly command_working_directory: string;
  readonly trigger_input_schema_json: string;
  readonly trigger_input_byte_limit: number;
  readonly attempt_output_byte_limit: number;
  readonly result_artifact_byte_limit: number;
  readonly retry_policy_json: string;
  readonly execution_timeout_ms: number | null;
  readonly concurrency_key: string | null;
  readonly definition_snapshot_hash: string;
}

export interface DefinitionState {
  applyDefinition(document: DefinitionApplyDocument): DefinitionApplyResult;
  enableDefinition(definitionId: string): DefinitionEnableResult;
  inspectDefinition(
    definitionId: string,
    revision?: number,
  ): DefinitionInspectResult;
  listDefinitions(
    limit: number,
    afterDefinitionId?: string,
  ): DefinitionListPage;
  listDefinitionRevisions(
    definitionId: string,
    limit: number,
    afterRevision?: number,
  ): DefinitionRevisionListPage;
  exportDefinition(
    definitionId: string,
    revision?: number,
  ): DefinitionApplyExport;
  readDefinitionReadiness(
    definitionId: string,
    revision?: number,
  ): DefinitionReadinessEvaluation;
  close(): void;
}

function malformedDefinitionState(
  path: string,
  reason: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "QUEUE_STATE_CORRUPT",
    message: "Definition state is not readable.",
    evidence: { path, reason },
    nextAction:
      "Inspect this Queue database row with a compatible tool, repair it, then retry.",
  });
}

function missingDefinition(definitionId: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "DEFINITION_NOT_FOUND",
    message: "Definition does not exist.",
    evidence: { definitionId },
    nextAction:
      "Create a Definition without definitionId, or use a known definition identity.",
  });
}

function conflictingDefinitionUpdate(
  definitionId: string,
  currentRevision: number,
  baseRevision: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "DEFINITION_UPDATE_REJECTED",
    message: "Definition apply was rejected due to stale base revision.",
    evidence: { definitionId, currentRevision, baseRevision },
    nextAction: "Read the latest revision and reapply with that base revision.",
  });
}

function missingDefinitionRevision(
  definitionId: string,
  revision: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "DEFINITION_REVISION_NOT_FOUND",
    message: "Requested Definition revision does not exist.",
    evidence: { definitionId, revision },
    nextAction: "Inspect the revision list and request a valid revision.",
  });
}

function parsePositiveSafeInteger(value: unknown, path: string): number {
  if (!Number.isSafeInteger(value) || (value as number) <= 0) {
    throw malformedDefinitionState(path, "expected positive safe integer");
  }
  return value as number;
}

function parseJsonText(text: string, path: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    throw malformedDefinitionState(path, "invalid JSON");
  }
}

function parseCommandArguments(jsonText: string): readonly string[] {
  const value = parseJsonText(jsonText, "command arguments");
  if (!Array.isArray(value)) {
    throw malformedDefinitionState("command arguments", "expected an array");
  }
  for (const item of value) {
    if (typeof item !== "string") {
      throw malformedDefinitionState(
        "command arguments",
        "every argument must be a string",
      );
    }
  }
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseDefinitionStatus(value: unknown, path: string): DefinitionStatus {
  if (value === "disabled" || value === "enabled") return value;
  throw malformedDefinitionState(path, "expected 'disabled' or 'enabled'");
}

function inspectRevisionRow(
  row: DefinitionRevisionRow,
): DefinitionInspectResult {
  const commandArguments = parseCommandArguments(row.command_arguments_json);
  const triggerInputSchema = parseJsonText(
    row.trigger_input_schema_json,
    "triggerInputSchema",
  );
  const retryPolicyRaw = parseJsonText(row.retry_policy_json, "retryPolicy");
  if (!isRecord(retryPolicyRaw) || !("maxAttempts" in retryPolicyRaw)) {
    throw malformedDefinitionState(
      "retryPolicy",
      "expected object with maxAttempts",
    );
  }
  const maxAttempts = parsePositiveSafeInteger(
    retryPolicyRaw.maxAttempts,
    "retryPolicy/maxAttempts",
  );

  const resourceLimits = {
    triggerInputBytes: parsePositiveSafeInteger(
      row.trigger_input_byte_limit,
      "resourceLimits/triggerInputBytes",
    ),
    attemptOutputBytes: parsePositiveSafeInteger(
      row.attempt_output_byte_limit,
      "resourceLimits/attemptOutputBytes",
    ),
    resultArtifactBytes: parsePositiveSafeInteger(
      row.result_artifact_byte_limit,
      "resourceLimits/resultArtifactBytes",
    ),
  };

  return {
    definitionId: row.definition_id,
    revision: row.revision,
    currentRevision: parsePositiveSafeInteger(
      row.current_revision,
      "currentRevision",
    ),
    status: parseDefinitionStatus(row.status, "status"),
    createdAt: row.created_at,
    command: {
      executable: row.command_executable,
      arguments: commandArguments,
      workingDirectory: row.command_working_directory,
    },
    triggerInputSchema,
    resourceLimits,
    retryPolicy: {
      maxAttempts,
    },
    executionTimeoutMs: row.execution_timeout_ms,
    concurrencyKey: row.concurrency_key,
  };
}

function definitionPayload(
  definition: DefinitionInspectResult,
): DefinitionApplyPayload {
  return {
    command: definition.command,
    triggerInputSchema: definition.triggerInputSchema,
    resourceLimits: definition.resourceLimits,
    retryPolicy: definition.retryPolicy,
    ...(definition.executionTimeoutMs === null
      ? {}
      : { executionTimeoutMs: definition.executionTimeoutMs }),
    ...(definition.concurrencyKey === null
      ? {}
      : { concurrencyKey: definition.concurrencyKey }),
  };
}

function nowIsoString(): string {
  return new Date().toISOString();
}

function statementInsertRevision(database: DatabaseSync) {
  return database.prepare(`
    INSERT INTO definition_revisions (
      definition_id,
      revision,
      created_at,
      command_executable,
      command_arguments_json,
      command_working_directory,
      trigger_input_schema_json,
      trigger_input_byte_limit,
      attempt_output_byte_limit,
      result_artifact_byte_limit,
      retry_policy_json,
      execution_timeout_ms,
      concurrency_key,
      definition_snapshot_hash
    ) VALUES (
      :definitionId,
      :revision,
      :createdAt,
      :commandExecutable,
      :commandArgumentsJson,
      :commandWorkingDirectory,
      :triggerInputSchemaJson,
      :triggerInputByteLimit,
      :attemptOutputByteLimit,
      :resultArtifactByteLimit,
      :retryPolicyJson,
      :executionTimeoutMs,
      :concurrencyKey,
      :definitionSnapshotHash
    )
  `);
}

function buildRevisionParameters(
  definitionId: string,
  revision: number,
  snapshotHash: string,
  payload: DefinitionApplyPayload,
  createdAt: string,
) {
  return {
    definitionId,
    revision,
    createdAt,
    commandExecutable: payload.command.executable,
    commandArgumentsJson: JSON.stringify(payload.command.arguments),
    commandWorkingDirectory: payload.command.workingDirectory,
    triggerInputSchemaJson: JSON.stringify(payload.triggerInputSchema),
    triggerInputByteLimit: payload.resourceLimits.triggerInputBytes,
    attemptOutputByteLimit: payload.resourceLimits.attemptOutputBytes,
    resultArtifactByteLimit: payload.resourceLimits.resultArtifactBytes,
    retryPolicyJson: JSON.stringify(payload.retryPolicy),
    executionTimeoutMs: payload.executionTimeoutMs ?? null,
    concurrencyKey: payload.concurrencyKey ?? null,
    definitionSnapshotHash: snapshotHash,
  };
}

function insertEventStatement(database: DatabaseSync) {
  return database.prepare(`
    INSERT INTO queue_events (
      created_at,
      event_code,
      definition_id,
      definition_revision,
      details_json
    ) VALUES (
      :createdAt,
      :eventCode,
      :definitionId,
      :definitionRevision,
      :detailsJson
    )
  `);
}

function listDefinitionsStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT definition_id, current_revision, status, created_at, updated_at
      FROM definitions
     WHERE (? IS NULL OR definition_id > ?)
     ORDER BY definition_id ASC
     LIMIT ?
  `);
}

function listDefinitionRevisionsStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT revision, created_at
      FROM definition_revisions
     WHERE definition_id = ?
       AND (? IS NULL OR revision > ?)
     ORDER BY revision ASC
     LIMIT ?
  `);
}

function inspectLatestStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT
      d.definition_id,
      d.current_revision,
      d.status,
      r.revision,
      r.created_at,
      r.command_executable,
      r.command_arguments_json,
      r.command_working_directory,
      r.trigger_input_schema_json,
      r.trigger_input_byte_limit,
      r.attempt_output_byte_limit,
      r.result_artifact_byte_limit,
      r.retry_policy_json,
      r.execution_timeout_ms,
      r.concurrency_key,
      r.definition_snapshot_hash
    FROM definitions AS d
    JOIN definition_revisions AS r
      ON r.definition_id = d.definition_id
     AND r.revision = d.current_revision
    WHERE d.definition_id = ?
  `);
}

function inspectRevisionStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT
      d.current_revision,
      d.status,
      r.definition_id,
      r.revision,
      r.created_at,
      r.command_executable,
      r.command_arguments_json,
      r.command_working_directory,
      r.trigger_input_schema_json,
      r.trigger_input_byte_limit,
      r.attempt_output_byte_limit,
      r.result_artifact_byte_limit,
      r.retry_policy_json,
      r.execution_timeout_ms,
      r.concurrency_key,
      r.definition_snapshot_hash
    FROM definition_revisions AS r
    JOIN definitions AS d
      ON d.definition_id = r.definition_id
    WHERE r.definition_id = ? AND r.revision = ?
  `);
}

function definitionSummaryStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT definition_id, current_revision, status, created_at, updated_at
      FROM definitions
     WHERE definition_id = ?
  `);
}

function definitionExists(
  database: DatabaseSync,
  definitionId: string,
): boolean {
  const row = database
    .prepare("SELECT 1 FROM definitions WHERE definition_id = ?")
    .get(definitionId) as { readonly "1"?: unknown } | undefined;
  return row !== undefined;
}

function definitionRow(
  database: DatabaseSync,
  definitionId: string,
): DefinitionSummaryRow {
  const row = definitionSummaryStatement(database).get(definitionId) as
    DefinitionSummaryRow | undefined;
  if (row === undefined) throw missingDefinition(definitionId);
  parseDefinitionStatus(row.status, "status");
  return row;
}

function revisionRow(
  database: DatabaseSync,
  definitionId: string,
  revision: number,
): DefinitionRevisionRow {
  const row = inspectRevisionStatement(database).get(definitionId, revision) as
    DefinitionRevisionRow | undefined;
  if (row === undefined)
    throw missingDefinitionRevision(definitionId, revision);
  return row;
}

function rollback(database: DatabaseSync): void {
  try {
    database.exec("ROLLBACK");
  } catch {
    // Rollback failure is surfaced by the surrounding diagnostic.
  }
}

function readinessError(
  evaluation: DefinitionReadinessEvaluation,
  operation: "definition apply" | "definition enable",
): QueueDiagnosticError {
  const readiness = buildDefinitionReadinessPage(evaluation);
  return new QueueDiagnosticError({
    code: "DEFINITION_NOT_READY",
    message: "Definition is not ready on this host.",
    evidence: {
      operation,
      definitionId: evaluation.definitionId,
      revision: evaluation.revision,
      currentRevision: evaluation.currentRevision,
      status: evaluation.status,
      findingCount: evaluation.findings.length,
    },
    nextAction:
      "Correct the reported readiness findings, then retry the same Definition request.",
    readiness,
  });
}

function toSummary(row: DefinitionSummaryRow): DefinitionSummary {
  return {
    definitionId: row.definition_id,
    currentRevision: row.current_revision,
    status: parseDefinitionStatus(row.status, "status"),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function definitionMutationFailure(
  code: string,
  message: string,
  evidence: Readonly<Record<string, string | number | boolean>>,
  cause: unknown,
): QueueDiagnosticError {
  return new QueueDiagnosticError(
    {
      code,
      message,
      evidence,
      nextAction: "Retry the Definition request after correcting the payload.",
    },
    { cause },
  );
}

export function openDefinitionState(
  databasePath: string,
  readinessContext: DefinitionReadinessContext,
): DefinitionState {
  const database = new DatabaseSync(databasePath, { timeout: 5_000 });
  database.exec("PRAGMA foreign_keys = ON");

  const insertRevision = statementInsertRevision(database);
  const insertEvent = insertEventStatement(database);
  const listDefinitionsSql = listDefinitionsStatement(database);
  const listRevisionsSql = listDefinitionRevisionsStatement(database);
  const inspectLatestSql = inspectLatestStatement(database);

  const updateDefinitionRevisionSql = database.prepare(`
    UPDATE definitions
       SET current_revision = :currentRevision,
           updated_at = :updatedAt
     WHERE definition_id = :definitionId
  `);

  const updateDefinitionStatusSql = database.prepare(`
    UPDATE definitions
       SET status = :status,
           updated_at = :updatedAt
     WHERE definition_id = :definitionId
  `);

  const insertDefinitionSql = database.prepare(`
    INSERT INTO definitions (
      definition_id,
      current_revision,
      created_at,
      updated_at,
      status
    ) VALUES (
      :definitionId,
      :currentRevision,
      :createdAt,
      :updatedAt,
      :status
    )
  `);

  const state: DefinitionState = {
    applyDefinition(document: DefinitionApplyDocument): DefinitionApplyResult {
      const payload = extractDefinitionPayload(document);
      const snapshotHash = hashDefinitionApplyPayload(payload);
      const now = nowIsoString();

      if (document.definitionId === undefined) {
        const definitionId = randomUUID();
        const readiness = evaluateDefinitionReadiness(
          definitionId,
          "disabled",
          1,
          1,
          payload,
          readinessContext,
        );
        if (hasDefinitionHostCeilingFinding(readiness)) {
          throw readinessError(readiness, "definition apply");
        }
        try {
          database.exec("BEGIN IMMEDIATE");
          insertDefinitionSql.run({
            definitionId,
            currentRevision: 1,
            createdAt: now,
            updatedAt: now,
            status: "disabled",
          });
          insertRevision.run(
            buildRevisionParameters(
              definitionId,
              1,
              snapshotHash,
              payload,
              now,
            ),
          );
          insertEvent.run({
            createdAt: now,
            eventCode: "DEFINITION_APPLIED",
            definitionId,
            definitionRevision: 1,
            detailsJson: JSON.stringify({
              created: true,
              definitionId,
              revision: 1,
              status: "disabled",
            }),
          });
          database.exec("COMMIT");
          return {
            definitionId,
            revision: 1,
            status: "disabled",
            changed: true,
            created: true,
          };
        } catch (error) {
          rollback(database);
          if (isQueueDiagnosticError(error)) throw error;
          throw definitionMutationFailure(
            "DEFINITION_STATE_MUTATION_FAILED",
            "Could not create Definition revision.",
            { operation: "definition apply" },
            error,
          );
        }
      }

      const definitionId = document.definitionId;
      try {
        database.exec("BEGIN IMMEDIATE");
        const definition = definitionRow(database, definitionId);
        const currentRevision = definition.current_revision;
        const status = parseDefinitionStatus(definition.status, "status");
        const currentRow = revisionRow(database, definitionId, currentRevision);

        if (currentRow.definition_snapshot_hash === snapshotHash) {
          database.exec("COMMIT");
          return {
            definitionId,
            revision: currentRevision,
            status,
            changed: false,
            created: false,
          };
        }

        if (
          document.baseRevision === undefined ||
          document.baseRevision !== currentRevision
        ) {
          throw conflictingDefinitionUpdate(
            definitionId,
            currentRevision,
            document.baseRevision ?? 0,
          );
        }

        const nextRevision = currentRevision + 1;
        const readiness = evaluateDefinitionReadiness(
          definitionId,
          status,
          nextRevision,
          currentRevision,
          payload,
          readinessContext,
        );
        if (
          !readiness.ready &&
          (status === "enabled" || hasDefinitionHostCeilingFinding(readiness))
        ) {
          throw readinessError(readiness, "definition apply");
        }

        insertRevision.run(
          buildRevisionParameters(
            definitionId,
            nextRevision,
            snapshotHash,
            payload,
            now,
          ),
        );
        updateDefinitionRevisionSql.run({
          definitionId,
          currentRevision: nextRevision,
          updatedAt: now,
        });
        insertEvent.run({
          createdAt: now,
          eventCode: "DEFINITION_APPLIED",
          definitionId,
          definitionRevision: nextRevision,
          detailsJson: JSON.stringify({
            baseRevision: document.baseRevision,
            definitionId,
            revision: nextRevision,
            status,
          }),
        });
        database.exec("COMMIT");
        return {
          definitionId,
          revision: nextRevision,
          status,
          changed: true,
          created: false,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "DEFINITION_STATE_MUTATION_FAILED",
          "Could not update Definition revision.",
          {
            definitionId,
            baseRevision: document.baseRevision ?? 0,
          },
          error,
        );
      }
    },
    enableDefinition(definitionId) {
      const now = nowIsoString();
      try {
        database.exec("BEGIN IMMEDIATE");
        const definition = definitionRow(database, definitionId);
        const currentRevision = definition.current_revision;
        const status = parseDefinitionStatus(definition.status, "status");

        if (status === "enabled") {
          database.exec("COMMIT");
          return {
            definitionId,
            revision: currentRevision,
            status: "enabled",
            changed: false,
          };
        }

        const currentDefinition = inspectRevisionRow(
          revisionRow(database, definitionId, currentRevision),
        );
        const readiness = evaluateDefinitionReadiness(
          definitionId,
          status,
          currentRevision,
          currentRevision,
          definitionPayload(currentDefinition),
          readinessContext,
        );
        if (!readiness.ready) {
          throw readinessError(readiness, "definition enable");
        }

        updateDefinitionStatusSql.run({
          definitionId,
          status: "enabled",
          updatedAt: now,
        });
        insertEvent.run({
          createdAt: now,
          eventCode: "DEFINITION_ENABLED",
          definitionId,
          definitionRevision: currentRevision,
          detailsJson: JSON.stringify({
            definitionId,
            revision: currentRevision,
            status: "enabled",
          }),
        });
        database.exec("COMMIT");
        return {
          definitionId,
          revision: currentRevision,
          status: "enabled",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "DEFINITION_STATE_MUTATION_FAILED",
          "Could not enable Definition.",
          { definitionId },
          error,
        );
      }
    },
    inspectDefinition(definitionId, revision) {
      let row: DefinitionRevisionRow;
      if (revision === undefined) {
        const latest = inspectLatestSql.get(definitionId) as
          DefinitionRevisionRow | undefined;
        if (latest === undefined) throw missingDefinition(definitionId);
        row = latest;
      } else {
        if (!Number.isSafeInteger(revision) || revision <= 0) {
          throw new QueueDiagnosticError({
            code: "DEFINITION_REVISION_INVALID",
            message: "Requested revision is invalid.",
            evidence: { definitionId, revision },
            nextAction: "Use a positive safe integer revision.",
          });
        }
        row = revisionRow(database, definitionId, revision);
      }
      return inspectRevisionRow(row);
    },
    listDefinitions(limit, afterDefinitionId) {
      const safeLimit = limit > 200 ? 200 : limit;
      if (!Number.isSafeInteger(safeLimit) || safeLimit < 1) {
        throw new QueueDiagnosticError({
          code: "DEFINITION_LIST_INVALID_CURSOR",
          message: "Invalid list limit.",
          evidence: { limit },
          nextAction: "Use a positive integer limit between 1 and 200.",
        });
      }

      const rows = listDefinitionsSql.all(
        afterDefinitionId ?? null,
        afterDefinitionId ?? null,
        safeLimit + 1,
      ) as unknown as DefinitionSummaryRow[];

      const hasMore = rows.length > safeLimit;
      if (hasMore) rows.pop();

      return {
        definitions: rows.map((entry) => toSummary(entry)),
        hasMore,
        nextAfterDefinitionId: rows.at(-1)?.definition_id,
      };
    },
    listDefinitionRevisions(definitionId, limit, afterRevision) {
      if (!definitionExists(database, definitionId))
        throw missingDefinition(definitionId);
      const safeLimit = limit > 200 ? 200 : limit;
      if (!Number.isSafeInteger(safeLimit) || safeLimit < 1) {
        throw new QueueDiagnosticError({
          code: "DEFINITION_LIST_INVALID_CURSOR",
          message: "Invalid revision list limit.",
          evidence: { definitionId, limit },
          nextAction: "Use a positive integer limit between 1 and 200.",
        });
      }

      const rows = listRevisionsSql.all(
        definitionId,
        afterRevision ?? null,
        afterRevision ?? null,
        safeLimit + 1,
      ) as unknown as DefinitionRevisionSummaryRow[];

      const hasMore = rows.length > safeLimit;
      if (hasMore) rows.pop();

      return {
        definitionId,
        revisions: rows.map((entry) => ({
          revision: entry.revision,
          createdAt: entry.created_at,
        })),
        hasMore,
        nextAfterRevision: rows.at(-1)?.revision,
      };
    },
    exportDefinition(definitionId, revision) {
      const definition = this.inspectDefinition(definitionId, revision);
      return {
        definitionId,
        revision: definition.revision,
        definition: definitionPayload(definition),
      };
    },
    readDefinitionReadiness(definitionId, revision) {
      const definition = this.inspectDefinition(definitionId, revision);
      return evaluateDefinitionReadiness(
        definitionId,
        definition.status,
        definition.revision,
        definition.currentRevision,
        definitionPayload(definition),
        readinessContext,
      );
    },
    close() {
      database.close();
    },
  };

  return state;
}
