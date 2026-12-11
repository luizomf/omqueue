import { randomUUID } from "node:crypto";
import { dirname } from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";
import {
  parseTerminalAttemptPacket,
  removeAttemptTemporaryDirectory,
  type AttemptCancellationControlAcknowledgement,
  type AttemptExecutionTimeoutControlAcknowledgement,
  type TerminalAttemptPacket,
} from "./attempt-protocol.js";
import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import type {
  DefinitionApplyDocument,
  DefinitionApplyPayload,
  DefinitionCommand,
  DefinitionResourceLimits,
  DefinitionRetryPolicy,
} from "./definition.js";
import {
  canonicalDefinitionApplyPayload,
  extractDefinitionPayload,
  hashDefinitionApplyPayload,
  parseDefinitionApplyPayload,
} from "./definition.js";
import {
  buildDefinitionReadinessPage,
  evaluateDefinitionReadiness,
  hasDefinitionHostCeilingFinding,
  type DefinitionReadinessContext,
  type DefinitionReadinessEvaluation,
  type DefinitionStatus,
  type DiagnosticFinding,
} from "./definition-readiness.js";
import {
  fingerprintDefinitionProtection,
  summarizeDefinitionProtectionFindings,
  type DefinitionProtectionCursorExpectation,
  type DefinitionProtectionEvaluation,
  type DefinitionProtectionOperation,
} from "./definition-protection.js";
import { isQueueDiagnosticError, QueueDiagnosticError } from "./diagnostic.js";
import { labelValidationFailure } from "./label.js";
import {
  expiredOutputView,
  inspectOutputArtifact,
  inspectTerminalOutputArtifact,
  readOutputChunk,
  readOutputView,
  removeOutputArtifactBytesSync,
  type ArtifactRetentionView,
  type OutputReadResult,
  type OutputView,
} from "./output.js";
import {
  inspectDurableResultArtifact,
  inspectUnattachedResultPublication,
  removeResultArtifactBytesSync,
  removeUnattachedResultPublicationIfSafe,
  type ResultArtifactView,
} from "./result.js";
import {
  buildTriggerValidationPage,
  evaluateTriggerInput,
  isWellFormedUnicode,
  type AttemptOutcomeCode,
  type AttemptState,
  type AutomaticRetry,
  type CancellationRequest,
  type CancellationRequestResult,
  type DurableAttempt,
  type DurableJob,
  type ExecutionHold,
  type ExecutionHoldReleaseResult,
  type ExecutionTimeout,
  type JobInspection,
  type JobState,
  type LateTerminalEvidence,
  type ManualRetry,
  type ManualRetryResult,
  type TriggerValidationEvaluation,
} from "./trigger.js";
import {
  canonicalScheduleApplyPayload,
  enumerateRecurringScheduleCandidates,
  extractSchedulePayload,
  hashScheduleApplyPayload,
  parseScheduleApplyPayload,
  scheduleCalendarMinuteAt,
  type LatePolicy,
  type ScheduleApplyDocument,
  type ScheduleApplyPayload,
} from "./schedule.js";

export interface DefinitionSummary {
  readonly definitionId: string;
  readonly currentRevision: number;
  readonly status: DefinitionStatus;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly commandExecutable: string;
  readonly readiness: {
    readonly ready: boolean;
    readonly findingCount: number;
    readonly checkedAt: string;
    readonly nextAction: string;
  };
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

export interface DefinitionDisableResult {
  readonly definitionId: string;
  readonly revision: number;
  readonly status: "disabled" | "archived";
  readonly changed: boolean;
}

export interface DefinitionArchiveResult {
  readonly definitionId: string;
  readonly revision: number;
  readonly status: "archived";
  readonly changed: boolean;
}

export interface DefinitionRestoreResult {
  readonly definitionId: string;
  readonly revision: number;
  readonly status: "disabled";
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

export interface DefinitionScheduleReference {
  readonly scheduleId: string;
  readonly scheduleRevision: number;
  readonly scheduleStatus: ScheduleStatus;
  readonly protectionActive: boolean;
  readonly compatible: boolean;
  readonly findingCount: number;
  readonly finding?: DiagnosticFinding;
  readonly nextAction: string;
}

export interface DefinitionScheduleReferenceEvaluation {
  readonly definitionId: string;
  readonly revision: number;
  readonly checkedAt: string;
  readonly references: readonly DefinitionScheduleReference[];
  readonly fingerprint: string;
}

export interface DefinitionListCursor {
  readonly lastDefinitionId: string;
}

export interface JobListLatestAttempt {
  readonly attemptId: string;
  readonly attemptNumber: number;
  readonly state: AttemptState;
  readonly claimedAt: string;
  readonly finishedAt?: string;
  readonly outcomeCode?: AttemptOutcomeCode;
  readonly stdoutArtifactId: string;
  readonly stderrArtifactId: string;
  readonly resultArtifactId?: string;
}

export interface JobListItem {
  readonly jobId: string;
  readonly state: JobState;
  readonly createdAt: string;
  readonly queuedAt: string;
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly label?: string;
  readonly concurrencyKey: string | null;
  readonly origin: { readonly kind: "manual" | "schedule" };
  readonly latestAttempt: JobListLatestAttempt | null;
}

export interface JobListCursor {
  readonly createdAt: string;
  readonly jobId: string;
}

export interface JobListPage {
  readonly jobs: readonly JobListItem[];
  readonly hasMore: boolean;
  readonly nextCursor: JobListCursor | undefined;
}

export interface DefinitionRevisionsCursor {
  readonly lastRevision: number;
}

export const PUBLIC_SCHEDULE_LIST_STATUSES = [
  "enabled",
  "disabled",
  "completed",
] as const;

export type ScheduleListStatus = (typeof PUBLIC_SCHEDULE_LIST_STATUSES)[number];
export type ScheduleStatus = ScheduleListStatus | "archived";

export type ScheduleOccurrenceMissReason =
  | "definition_disabled"
  | "late_policy_skip"
  | "late_policy_coalesced"
  | "trigger_input_invalid"
  | "trigger_input_too_large";

export type ScheduleOverlapBlockingState =
  "queued" | "running" | "retry_wait" | "cancel_requested" | "unknown";

export interface ScheduleOverlapBlocker {
  readonly jobId: string;
  readonly state: ScheduleOverlapBlockingState;
  readonly executionHold: { readonly attemptId: string } | null;
}

export interface ScheduleOccurrence {
  readonly occurrenceId: string;
  readonly scheduleId: string;
  readonly scheduleRevision: number;
  readonly scheduledAt: string;
  readonly localMinute: string;
  readonly accountedAt: string;
  readonly timeZone: string;
  readonly status: "fired" | "missed" | "overlap_skipped";
  readonly missReason: ScheduleOccurrenceMissReason | null;
  readonly latenessMs: number;
  readonly jobId: string | null;
  readonly overlapBlocker: ScheduleOverlapBlocker | null;
}

export interface ScheduleCompletion {
  readonly completedAt: string;
  readonly occurrence: ScheduleOccurrence;
}

interface ScheduleSummaryBase {
  readonly scheduleId: string;
  readonly currentRevision: number;
  readonly status: ScheduleStatus;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly completion: ScheduleCompletion | null;
  readonly label?: string;
  readonly definitionId: string;
  readonly timeZone: string;
  readonly latePolicy: LatePolicy;
}

export type ScheduleSummary = ScheduleSummaryBase &
  (
    | { readonly at: string; readonly cron?: never }
    | { readonly at?: never; readonly cron: string }
  );

export interface ScheduleRevisionSummary {
  readonly revision: number;
  readonly createdAt: string;
}

export interface ScheduleInspectResult {
  readonly scheduleId: string;
  readonly revision: number;
  readonly currentRevision: number;
  readonly status: ScheduleStatus;
  readonly createdAt: string;
  readonly completion: ScheduleCompletion | null;
  readonly label?: string;
  readonly definitionId: string;
  readonly triggerInput: unknown;
  readonly timeZone: string;
  readonly at?: string;
  readonly cron?: string;
  readonly latePolicy: LatePolicy;
}

export interface ScheduleApplyResult {
  readonly scheduleId: string;
  readonly revision: number;
  readonly status: ScheduleStatus;
  readonly changed: boolean;
  readonly created: boolean;
}

export interface ScheduleEnableResult {
  readonly scheduleId: string;
  readonly revision: number;
  readonly status: "enabled";
  readonly changed: boolean;
}

export interface ScheduleDisableResult {
  readonly scheduleId: string;
  readonly revision: number;
  readonly status: "disabled" | "completed" | "archived";
  readonly changed: boolean;
}

export interface ScheduleArchiveResult {
  readonly scheduleId: string;
  readonly revision: number;
  readonly status: "archived";
  readonly changed: boolean;
}

export interface ScheduleRestoreResult {
  readonly scheduleId: string;
  readonly revision: number;
  readonly status: "disabled";
  readonly changed: boolean;
}

export interface ScheduleListPage {
  readonly schedules: readonly ScheduleSummary[];
  readonly hasMore: boolean;
  readonly nextAfterScheduleId: string | undefined;
}

export interface ScheduleRevisionListPage {
  readonly scheduleId: string;
  readonly revisions: readonly ScheduleRevisionSummary[];
  readonly hasMore: boolean;
  readonly nextAfterRevision: number | undefined;
}

export interface ScheduleApplyExport {
  readonly scheduleId: string;
  readonly revision: number;
  readonly schedule: ScheduleApplyPayload;
}

export interface ScheduleListCursor {
  readonly lastScheduleId: string;
}

export interface ScheduleRevisionsCursor {
  readonly lastRevision: number;
}

export interface QueueClock {
  now(): Date;
  monotonicNow?(): number;
}

export interface ArtifactDeletion {
  readonly artifactId: string;
  readonly kind: "stdout" | "stderr" | "result";
}

export interface QueueStateOptions {
  readonly clock?: QueueClock;
  /** Narrow deterministic seam for partial filesystem cleanup tests. */
  readonly removeArtifactBytes?: (artifact: ArtifactDeletion) => Promise<void>;
}

export type QueueStatusRead<T> =
  | { readonly available: true; readonly value: T }
  | { readonly available: false; readonly errorCode: string };

export interface QueueDurableRecordCounts {
  readonly definitions: number;
  readonly definitionRevisions: number;
  readonly schedules: number;
  readonly scheduleRevisions: number;
  readonly scheduleOccurrences: number;
  readonly jobs: number;
  readonly attempts: number;
  readonly automaticRetries: number;
  readonly manualRetries: number;
  readonly executionHolds: number;
  readonly unknownOutcomes: number;
  readonly lateTerminalEvidence: number;
  readonly triggerIdempotencyBindings: number;
  readonly attemptCancellations: number;
  readonly waitingCancellations: number;
  readonly executionTimeouts: number;
  readonly attemptArtifacts: number;
  readonly queueEvents: number;
}

export interface QueueDepthByState {
  readonly queued: number;
  readonly running: number;
  readonly retry_wait: number;
  readonly succeeded: number;
  readonly failed: number;
  readonly cancel_requested: number;
  readonly cancelled: number;
  readonly unknown: number;
}

export interface QueueCapacityUsageReference {
  readonly kind: "active_attempt" | "execution_hold";
  readonly attemptId: string;
  readonly jobId: string;
}

export interface QueueCapacityUsage {
  readonly activeAttempts: number;
  readonly executionHolds: number;
  readonly references: readonly QueueCapacityUsageReference[];
  readonly referencesTruncated: boolean;
}

export interface QueueStatusSummary {
  readonly durableRecords: QueueStatusRead<QueueDurableRecordCounts>;
  readonly queueDepth: QueueStatusRead<QueueDepthByState>;
  readonly deadLetters: QueueStatusRead<number>;
  readonly capacityUsage: QueueStatusRead<QueueCapacityUsage>;
}

export interface ArtifactCollectionResult {
  readonly eligible: number;
  readonly expired: number;
  readonly failed: number;
}

export interface QueueEvent {
  readonly sequence: number;
  readonly createdAt: string;
  readonly eventCode: string;
  readonly definitionId?: string;
  readonly definitionRevision?: number;
  readonly scheduleId?: string;
  readonly scheduleRevision?: number;
  readonly occurrenceId?: string;
  readonly jobId?: string;
  readonly details: Readonly<Record<string, unknown>>;
}

export interface QueueEventCursor {
  readonly afterSequence: number;
  readonly positionAt: string;
  readonly throughSequence?: number;
}

export interface QueueEventCatchUpBatch {
  readonly events: readonly QueueEvent[];
  readonly availableFromSequence: number;
  readonly availableThroughSequence: number;
  readonly hasMore: boolean;
  readonly nextCursor: QueueEventCursor;
}

interface DefinitionSummaryRow {
  readonly definition_id: string;
  readonly current_revision: number;
  readonly status: string;
  readonly archived_at: string | null;
  readonly created_at: string;
  readonly updated_at: string;
  readonly command_executable: string;
}

interface DefinitionRevisionSummaryRow {
  readonly revision: number;
  readonly created_at: string;
}

interface ScheduleCompletionColumns {
  readonly completed_at: string | null;
  readonly completion_occurrence_id: string | null;
  readonly occurrence_schedule_id: string | null;
  readonly occurrence_schedule_revision: number | null;
  readonly occurrence_scheduled_at: string | null;
  readonly occurrence_local_minute: string | null;
  readonly occurrence_accounted_at: string | null;
  readonly occurrence_time_zone: string | null;
  readonly occurrence_status: string | null;
  readonly occurrence_miss_reason: string | null;
  readonly occurrence_lateness_ms: number | null;
  readonly occurrence_job_id: string | null;
  readonly occurrence_overlap_blocking_job_id: string | null;
  readonly occurrence_overlap_blocking_job_state: string | null;
  readonly occurrence_overlap_blocking_execution_hold_attempt_id: string | null;
}

interface ScheduleSummaryRow extends ScheduleCompletionColumns {
  readonly schedule_id: string;
  readonly current_revision: number;
  readonly status: string;
  readonly archived_at: string | null;
  readonly created_at: string;
  readonly updated_at: string;
}

interface ScheduleListRow extends ScheduleSummaryRow {
  readonly label: string | null;
  readonly definition_id: string;
  readonly time_zone: string;
  readonly schedule_kind: string;
  readonly at_utc: string | null;
  readonly cron: string | null;
  readonly late_policy: string;
}

interface ScheduleRevisionSummaryRow {
  readonly revision: number;
  readonly created_at: string;
}

interface ScheduleRevisionRow extends ScheduleCompletionColumns {
  readonly schedule_id: string;
  readonly revision: number;
  readonly current_revision: number;
  readonly status: string;
  readonly archived_at: string | null;
  readonly created_at: string;
  readonly label: string | null;
  readonly definition_id: string;
  readonly trigger_input_json: string;
  readonly time_zone: string;
  readonly schedule_kind: string;
  readonly at_utc: string | null;
  readonly cron: string | null;
  readonly late_policy: string;
  readonly schedule_snapshot_hash: string;
}

interface JobRow {
  readonly job_id: string;
  readonly definition_id: string;
  readonly definition_revision: number;
  readonly label: string | null;
  readonly schedule_id: string | null;
  readonly schedule_revision: number | null;
  readonly occurrence_id: string | null;
  readonly occurrence_scheduled_at: string | null;
  readonly occurrence_local_minute: string | null;
  readonly occurrence_time_zone: string | null;
  readonly occurrence_lateness_ms: number | null;
  readonly state: string;
  readonly created_at: string;
  readonly queued_at: string;
  readonly trigger_input_json: string;
  readonly definition_snapshot_json: string;
}

interface JobListRow {
  readonly job_id: string;
  readonly definition_id: string;
  readonly definition_revision: number;
  readonly label: string | null;
  readonly schedule_id: string | null;
  readonly state: string;
  readonly created_at: string;
  readonly queued_at: string;
  readonly definition_snapshot_json: string;
  readonly attempt_id: string | null;
  readonly attempt_number: number | null;
  readonly attempt_state: string | null;
  readonly attempt_claimed_at: string | null;
  readonly attempt_finished_at: string | null;
  readonly attempt_outcome_code: string | null;
  readonly stdout_artifact_id: string | null;
  readonly stderr_artifact_id: string | null;
  readonly result_artifact_id: string | null;
  readonly result_present: number | null;
  readonly unknown_at: string | null;
  readonly cancellation_disposition: string | null;
  readonly timeout_disposition: string | null;
}

interface TriggerIdempotencyRow extends JobRow {
  readonly canonical_trigger_input_json: string;
}

interface AttemptRow {
  readonly attempt_id: string;
  readonly job_id: string;
  readonly attempt_number: number;
  readonly ownership_fence: string;
  readonly state: string;
  readonly claimed_at: string;
  readonly finished_at: string | null;
  readonly outcome_code: string | null;
  readonly exit_code: number | null;
  readonly exit_signal: string | null;
  readonly diagnostic: string | null;
  readonly output_capture: number;
  readonly stdout_artifact_id: string;
  readonly stderr_artifact_id: string;
  readonly stdout_bytes: number | null;
  readonly stderr_bytes: number | null;
  readonly result_capture: number;
  readonly result_artifact_id: string | null;
  readonly result_present: number | null;
  readonly result_bytes: number | null;
  readonly result_sha256: string | null;
  readonly artifacts_expire_at: string | null;
  readonly attempt_output_byte_limit: number | null;
  readonly result_artifact_byte_limit: number | null;
}

interface OutputArtifactRow {
  readonly attempt_id: string;
  readonly state: string;
  readonly output_capture: number;
  readonly stdout_artifact_id: string;
  readonly stderr_artifact_id: string;
  readonly stdout_bytes: number | null;
  readonly stderr_bytes: number | null;
  readonly artifacts_expire_at: string | null;
}

interface ArtifactRow {
  readonly artifact_id: string;
  readonly attempt_id: string;
  readonly artifact_kind: "stdout" | "stderr" | "result";
  readonly total_bytes: number;
  readonly sha256: string;
  readonly expires_at: string;
  readonly expired_at: string | null;
}

interface UnknownOutcomeRow {
  readonly attempt_id: string;
  readonly job_id: string;
  readonly unknown_at: string;
  readonly outcome_code: "EXECUTION_OUTCOME_UNKNOWN";
  readonly diagnostic: string;
  readonly termination_evidence: string | null;
}

interface ExecutionHoldRow {
  readonly attempt_id: string;
  readonly job_id: string;
  readonly definition_id: string;
  readonly definition_revision: number;
  readonly concurrency_key: string | null;
  readonly created_at: string;
  readonly released_at: string | null;
  readonly release_reason: string | null;
  readonly duplicate_effects_acknowledged: number;
}

interface LateEvidenceRow {
  readonly attempt_id: string;
  readonly attached_at: string;
  readonly packet_json: string;
}

interface CancellationRow {
  readonly request_id: string;
  readonly attempt_id: string;
  readonly job_id: string;
  readonly ownership_fence: string;
  readonly requested_at: string;
  readonly signal_delivered_at: string | null;
  readonly resolved_at: string | null;
  readonly disposition:
    "requested" | "late" | "cancelled" | "superseded" | "unknown";
}

interface WaitingCancellationRow {
  readonly request_id: string;
  readonly job_id: string;
  readonly requested_at: string;
}

interface ExecutionTimeoutRow {
  readonly request_id: string;
  readonly attempt_id: string;
  readonly job_id: string;
  readonly ownership_fence: string;
  readonly timeout_ms: number;
  readonly started_at: string;
  readonly requested_at: string | null;
  readonly signal_delivered_at: string | null;
  readonly resolved_at: string | null;
  readonly disposition:
    | "pending"
    | "requested"
    | "not_reached"
    | "late"
    | "timed_out"
    | "superseded"
    | "unknown";
  readonly automatic_retry_eligible: number | null;
}

interface AutomaticRetryRow {
  readonly job_id: string;
  readonly failed_attempt_id: string;
  readonly failed_attempt_number: number;
  readonly next_attempt_number: number;
  readonly eligible_at: string;
  readonly delay_ms: number;
  readonly claimed_at: string | null;
}

interface ManualRetryRow {
  readonly recovery_key: string;
  readonly job_id: string;
  readonly attempt_id: string;
  readonly attempt_number: number;
  readonly requested_at: string;
  readonly claimed_at: string | null;
  readonly duplicate_effects_acknowledged: number;
}

interface AttemptFinalizationRow extends AttemptRow {
  readonly definition_id: string;
  readonly definition_revision: number;
  readonly definition_snapshot_json: string;
  readonly job_state: string;
}

export interface ActiveAttemptLease {
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
  readonly leaseHeartbeatAt: string | null;
}

export interface ActiveCancellation {
  readonly requestId: string;
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
  readonly requestedAt: string;
}

export interface ActiveExecutionTimeout {
  readonly requestId: string;
  readonly attemptId: string;
  readonly jobId: string;
  readonly ownershipFence: string;
  readonly timeoutMs: number;
  readonly startedAt: string;
  readonly requestedAt: string | null;
  readonly status: "pending" | "requested";
}

export interface ClaimedAttempt {
  readonly attemptId: string;
  readonly jobId: string;
  readonly definitionId: string;
  readonly definitionRevision: number;
  readonly ownershipFence: string;
  readonly command: DefinitionCommand;
  readonly canonicalTriggerInput: string;
  readonly attemptOutputByteLimit: number;
  readonly resultArtifactByteLimit: number;
  readonly cancellationGraceMs: number;
  readonly leaseHeartbeatMs: number;
  readonly executionTimeoutMs: number | null;
  readonly outputArtifacts: {
    readonly stdout: string;
    readonly stderr: string;
  };
  readonly resultArtifact: string;
}

interface DueOneTimeScheduleRow {
  readonly schedule_id: string;
  readonly schedule_revision: number;
  readonly accounting_frontier_at: string | null;
  readonly label: string | null;
  readonly definition_id: string;
  readonly trigger_input_json: string;
  readonly time_zone: string;
  readonly at_utc: string;
  readonly late_policy: LatePolicy;
}

interface DueRecurringScheduleRow {
  readonly schedule_id: string;
  readonly schedule_revision: number;
  readonly accounting_frontier_at: string | null;
  readonly label: string | null;
  readonly definition_id: string;
  readonly trigger_input_json: string;
  readonly time_zone: string;
  readonly cron: string;
  readonly late_policy: LatePolicy;
}

interface DueScheduleDecisionRow {
  readonly scheduleId: string;
  readonly scheduleRevision: number;
  readonly label: string | null;
  readonly definitionId: string;
  readonly triggerInputJson: string;
  readonly timeZone: string;
  readonly scheduledAt: string;
  readonly localMinute: string;
  readonly latePolicy: LatePolicy;
  readonly oneTime: boolean;
  coalescedByFireOnce: boolean;
}

interface ScheduleOccurrenceRow {
  readonly occurrence_id: string;
  readonly schedule_id: string;
  readonly schedule_revision: number;
  readonly scheduled_at: string;
  readonly local_minute: string;
  readonly accounted_at: string;
  readonly time_zone: string;
  readonly status: string;
  readonly miss_reason: string | null;
  readonly lateness_ms: number;
  readonly job_id: string | null;
  readonly overlap_blocking_job_id: string | null;
  readonly overlap_blocking_job_state: string | null;
  readonly overlap_blocking_execution_hold_attempt_id: string | null;
}

interface ScheduleOverlapBlockerRow {
  readonly job_id: string;
  readonly state: string;
  readonly execution_hold_attempt_id: string | null;
}

interface QueueEventRow {
  readonly event_id: number;
  readonly created_at: string;
  readonly event_code: string;
  readonly definition_id: string | null;
  readonly definition_revision: number | null;
  readonly schedule_id: string | null;
  readonly schedule_revision: number | null;
  readonly occurrence_id: string | null;
  readonly job_id: string | null;
  readonly details_json: string;
}

interface DefinitionRevisionRow {
  readonly definition_id: string;
  readonly revision: number;
  readonly current_revision: number;
  readonly status: string;
  readonly archived_at: string | null;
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

export interface TriggerValidationCursorExpectation {
  readonly definitionRevision: number;
  readonly fingerprint: string;
}

export type TriggerAdmissionResult =
  | { readonly kind: "accepted"; readonly job: DurableJob }
  | {
      readonly kind: "invalid";
      readonly evaluation: TriggerValidationEvaluation;
    };

export interface DefinitionProtectionRequest {
  readonly cursorExpectation?: DefinitionProtectionCursorExpectation;
}

export class DefinitionProtectionError extends QueueDiagnosticError {
  readonly evaluation: DefinitionProtectionEvaluation;

  constructor(
    code: "DEFINITION_IN_USE" | "SCHEDULE_INPUT_INCOMPATIBLE",
    evaluation: DefinitionProtectionEvaluation,
  ) {
    super({
      code,
      message:
        code === "DEFINITION_IN_USE"
          ? "Definition is referenced by enabled Schedules."
          : "Candidate Definition revision is incompatible with enabled Schedules.",
      evidence: {
        operation: evaluation.operation,
        definitionId: evaluation.definitionId,
        currentRevision: evaluation.currentRevision,
        candidateRevision: evaluation.candidateRevision,
        findingCount: evaluation.findings.length,
      },
      nextAction:
        code === "DEFINITION_IN_USE"
          ? "Disable, archive, or retarget every reported Schedule, then retry archiving the Definition."
          : "Repair every reported Schedule input or change the candidate Definition revision, then retry the apply.",
    });
    this.name = "DefinitionProtectionError";
    this.evaluation = evaluation;
  }
}

export interface ScheduleAccountingResult {
  readonly occurrence: ScheduleOccurrence;
  readonly job?: DurableJob;
}

export interface QueueState {
  applyDefinition(
    document: DefinitionApplyDocument,
    protection?: DefinitionProtectionRequest,
  ): DefinitionApplyResult;
  enableDefinition(definitionId: string): DefinitionEnableResult;
  disableDefinition(definitionId: string): DefinitionDisableResult;
  archiveDefinition(
    definitionId: string,
    protection?: DefinitionProtectionRequest,
  ): DefinitionArchiveResult;
  restoreDefinition(definitionId: string): DefinitionRestoreResult;
  applySchedule(document: ScheduleApplyDocument): ScheduleApplyResult;
  enableSchedule(scheduleId: string): ScheduleEnableResult;
  disableSchedule(scheduleId: string): ScheduleDisableResult;
  archiveSchedule(scheduleId: string): ScheduleArchiveResult;
  restoreSchedule(scheduleId: string): ScheduleRestoreResult;
  inspectSchedule(scheduleId: string, revision?: number): ScheduleInspectResult;
  listSchedules(
    limit: number,
    afterScheduleId?: string,
    statuses?: readonly ScheduleListStatus[],
    label?: string,
  ): ScheduleListPage;
  listScheduleRevisions(
    scheduleId: string,
    limit: number,
    afterRevision?: number,
  ): ScheduleRevisionListPage;
  exportSchedule(scheduleId: string, revision?: number): ScheduleApplyExport;
  accountDueSchedules(): readonly ScheduleAccountingResult[];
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
  readDefinitionScheduleReferences(
    definitionId: string,
    revision?: number,
  ): DefinitionScheduleReferenceEvaluation;
  readDefinitionReadiness(
    definitionId: string,
    revision?: number,
  ): DefinitionReadinessEvaluation;
  readAllDefinitionReadiness(): readonly DefinitionReadinessEvaluation[];
  triggerJob(
    definitionId: string,
    idempotencyKey: string,
    input: unknown,
    label?: string,
    cursorExpectation?: TriggerValidationCursorExpectation,
  ): TriggerAdmissionResult;
  listJobs(
    limit: number,
    cursor?: JobListCursor,
    states?: readonly JobState[],
    concurrencyKey?: string,
    label?: string,
  ): JobListPage;
  inspectJob(jobId: string): JobInspection;
  retryJob(
    jobId: string,
    recoveryKey: string,
    acknowledgeDuplicateEffects: boolean,
  ): ManualRetryResult;
  requestCancellation(jobId: string): CancellationRequestResult;
  releaseExecutionHold(jobId: string): ExecutionHoldReleaseResult;
  readOutput(artifactId: string, cursor: number): OutputReadResult;
  readStatusSummary(): QueueStatusSummary;
  claimNextQueuedJob(): ClaimedAttempt | undefined;
  listActiveAttemptLeases(): readonly ActiveAttemptLease[];
  listActiveCancellations(): readonly ActiveCancellation[];
  listActiveExecutionTimeouts(): readonly ActiveExecutionTimeout[];
  requestExecutionTimeout(attemptId: string, ownershipFence: string): boolean;
  listActiveExecutionHolds(): readonly ExecutionHold[];
  heartbeatAttemptLease(attemptId: string, ownershipFence: string): boolean;
  reconcileAttemptUnknown(
    attemptId: string,
    ownershipFence: string,
    terminationEvidence?: "host_reboot",
  ): boolean;
  reconcileCancellationUnknown(
    acknowledgement: AttemptCancellationControlAcknowledgement,
  ): boolean;
  reconcileExecutionTimeoutUnknown(
    acknowledgement: AttemptExecutionTimeoutControlAcknowledgement,
  ): boolean;
  finalizeAttempt(
    packet: TerminalAttemptPacket,
  ):
    | "finalized"
    | "late-evidence"
    | "already-finalized"
    | "retryable"
    | "ignored";
  reconcileInterruptedArtifactCollection(): Promise<ArtifactCollectionResult>;
  collectExpiredArtifacts(): Promise<ArtifactCollectionResult>;
  catchUpEvents(
    limit: number,
    cursor?: QueueEventCursor,
  ): QueueEventCatchUpBatch;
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

function missingJob(jobId: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "JOB_NOT_FOUND",
    message: "Job does not exist.",
    evidence: { jobId },
    nextAction:
      "Use a Job identity returned by Trigger or inspect Queue events.",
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

function missingSchedule(scheduleId: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_NOT_FOUND",
    message: "Schedule does not exist.",
    evidence: { scheduleId },
    nextAction:
      "Create a Schedule without scheduleId, or use a known Schedule identity.",
  });
}

function missingScheduleRevision(
  scheduleId: string,
  revision: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_REVISION_NOT_FOUND",
    message: "Requested Schedule revision does not exist.",
    evidence: { scheduleId, revision },
    nextAction:
      "Inspect the Schedule revision list and request a valid revision.",
  });
}

function scheduleCompleted(
  scheduleId: string,
  currentRevision: number,
  operation: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_COMPLETED",
    message: "One-time Schedule is already completed.",
    evidence: { scheduleId, currentRevision, operation },
    nextAction:
      "Inspect the completed Schedule and create a new Schedule for another intended instant.",
  });
}

function conflictingScheduleUpdate(
  scheduleId: string,
  currentRevision: number,
  baseRevision: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_UPDATE_REJECTED",
    message: "Schedule apply was rejected due to stale base revision.",
    evidence: { scheduleId, currentRevision, baseRevision },
    nextAction:
      "Read the latest Schedule revision and reapply with that base revision.",
  });
}

function scheduleDefinitionMissing(
  definitionId: string,
  operation: "schedule apply" | "schedule enable",
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_DEFINITION_NOT_FOUND",
    message: "Schedule references a Definition that does not exist.",
    evidence: { definitionId, operation },
    nextAction:
      "Create the referenced Definition or update the Schedule to a known stable Definition identity, then retry.",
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

function parseScheduleStatus(
  value: unknown,
  archivedAt: unknown,
  path: string,
  completedAt: unknown = null,
): ScheduleStatus {
  if (archivedAt !== null) {
    if (value !== "disabled" || typeof archivedAt !== "string") {
      throw malformedDefinitionState(
        path,
        "archived Schedule must retain disabled status and an archive instant",
      );
    }
    parseExactUtcInstant(archivedAt, "schedule/archivedAt");
    return "archived";
  }
  if (completedAt !== null) {
    if (value !== "disabled" || typeof completedAt !== "string") {
      throw malformedDefinitionState(
        path,
        "completed Schedule must retain disabled admission status and a completion instant",
      );
    }
    parseExactUtcInstant(completedAt, "schedule/completedAt");
    return "completed";
  }
  if (value === "disabled" || value === "enabled") return value;
  throw malformedDefinitionState(
    path,
    "expected disabled or enabled Schedule admission status",
  );
}

function parseDefinitionStatus(
  value: unknown,
  archivedAt: unknown,
  path: string,
): DefinitionStatus {
  if (archivedAt !== null) {
    if (value !== "disabled" || typeof archivedAt !== "string") {
      throw malformedDefinitionState(
        path,
        "archived Definition must retain disabled admission status and an archive instant",
      );
    }
    parseExactUtcInstant(archivedAt, "archivedAt");
    return "archived";
  }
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
    status: parseDefinitionStatus(row.status, row.archived_at, "status"),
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

function parseOccurrenceMissReason(
  value: unknown,
): ScheduleOccurrenceMissReason | null {
  if (value === null) return null;
  if (
    value === "definition_disabled" ||
    value === "late_policy_skip" ||
    value === "late_policy_coalesced" ||
    value === "trigger_input_invalid" ||
    value === "trigger_input_too_large"
  ) {
    return value;
  }
  throw malformedDefinitionState(
    "schedule/occurrence/missReason",
    "unknown missed Occurrence reason",
  );
}

function durableScheduleOverlapBlocker(
  row: ScheduleOverlapBlockerRow,
): ScheduleOverlapBlocker {
  const state = row.state;
  if (
    state !== "queued" &&
    state !== "running" &&
    state !== "retry_wait" &&
    state !== "cancel_requested" &&
    state !== "unknown"
  ) {
    throw malformedDefinitionState(
      "schedule/overlapBlocker/state",
      "Schedule overlap blocker has an ineligible Job state",
    );
  }
  if (
    row.job_id.length === 0 ||
    (state === "unknown") !== (row.execution_hold_attempt_id !== null)
  ) {
    throw malformedDefinitionState(
      "schedule/overlapBlocker",
      "Schedule overlap blocker evidence is inconsistent",
    );
  }
  return {
    jobId: row.job_id,
    state,
    executionHold:
      row.execution_hold_attempt_id === null
        ? null
        : { attemptId: row.execution_hold_attempt_id },
  };
}

function durableScheduleOccurrence(
  row: ScheduleOccurrenceRow,
): ScheduleOccurrence {
  const status = row.status;
  const missReason = parseOccurrenceMissReason(row.miss_reason);
  const scheduledAt = parseExactUtcInstant(
    row.scheduled_at,
    "schedule/occurrence/scheduledAt",
  );
  const hasNoOverlapBlocker =
    row.overlap_blocking_job_id === null &&
    row.overlap_blocking_job_state === null &&
    row.overlap_blocking_execution_hold_attempt_id === null;
  const hasCompleteOverlapBlocker =
    row.overlap_blocking_job_id !== null &&
    row.overlap_blocking_job_state !== null;
  if (
    (status !== "fired" &&
      status !== "missed" &&
      status !== "overlap_skipped") ||
    (status === "fired" &&
      (missReason !== null || row.job_id === null || !hasNoOverlapBlocker)) ||
    (status === "missed" &&
      (missReason === null || row.job_id !== null || !hasNoOverlapBlocker)) ||
    (status === "overlap_skipped" &&
      (missReason !== null ||
        row.job_id !== null ||
        !hasCompleteOverlapBlocker)) ||
    !Number.isSafeInteger(row.lateness_ms) ||
    row.lateness_ms < 0 ||
    scheduleCalendarMinuteAt(Date.parse(scheduledAt), row.time_zone)
      .localMinute !== row.local_minute
  ) {
    throw malformedDefinitionState(
      "schedule/occurrence",
      "Occurrence decision evidence is inconsistent",
    );
  }
  return {
    occurrenceId: row.occurrence_id,
    scheduleId: row.schedule_id,
    scheduleRevision: parsePositiveSafeInteger(
      row.schedule_revision,
      "schedule/occurrence/scheduleRevision",
    ),
    scheduledAt,
    localMinute: row.local_minute,
    accountedAt: parseExactUtcInstant(
      row.accounted_at,
      "schedule/occurrence/accountedAt",
    ),
    timeZone: row.time_zone,
    status,
    missReason,
    latenessMs: row.lateness_ms,
    jobId: row.job_id,
    overlapBlocker:
      status !== "overlap_skipped"
        ? null
        : durableScheduleOverlapBlocker({
            job_id: row.overlap_blocking_job_id as string,
            state: row.overlap_blocking_job_state as string,
            execution_hold_attempt_id:
              row.overlap_blocking_execution_hold_attempt_id,
          }),
  };
}

function scheduleCompletion(
  row: ScheduleCompletionColumns & { readonly schedule_id: string },
): ScheduleCompletion | null {
  if (row.completed_at === null && row.completion_occurrence_id === null) {
    return null;
  }
  if (
    row.completed_at === null ||
    row.completion_occurrence_id === null ||
    row.occurrence_schedule_id === null ||
    row.occurrence_schedule_revision === null ||
    row.occurrence_scheduled_at === null ||
    row.occurrence_local_minute === null ||
    row.occurrence_accounted_at === null ||
    row.occurrence_time_zone === null ||
    row.occurrence_status === null ||
    row.occurrence_lateness_ms === null
  ) {
    throw malformedDefinitionState(
      "schedule/completion",
      "Schedule completion evidence is incomplete",
    );
  }
  return {
    completedAt: parseExactUtcInstant(row.completed_at, "schedule/completedAt"),
    occurrence: durableScheduleOccurrence({
      occurrence_id: row.completion_occurrence_id,
      schedule_id: row.occurrence_schedule_id,
      schedule_revision: row.occurrence_schedule_revision,
      scheduled_at: row.occurrence_scheduled_at,
      local_minute: row.occurrence_local_minute,
      accounted_at: row.occurrence_accounted_at,
      time_zone: row.occurrence_time_zone,
      status: row.occurrence_status,
      miss_reason: row.occurrence_miss_reason,
      lateness_ms: row.occurrence_lateness_ms,
      job_id: row.occurrence_job_id,
      overlap_blocking_job_id: row.occurrence_overlap_blocking_job_id,
      overlap_blocking_job_state: row.occurrence_overlap_blocking_job_state,
      overlap_blocking_execution_hold_attempt_id:
        row.occurrence_overlap_blocking_execution_hold_attempt_id,
    }),
  };
}

function inspectScheduleRevisionRow(
  row: ScheduleRevisionRow,
): ScheduleInspectResult {
  const triggerInput = parseJsonText(
    row.trigger_input_json,
    "schedule/triggerInput",
  );
  if (canonicalJson(triggerInput) !== row.trigger_input_json) {
    throw malformedDefinitionState(
      "schedule/triggerInput",
      "expected canonical OMQueue JSON",
    );
  }
  const validRule =
    (row.schedule_kind === "at" && row.at_utc !== null && row.cron === null) ||
    (row.schedule_kind === "cron" && row.cron !== null && row.at_utc === null);
  if (!validRule) {
    throw malformedDefinitionState(
      "schedule/rule",
      "invalid Schedule rule association",
    );
  }

  const storedPayload = {
    ...(row.label === null ? {} : { label: row.label }),
    definitionId: row.definition_id,
    triggerInput,
    timeZone: row.time_zone,
    ...(row.at_utc === null ? {} : { at: row.at_utc }),
    ...(row.cron === null ? {} : { cron: row.cron }),
    latePolicy: row.late_policy,
  };
  let payload: ScheduleApplyPayload;
  try {
    payload = extractSchedulePayload(parseScheduleApplyPayload(storedPayload));
  } catch {
    throw malformedDefinitionState(
      "schedule/revision",
      "stored Schedule revision is invalid",
    );
  }
  if (
    canonicalScheduleApplyPayload(payload) !== canonicalJson(storedPayload) ||
    hashScheduleApplyPayload(payload) !== row.schedule_snapshot_hash
  ) {
    throw malformedDefinitionState(
      "schedule/revision",
      "stored Schedule revision is not canonical or its hash does not match",
    );
  }

  return {
    scheduleId: row.schedule_id,
    revision: parsePositiveSafeInteger(row.revision, "schedule/revision"),
    currentRevision: parsePositiveSafeInteger(
      row.current_revision,
      "schedule/currentRevision",
    ),
    status: parseScheduleStatus(
      row.status,
      row.archived_at,
      "schedule/status",
      row.completed_at,
    ),
    createdAt: parseExactUtcInstant(row.created_at, "schedule/createdAt"),
    completion: scheduleCompletion(row),
    ...payload,
  };
}

function schedulePayload(
  schedule: ScheduleInspectResult,
): ScheduleApplyPayload {
  return {
    ...(schedule.label === undefined ? {} : { label: schedule.label }),
    definitionId: schedule.definitionId,
    triggerInput: schedule.triggerInput,
    timeZone: schedule.timeZone,
    ...(schedule.at === undefined ? {} : { at: schedule.at }),
    ...(schedule.cron === undefined ? {} : { cron: schedule.cron }),
    latePolicy: schedule.latePolicy,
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

function parseJobState(value: unknown): JobState {
  if (
    value === "queued" ||
    value === "running" ||
    value === "retry_wait" ||
    value === "succeeded" ||
    value === "failed" ||
    value === "cancel_requested" ||
    value === "cancelled" ||
    value === "unknown"
  ) {
    return value;
  }
  throw malformedDefinitionState("job/state", "unknown public Job state");
}

function parseExactUtcInstant(value: string, path: string): string {
  if (
    Number.isNaN(Date.parse(value)) ||
    new Date(value).toISOString() !== value
  ) {
    throw malformedDefinitionState(path, "expected exact UTC instant");
  }
  return value;
}

function jobTriggerInput(row: JobRow): unknown {
  const triggerInput = parseJsonText(
    row.trigger_input_json,
    "job/triggerInput",
  );
  if (canonicalJson(triggerInput) !== row.trigger_input_json) {
    throw malformedDefinitionState(
      "job/triggerInput",
      "expected canonical OMQueue JSON",
    );
  }
  return triggerInput;
}

function durableJob(row: JobRow): DurableJob {
  jobTriggerInput(row);

  let snapshot: DefinitionApplyDocument;
  try {
    snapshot = parseDefinitionApplyPayload(
      parseJsonText(row.definition_snapshot_json, "job/definitionSnapshot"),
    );
  } catch {
    throw malformedDefinitionState(
      "job/definitionSnapshot",
      "invalid Definition snapshot",
    );
  }
  if (
    snapshot.definitionId !== undefined ||
    snapshot.baseRevision !== undefined
  ) {
    throw malformedDefinitionState(
      "job/definitionSnapshot",
      "snapshot contains apply identity fields",
    );
  }
  const payload = extractDefinitionPayload(snapshot);
  if (
    canonicalDefinitionApplyPayload(payload) !== row.definition_snapshot_json
  ) {
    throw malformedDefinitionState(
      "job/definitionSnapshot",
      "expected canonical OMQueue JSON",
    );
  }

  const manualOrigin =
    row.schedule_id === null &&
    row.schedule_revision === null &&
    row.occurrence_id === null &&
    row.occurrence_scheduled_at === null &&
    row.occurrence_local_minute === null &&
    row.occurrence_time_zone === null &&
    row.occurrence_lateness_ms === null;
  const scheduleOrigin =
    row.schedule_id !== null &&
    row.schedule_revision !== null &&
    row.occurrence_id !== null &&
    row.occurrence_scheduled_at !== null &&
    row.occurrence_local_minute !== null &&
    row.occurrence_time_zone !== null &&
    row.occurrence_lateness_ms !== null;
  if (!manualOrigin && !scheduleOrigin) {
    throw malformedDefinitionState(
      "job/origin",
      "Job Schedule origin evidence is incomplete",
    );
  }

  if (row.label !== null && labelValidationFailure(row.label) !== undefined) {
    throw malformedDefinitionState("job/label", "invalid persisted Job Label");
  }

  return {
    jobId: row.job_id,
    definitionId: row.definition_id,
    definitionRevision: parsePositiveSafeInteger(
      row.definition_revision,
      "job/definitionRevision",
    ),
    ...(row.label === null ? {} : { label: row.label }),
    origin: manualOrigin
      ? { kind: "manual" }
      : {
          kind: "schedule",
          scheduleId: row.schedule_id as string,
          scheduleRevision: parsePositiveSafeInteger(
            row.schedule_revision,
            "job/origin/scheduleRevision",
          ),
          occurrenceId: row.occurrence_id as string,
          scheduledAt: parseExactUtcInstant(
            row.occurrence_scheduled_at as string,
            "job/origin/scheduledAt",
          ),
          localMinute: row.occurrence_local_minute as string,
          timeZone: row.occurrence_time_zone as string,
          latenessMs: row.occurrence_lateness_ms as number,
        },
    state: parseJobState(row.state),
    createdAt: parseExactUtcInstant(row.created_at, "job/createdAt"),
    queuedAt: parseExactUtcInstant(row.queued_at, "job/queuedAt"),
    triggerInputBytes: Buffer.byteLength(row.trigger_input_json, "utf8"),
    triggerInputSha256: hashUtf8(row.trigger_input_json),
    definitionSnapshotSha256: hashUtf8(row.definition_snapshot_json),
  };
}

function parseAttemptState(value: unknown): AttemptState {
  if (value === "running" || value === "succeeded" || value === "failed") {
    return value;
  }
  throw malformedDefinitionState("attempt/state", "unknown Attempt state");
}

function parseAttemptOutcomeCode(value: unknown): AttemptOutcomeCode {
  if (
    value === "COMMAND_SUCCEEDED" ||
    value === "COMMAND_EXITED_NONZERO" ||
    value === "COMMAND_TERMINATED_BY_SIGNAL" ||
    value === "COMMAND_START_FAILED" ||
    value === "OUTPUT_LIMIT_EXCEEDED" ||
    value === "RESULT_LIMIT_EXCEEDED" ||
    value === "RESULT_PUBLICATION_INVALID"
  ) {
    return value;
  }
  throw malformedDefinitionState(
    "attempt/outcomeCode",
    "unknown Attempt outcome",
  );
}

function parseOutputCapture(value: unknown): 0 | 1 {
  if (value === 0 || value === 1) return value;
  throw malformedDefinitionState(
    "attempt/outputCapture",
    "expected legacy or active Output capture marker",
  );
}

function parseOutputArtifactId(value: unknown, path: string): string {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    Buffer.byteLength(value, "utf8") > 256
  ) {
    throw malformedDefinitionState(path, "expected bounded artifact identity");
  }
  return value;
}

function durableJobListLatestAttempt(
  row: JobListRow,
): JobListLatestAttempt | null {
  if (row.attempt_id === null) {
    if (
      row.attempt_number !== null ||
      row.attempt_state !== null ||
      row.attempt_claimed_at !== null ||
      row.attempt_finished_at !== null ||
      row.attempt_outcome_code !== null ||
      row.stdout_artifact_id !== null ||
      row.stderr_artifact_id !== null ||
      row.result_artifact_id !== null ||
      row.result_present !== null ||
      row.unknown_at !== null ||
      row.cancellation_disposition !== null ||
      row.timeout_disposition !== null
    ) {
      throw malformedDefinitionState(
        "jobList/latestAttempt",
        "Attempt evidence exists without an Attempt identity",
      );
    }
    return null;
  }

  const attemptNumber = parsePositiveSafeInteger(
    row.attempt_number,
    "jobList/latestAttempt/attemptNumber",
  );
  const persistedState = parseAttemptState(row.attempt_state);
  const claimedAt = parseExactUtcInstant(
    row.attempt_claimed_at as string,
    "jobList/latestAttempt/claimedAt",
  );
  const stdoutArtifactId = parseOutputArtifactId(
    row.stdout_artifact_id,
    "jobList/latestAttempt/stdoutArtifactId",
  );
  const stderrArtifactId = parseOutputArtifactId(
    row.stderr_artifact_id,
    "jobList/latestAttempt/stderrArtifactId",
  );
  if (stdoutArtifactId === stderrArtifactId) {
    throw malformedDefinitionState(
      "jobList/latestAttempt",
      "stdout and stderr must use separate artifacts",
    );
  }

  let state: AttemptState = persistedState;
  let finishedAt: string | undefined;
  let outcomeCode: AttemptOutcomeCode | undefined;
  if (row.unknown_at !== null) {
    state = "unknown";
    finishedAt = parseExactUtcInstant(
      row.unknown_at,
      "jobList/latestAttempt/finishedAt",
    );
    outcomeCode = "EXECUTION_OUTCOME_UNKNOWN";
  } else if (persistedState !== "running") {
    finishedAt = parseExactUtcInstant(
      row.attempt_finished_at as string,
      "jobList/latestAttempt/finishedAt",
    );
    if (row.timeout_disposition === "timed_out") {
      state = "timed_out";
      outcomeCode = "EXECUTION_TIMED_OUT";
    } else if (row.cancellation_disposition === "cancelled") {
      state = "cancelled";
      outcomeCode = "CANCELLATION_CONFIRMED";
    } else {
      outcomeCode = parseAttemptOutcomeCode(row.attempt_outcome_code);
    }
  } else if (
    row.attempt_finished_at !== null ||
    row.attempt_outcome_code !== null ||
    row.result_present !== null
  ) {
    throw malformedDefinitionState(
      "jobList/latestAttempt",
      "running Attempt contains terminal evidence",
    );
  }

  let resultArtifactId: string | undefined;
  if (persistedState !== "running") {
    const resultPresent = parseCaptureMarker(
      row.result_present,
      "jobList/latestAttempt/resultPresent",
    );
    if (resultPresent === 1) {
      resultArtifactId = parseOutputArtifactId(
        row.result_artifact_id,
        "jobList/latestAttempt/resultArtifactId",
      );
    }
  }

  return {
    attemptId: row.attempt_id,
    attemptNumber,
    state,
    claimedAt,
    ...(finishedAt === undefined ? {} : { finishedAt }),
    ...(outcomeCode === undefined ? {} : { outcomeCode }),
    stdoutArtifactId,
    stderrArtifactId,
    ...(resultArtifactId === undefined ? {} : { resultArtifactId }),
  };
}

function parseOutputBytes(value: unknown, path: string): number {
  if (!Number.isSafeInteger(value) || (value as number) < 0) {
    throw malformedDefinitionState(
      path,
      "expected non-negative safe integer byte count",
    );
  }
  return value as number;
}

function parseCaptureMarker(value: unknown, path: string): 0 | 1 {
  if (value === 0 || value === 1) return value;
  throw malformedDefinitionState(
    path,
    "expected legacy or active capture marker",
  );
}

function parseArtifactRow(row: ArtifactRow): ArtifactRow {
  parseOutputArtifactId(row.artifact_id, "attempt/artifact/artifactId");
  parseOutputBytes(row.total_bytes, "attempt/artifact/totalBytes");
  if (!/^[0-9a-f]{64}$/u.test(row.sha256)) {
    throw malformedDefinitionState(
      "attempt/artifact/sha256",
      "expected lowercase SHA-256 digest",
    );
  }
  parseExactUtcInstant(row.expires_at, "attempt/artifact/expiresAt");
  if (row.expired_at !== null) {
    parseExactUtcInstant(row.expired_at, "attempt/artifact/expiredAt");
  }
  return row;
}

function retentionView(
  artifact: ArtifactRow | undefined,
  fallbackSha256: string | null,
  fallbackExpiresAt: string | null,
): ArtifactRetentionView {
  if (artifact !== undefined) {
    parseArtifactRow(artifact);
    return {
      availability: artifact.expired_at === null ? "available" : "expired",
      sha256: artifact.sha256,
      expiresAt: artifact.expires_at,
      expiredAt: artifact.expired_at,
    };
  }
  return {
    availability: "available",
    sha256: fallbackSha256,
    expiresAt:
      fallbackExpiresAt === null
        ? null
        : parseExactUtcInstant(fallbackExpiresAt, "attempt/artifact/expiresAt"),
    expiredAt: null,
  };
}

function durableResult(
  row: AttemptRow,
  artifact: ArtifactRow | undefined,
): ResultArtifactView | null {
  const capture = parseCaptureMarker(
    row.result_capture,
    "attempt/result/capture",
  );
  if (
    (capture === 0 && row.result_artifact_id !== null) ||
    (capture === 1 && row.result_artifact_id === null)
  ) {
    throw malformedDefinitionState(
      "attempt/result/artifactId",
      "Result capture and artifact association are inconsistent",
    );
  }
  if (row.result_artifact_id !== null) {
    parseOutputArtifactId(row.result_artifact_id, "attempt/result/artifactId");
  }
  if (row.state === "running") {
    if (
      row.result_present !== null ||
      row.result_bytes !== null ||
      row.result_sha256 !== null
    ) {
      throw malformedDefinitionState(
        "attempt/result",
        "running Attempt contains terminal Result metadata",
      );
    }
    return null;
  }
  const present = parseCaptureMarker(
    row.result_present,
    "attempt/result/present",
  );
  if (present === 0) {
    if (row.result_bytes !== null || row.result_sha256 !== null) {
      throw malformedDefinitionState(
        "attempt/result",
        "absent Result contains artifact metadata",
      );
    }
    return null;
  }
  if (
    capture !== 1 ||
    row.result_artifact_id === null ||
    row.result_bytes === null ||
    row.result_sha256 === null ||
    !/^[0-9a-f]{64}$/u.test(row.result_sha256) ||
    row.artifacts_expire_at === null
  ) {
    throw malformedDefinitionState(
      "attempt/result",
      "published Result metadata is incomplete",
    );
  }
  const totalBytes = parseOutputBytes(
    row.result_bytes,
    "attempt/result/totalBytes",
  );
  if (
    artifact !== undefined &&
    (artifact.artifact_kind !== "result" ||
      artifact.artifact_id !== row.result_artifact_id ||
      artifact.total_bytes !== totalBytes ||
      artifact.sha256 !== row.result_sha256)
  ) {
    throw malformedDefinitionState(
      "attempt/result",
      "Result retention metadata is inconsistent",
    );
  }
  const retention = retentionView(
    artifact,
    row.result_sha256,
    row.artifacts_expire_at,
  );
  return {
    artifactId: row.result_artifact_id,
    totalBytes,
    sha256: row.result_sha256,
    availability: retention.availability,
    expiresAt: retention.expiresAt as string,
    expiredAt: retention.expiredAt,
  };
}

function durableWaitingCancellation(
  row: WaitingCancellationRow,
): CancellationRequest {
  const requestedAt = parseExactUtcInstant(
    row.requested_at,
    "cancellation/requestedAt",
  );
  return {
    requestId: row.request_id,
    attemptId: null,
    jobId: row.job_id,
    requestedAt,
    status: "cancelled",
    signalDeliveredAt: null,
    resolvedAt: requestedAt,
  };
}

function durableCancellation(row: CancellationRow): CancellationRequest {
  if (
    row.disposition !== "requested" &&
    row.disposition !== "late" &&
    row.disposition !== "cancelled" &&
    row.disposition !== "superseded" &&
    row.disposition !== "unknown"
  ) {
    throw malformedDefinitionState(
      "cancellation/status",
      "unknown Cancellation disposition",
    );
  }
  return {
    requestId: row.request_id,
    attemptId: row.attempt_id,
    jobId: row.job_id,
    requestedAt: parseExactUtcInstant(
      row.requested_at,
      "cancellation/requestedAt",
    ),
    status: row.disposition,
    signalDeliveredAt:
      row.signal_delivered_at === null
        ? null
        : parseExactUtcInstant(
            row.signal_delivered_at,
            "cancellation/signalDeliveredAt",
          ),
    resolvedAt:
      row.resolved_at === null
        ? null
        : parseExactUtcInstant(row.resolved_at, "cancellation/resolvedAt"),
  };
}

function durableAutomaticRetry(row: AutomaticRetryRow): AutomaticRetry {
  const failedAttemptNumber = parsePositiveSafeInteger(
    row.failed_attempt_number,
    "automaticRetry/failedAttemptNumber",
  );
  const nextAttemptNumber = parsePositiveSafeInteger(
    row.next_attempt_number,
    "automaticRetry/nextAttemptNumber",
  );
  if (nextAttemptNumber !== failedAttemptNumber + 1) {
    throw malformedDefinitionState(
      "automaticRetry/nextAttemptNumber",
      "expected the next immutable Attempt number",
    );
  }
  return {
    failedAttemptId: row.failed_attempt_id,
    failedAttemptNumber,
    nextAttemptNumber,
    eligibleAt: parseExactUtcInstant(
      row.eligible_at,
      "automaticRetry/eligibleAt",
    ),
    delayMs: parsePositiveSafeInteger(row.delay_ms, "automaticRetry/delayMs"),
    claimedAt:
      row.claimed_at === null
        ? null
        : parseExactUtcInstant(row.claimed_at, "automaticRetry/claimedAt"),
  };
}

function durableManualRetry(row: ManualRetryRow): ManualRetry {
  return {
    attemptId: row.attempt_id,
    attemptNumber: parsePositiveSafeInteger(
      row.attempt_number,
      "manualRetry/attemptNumber",
    ),
    requestedAt: parseExactUtcInstant(
      row.requested_at,
      "manualRetry/requestedAt",
    ),
    claimedAt:
      row.claimed_at === null
        ? null
        : parseExactUtcInstant(row.claimed_at, "manualRetry/claimedAt"),
    duplicateEffectsAcknowledged: row.duplicate_effects_acknowledged === 1,
  };
}

function durableExecutionTimeout(row: ExecutionTimeoutRow): ExecutionTimeout {
  if (
    row.disposition !== "pending" &&
    row.disposition !== "requested" &&
    row.disposition !== "not_reached" &&
    row.disposition !== "late" &&
    row.disposition !== "timed_out" &&
    row.disposition !== "superseded" &&
    row.disposition !== "unknown"
  ) {
    throw malformedDefinitionState(
      "executionTimeout/status",
      "unknown Execution timeout disposition",
    );
  }
  return {
    requestId: row.request_id,
    attemptId: row.attempt_id,
    jobId: row.job_id,
    timeoutMs: parsePositiveSafeInteger(
      row.timeout_ms,
      "executionTimeout/timeoutMs",
    ),
    startedAt: parseExactUtcInstant(
      row.started_at,
      "executionTimeout/startedAt",
    ),
    requestedAt:
      row.requested_at === null
        ? null
        : parseExactUtcInstant(
            row.requested_at,
            "executionTimeout/requestedAt",
          ),
    status: row.disposition,
    signalDeliveredAt:
      row.signal_delivered_at === null
        ? null
        : parseExactUtcInstant(
            row.signal_delivered_at,
            "executionTimeout/signalDeliveredAt",
          ),
    resolvedAt:
      row.resolved_at === null
        ? null
        : parseExactUtcInstant(row.resolved_at, "executionTimeout/resolvedAt"),
    automaticRetryEligible:
      row.automatic_retry_eligible === null
        ? null
        : row.automatic_retry_eligible === 1,
  };
}

function durableExecutionHold(row: ExecutionHoldRow): ExecutionHold {
  const releaseReason = row.release_reason;
  if (
    releaseReason !== null &&
    releaseReason !== "late_terminal_evidence" &&
    releaseReason !== "duplicate_effects_acknowledged"
  ) {
    throw malformedDefinitionState(
      "executionHold/releaseReason",
      "unknown release reason",
    );
  }
  return {
    attemptId: row.attempt_id,
    jobId: row.job_id,
    definitionId: row.definition_id,
    definitionRevision: parsePositiveSafeInteger(
      row.definition_revision,
      "executionHold/definitionRevision",
    ),
    concurrencyKey: row.concurrency_key,
    status: row.released_at === null ? "active" : "released",
    createdAt: parseExactUtcInstant(row.created_at, "executionHold/createdAt"),
    releasedAt:
      row.released_at === null
        ? null
        : parseExactUtcInstant(row.released_at, "executionHold/releasedAt"),
    releaseReason,
    duplicateEffectsAcknowledged: row.duplicate_effects_acknowledged === 1,
  };
}

function durableLateEvidence(
  row: LateEvidenceRow,
  artifacts: ReadonlyMap<string, ArtifactRow>,
): LateTerminalEvidence {
  const packet = JSON.parse(row.packet_json) as TerminalAttemptPacket;
  const retainedArtifact = (
    reference: { readonly artifactId: string; readonly totalBytes: number },
    kind: ArtifactRow["artifact_kind"],
  ): ArtifactRow => {
    const artifact = artifacts.get(reference.artifactId);
    if (
      artifact === undefined ||
      artifact.artifact_kind !== kind ||
      artifact.total_bytes !== reference.totalBytes
    ) {
      throw malformedDefinitionState(
        "attempt/lateEvidence/artifact",
        "late evidence retention metadata is incomplete",
      );
    }
    return parseArtifactRow(artifact);
  };
  const output =
    packet.output === undefined
      ? null
      : {
          stdout: (() => {
            const artifact = retainedArtifact(packet.output!.stdout, "stdout");
            return {
              artifactId: artifact.artifact_id,
              totalBytes: artifact.total_bytes,
              ...retentionView(artifact, artifact.sha256, artifact.expires_at),
            };
          })(),
          stderr: (() => {
            const artifact = retainedArtifact(packet.output!.stderr, "stderr");
            return {
              artifactId: artifact.artifact_id,
              totalBytes: artifact.total_bytes,
              ...retentionView(artifact, artifact.sha256, artifact.expires_at),
            };
          })(),
        };
  const result =
    packet.result === undefined || packet.result === null
      ? null
      : (() => {
          const artifact = retainedArtifact(packet.result!, "result");
          return {
            ...packet.result!,
            availability:
              artifact.expired_at === null ? "available" : "expired",
            expiresAt: artifact.expires_at,
            expiredAt: artifact.expired_at,
          } as const;
        })();
  return {
    attachedAt: parseExactUtcInstant(
      row.attached_at,
      "attempt/lateEvidence/attachedAt",
    ),
    finishedAt: packet.finishedAt,
    outcome: {
      code: packet.outcomeCode,
      diagnostic: packet.diagnostic,
      exitCode: packet.exitCode,
      exitSignal: packet.exitSignal,
    },
    output,
    result,
  };
}

function durableAttempt(
  row: AttemptRow,
  stateRoot: string,
  artifacts: ReadonlyMap<string, ArtifactRow>,
  unknown?: UnknownOutcomeRow,
  lateEvidence?: LateEvidenceRow,
  cancellation?: CancellationRow,
  executionTimeout?: ExecutionTimeoutRow,
): DurableAttempt {
  const state =
    unknown === undefined ? parseAttemptState(row.state) : "unknown";
  const attemptId = row.attempt_id;
  const jobId = row.job_id;
  const attemptNumber = parsePositiveSafeInteger(
    row.attempt_number,
    "attempt/attemptNumber",
  );
  const claimedAt = parseExactUtcInstant(row.claimed_at, "attempt/claimedAt");
  const outputCapture = parseOutputCapture(row.output_capture);
  const stdoutArtifactId = parseOutputArtifactId(
    row.stdout_artifact_id,
    "attempt/output/stdout/artifactId",
  );
  const stderrArtifactId = parseOutputArtifactId(
    row.stderr_artifact_id,
    "attempt/output/stderr/artifactId",
  );
  if (stdoutArtifactId === stderrArtifactId) {
    throw malformedDefinitionState(
      "attempt/output",
      "stdout and stderr must use separate artifacts",
    );
  }
  const terminalStdoutBytes =
    row.stdout_bytes === null
      ? null
      : parseOutputBytes(row.stdout_bytes, "attempt/output/stdout/totalBytes");
  const terminalStderrBytes =
    row.stderr_bytes === null
      ? null
      : parseOutputBytes(row.stderr_bytes, "attempt/output/stderr/totalBytes");
  const result = durableResult(
    row,
    row.result_artifact_id === null
      ? undefined
      : artifacts.get(row.result_artifact_id),
  );
  const outputView = (
    artifactId: string,
    terminalBytes: number | null,
    kind: "stdout" | "stderr",
  ): OutputView => {
    const artifact = artifacts.get(artifactId);
    if (
      artifact !== undefined &&
      (artifact.artifact_kind !== kind ||
        (terminalBytes !== null && artifact.total_bytes !== terminalBytes))
    ) {
      throw malformedDefinitionState(
        `attempt/output/${kind}`,
        "Output retention metadata is inconsistent",
      );
    }
    if (artifact?.expired_at !== null && artifact?.expired_at !== undefined) {
      return expiredOutputView(
        artifact.artifact_id,
        artifact.total_bytes,
        artifact.sha256,
        artifact.expires_at,
        artifact.expired_at,
      );
    }
    let digest = artifact?.sha256 ?? null;
    if (
      digest === null &&
      terminalBytes !== null &&
      row.artifacts_expire_at !== null
    ) {
      digest = inspectOutputArtifact(
        stateRoot,
        artifactId,
        terminalBytes,
        outputCapture === 0,
      ).sha256;
    }
    return readOutputView(
      stateRoot,
      artifactId,
      terminalBytes,
      outputCapture === 0,
      retentionView(artifact, digest, row.artifacts_expire_at),
    );
  };
  const output = {
    stdout: outputView(stdoutArtifactId, terminalStdoutBytes, "stdout"),
    stderr: outputView(stderrArtifactId, terminalStderrBytes, "stderr"),
  };
  if (state === "unknown") {
    if (unknown === undefined) {
      throw malformedDefinitionState(
        "attempt/outcome",
        "unknown outcome evidence is missing",
      );
    }
    if (
      unknown.termination_evidence !== null &&
      unknown.termination_evidence !== "host_reboot"
    ) {
      throw malformedDefinitionState(
        "attempt/outcome/terminationEvidence",
        "unknown outcome termination evidence is invalid",
      );
    }
    return {
      attemptId,
      jobId,
      attemptNumber,
      state,
      claimedAt,
      output,
      result,
      finishedAt: parseExactUtcInstant(
        unknown.unknown_at,
        "attempt/finishedAt",
      ),
      outcome: {
        code: "EXECUTION_OUTCOME_UNKNOWN",
        diagnostic: unknown.diagnostic,
        exitCode: null,
        exitSignal: null,
        ...(unknown.termination_evidence === null
          ? {}
          : { terminationEvidence: "host_reboot" as const }),
      },
      ...(lateEvidence === undefined
        ? {}
        : { lateEvidence: durableLateEvidence(lateEvidence, artifacts) }),
    };
  }
  if (state === "running") {
    if (
      row.finished_at !== null ||
      row.outcome_code !== null ||
      row.exit_code !== null ||
      row.exit_signal !== null ||
      row.diagnostic !== null ||
      terminalStdoutBytes !== null ||
      terminalStderrBytes !== null
    ) {
      throw malformedDefinitionState(
        "attempt/outcome",
        "running Attempt contains terminal outcome fields",
      );
    }
    return {
      attemptId,
      jobId,
      attemptNumber,
      state,
      claimedAt,
      output,
      result,
    };
  }
  if (
    row.finished_at === null ||
    row.outcome_code === null ||
    row.diagnostic === null ||
    terminalStdoutBytes === null ||
    terminalStderrBytes === null
  ) {
    throw malformedDefinitionState(
      "attempt/outcome",
      "terminal Attempt is missing terminal outcome fields",
    );
  }
  const outcomeCode = parseAttemptOutcomeCode(row.outcome_code);
  if (executionTimeout?.disposition === "timed_out") {
    return {
      attemptId,
      jobId,
      attemptNumber,
      state: "timed_out",
      claimedAt,
      output,
      result,
      finishedAt: parseExactUtcInstant(row.finished_at, "attempt/finishedAt"),
      outcome: {
        code: "EXECUTION_TIMED_OUT",
        diagnostic: `Execution exceeded its ${executionTimeout.timeout_ms}-millisecond timeout; termination of the owned Attempt process group was confirmed.`,
        exitCode: row.exit_code,
        exitSignal: row.exit_signal,
      },
    };
  }
  if (cancellation?.disposition === "cancelled") {
    return {
      attemptId,
      jobId,
      attemptNumber,
      state: "cancelled",
      claimedAt,
      output,
      result,
      finishedAt: parseExactUtcInstant(row.finished_at, "attempt/finishedAt"),
      outcome: {
        code: "CANCELLATION_CONFIRMED",
        diagnostic:
          "Cancellation terminated the owned Attempt process group and confirmed its completion.",
        exitCode: row.exit_code,
        exitSignal: row.exit_signal,
      },
    };
  }
  if (
    (state === "succeeded" && outcomeCode !== "COMMAND_SUCCEEDED") ||
    (state === "failed" && outcomeCode === "COMMAND_SUCCEEDED") ||
    (outcomeCode === "COMMAND_SUCCEEDED" &&
      (row.exit_code !== 0 || row.exit_signal !== null)) ||
    (outcomeCode === "COMMAND_EXITED_NONZERO" &&
      (row.exit_code === null ||
        row.exit_code <= 0 ||
        row.exit_signal !== null)) ||
    (outcomeCode === "COMMAND_TERMINATED_BY_SIGNAL" &&
      (row.exit_code !== null || row.exit_signal === null)) ||
    (outcomeCode === "COMMAND_START_FAILED" &&
      (row.exit_code !== null || row.exit_signal !== null)) ||
    ((outcomeCode === "OUTPUT_LIMIT_EXCEEDED" ||
      outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
      outcomeCode === "RESULT_PUBLICATION_INVALID") &&
      row.exit_code !== null &&
      row.exit_signal !== null)
  ) {
    throw malformedDefinitionState(
      "attempt/outcome",
      "terminal Attempt outcome fields are inconsistent",
    );
  }
  return {
    attemptId,
    jobId,
    attemptNumber,
    state,
    claimedAt,
    output,
    result,
    finishedAt: parseExactUtcInstant(row.finished_at, "attempt/finishedAt"),
    outcome: {
      code: outcomeCode,
      diagnostic: row.diagnostic,
      exitCode: row.exit_code,
      exitSignal: row.exit_signal,
    },
  };
}

function packetResultMatches(
  attempt: AttemptFinalizationRow,
  packet: TerminalAttemptPacket,
): boolean {
  const capture = parseCaptureMarker(
    attempt.result_capture,
    "attempt/result/capture",
  );
  if (capture === 0) {
    return (
      packet.result === undefined &&
      attempt.result_present === 0 &&
      attempt.result_bytes === null &&
      attempt.result_sha256 === null
    );
  }
  if (packet.result === undefined) return false;
  if (packet.result === null) {
    return (
      attempt.result_present === 0 &&
      attempt.result_bytes === null &&
      attempt.result_sha256 === null
    );
  }
  return (
    packet.result.artifactId === attempt.result_artifact_id &&
    attempt.result_present === 1 &&
    packet.result.totalBytes === attempt.result_bytes &&
    packet.result.sha256 === attempt.result_sha256
  );
}

function packetMatchesTerminalAttempt(
  attempt: AttemptFinalizationRow,
  packet: TerminalAttemptPacket,
  executionTimeout?: ExecutionTimeoutRow,
): boolean {
  const terminalState =
    packet.outcomeCode === "COMMAND_SUCCEEDED" ? "succeeded" : "failed";
  const outputMatches =
    attempt.output_capture === 0
      ? packet.output === undefined &&
        attempt.stdout_bytes === 0 &&
        attempt.stderr_bytes === 0
      : packet.output !== undefined &&
        packet.output.stdout.artifactId === attempt.stdout_artifact_id &&
        packet.output.stderr.artifactId === attempt.stderr_artifact_id &&
        packet.output.stdout.totalBytes === attempt.stdout_bytes &&
        packet.output.stderr.totalBytes === attempt.stderr_bytes;
  return (
    attempt.job_id === packet.jobId &&
    attempt.ownership_fence === packet.ownershipFence &&
    attempt.state === terminalState &&
    attempt.finished_at === packet.finishedAt &&
    attempt.outcome_code === packet.outcomeCode &&
    attempt.exit_code === packet.exitCode &&
    attempt.exit_signal === packet.exitSignal &&
    attempt.diagnostic === packet.diagnostic &&
    (executionTimeout?.disposition !== "timed_out" ||
      (packet.executionTimeout?.requestId === executionTimeout.request_id &&
        packet.executionTimeout.status === "timed_out")) &&
    outputMatches &&
    packetResultMatches(attempt, packet)
  );
}

interface TerminalOutputMetadata {
  readonly stdoutBytes: number;
  readonly stdoutSha256: string;
  readonly stderrBytes: number;
  readonly stderrSha256: string;
}

type TerminalArtifactInspection<T> =
  | { readonly status: "valid"; readonly value: T }
  | { readonly status: "retryable" }
  | { readonly status: "permanently-invalid" };

function terminalPacketOutputMetadata(
  attempt: AttemptFinalizationRow,
  packet: TerminalAttemptPacket,
  stateRoot: string,
  retainedArtifacts: ReadonlyMap<string, ArtifactRow> = new Map(),
): TerminalArtifactInspection<TerminalOutputMetadata> {
  const capture = parseOutputCapture(attempt.output_capture);
  if (capture === 0) {
    const emptySha256 = hashUtf8("");
    return packet.output === undefined
      ? {
          status: "valid",
          value: {
            stdoutBytes: 0,
            stdoutSha256: emptySha256,
            stderrBytes: 0,
            stderrSha256: emptySha256,
          },
        }
      : { status: "permanently-invalid" };
  }
  if (
    packet.output === undefined ||
    packet.output.stdout.artifactId !== attempt.stdout_artifact_id ||
    packet.output.stderr.artifactId !== attempt.stderr_artifact_id
  ) {
    return { status: "permanently-invalid" };
  }
  const metadata = (
    artifactId: string,
    totalBytes: number,
    packetSha256: string | undefined,
  ): TerminalArtifactInspection<{
    readonly totalBytes: number;
    readonly sha256: string;
  }> => {
    const retained = retainedArtifacts.get(artifactId);
    if (retained !== undefined) {
      if (
        retained.total_bytes !== totalBytes ||
        (packetSha256 !== undefined && packetSha256 !== retained.sha256)
      ) {
        return { status: "permanently-invalid" };
      }
      return {
        status: "valid",
        value: {
          totalBytes: retained.total_bytes,
          sha256: retained.sha256,
        },
      };
    }
    const inspected = inspectTerminalOutputArtifact(
      stateRoot,
      artifactId,
      totalBytes,
      packetSha256,
    );
    return inspected.status === "valid"
      ? { status: "valid", value: inspected.metadata }
      : { status: inspected.status };
  };
  const stdout = metadata(
    attempt.stdout_artifact_id,
    packet.output.stdout.totalBytes,
    packet.output.stdout.sha256,
  );
  const stderr = metadata(
    attempt.stderr_artifact_id,
    packet.output.stderr.totalBytes,
    packet.output.stderr.sha256,
  );
  if (
    stdout.status === "permanently-invalid" ||
    stderr.status === "permanently-invalid"
  ) {
    return { status: "permanently-invalid" };
  }
  if (stdout.status === "retryable" || stderr.status === "retryable") {
    return { status: "retryable" };
  }
  return {
    status: "valid",
    value: {
      stdoutBytes: stdout.value.totalBytes,
      stdoutSha256: stdout.value.sha256,
      stderrBytes: stderr.value.totalBytes,
      stderrSha256: stderr.value.sha256,
    },
  };
}

interface TerminalResultMetadata {
  readonly present: 0 | 1;
  readonly bytes: number | null;
  readonly sha256: string | null;
}

function terminalPacketResult(
  attempt: AttemptFinalizationRow,
  packet: TerminalAttemptPacket,
  stateRoot: string,
  retainedArtifact?: ArtifactRow,
): TerminalArtifactInspection<TerminalResultMetadata> {
  if (
    (packet.outcomeCode === "RESULT_PUBLICATION_INVALID" ||
      packet.outcomeCode === "RESULT_LIMIT_EXCEEDED") &&
    packet.result !== null
  ) {
    return { status: "permanently-invalid" };
  }
  const capture = parseCaptureMarker(
    attempt.result_capture,
    "attempt/result/capture",
  );
  if (capture === 0) {
    return packet.result === undefined
      ? {
          status: "valid",
          value: { present: 0, bytes: null, sha256: null },
        }
      : { status: "permanently-invalid" };
  }
  if (packet.result === undefined) {
    return { status: "permanently-invalid" };
  }
  if (packet.result === null) {
    return {
      status: "valid",
      value: { present: 0, bytes: null, sha256: null },
    };
  }
  const retainedMatches =
    retainedArtifact !== undefined &&
    retainedArtifact.artifact_kind === "result" &&
    retainedArtifact.artifact_id === packet.result.artifactId &&
    retainedArtifact.total_bytes === packet.result.totalBytes &&
    retainedArtifact.sha256 === packet.result.sha256;
  if (
    attempt.result_artifact_id === null ||
    packet.result.artifactId !== attempt.result_artifact_id
  ) {
    return { status: "permanently-invalid" };
  }
  if (!retainedMatches) {
    const inspected = inspectDurableResultArtifact(stateRoot, packet.result);
    if (inspected.status !== "valid") return inspected;
  }
  return {
    status: "valid",
    value: {
      present: 1,
      bytes: packet.result.totalBytes,
      sha256: packet.result.sha256,
    },
  };
}

function terminalPacketArtifactClaimsArePossible(
  attempt: AttemptFinalizationRow,
  packet: TerminalAttemptPacket,
): boolean {
  if (
    (packet.outcomeCode === "RESULT_PUBLICATION_INVALID" ||
      packet.outcomeCode === "RESULT_LIMIT_EXCEEDED") &&
    packet.result !== null
  ) {
    return false;
  }
  const outputCapture = parseOutputCapture(attempt.output_capture);
  if (outputCapture === 0 && packet.output !== undefined) return false;
  if (
    outputCapture === 1 &&
    (packet.output === undefined ||
      packet.output.stdout.artifactId !== attempt.stdout_artifact_id ||
      packet.output.stderr.artifactId !== attempt.stderr_artifact_id)
  ) {
    return false;
  }

  const resultCapture = parseCaptureMarker(
    attempt.result_capture,
    "attempt/result/capture",
  );
  if (resultCapture === 0 && packet.result !== undefined) return false;
  if (
    resultCapture === 1 &&
    (packet.result === undefined ||
      (packet.result !== null &&
        packet.result.artifactId !== attempt.result_artifact_id))
  ) {
    return false;
  }

  if (
    attempt.attempt_output_byte_limit === null ||
    attempt.result_artifact_byte_limit === null
  ) {
    return (
      attempt.attempt_output_byte_limit === null &&
      attempt.result_artifact_byte_limit === null &&
      packet.outcomeCode !== "OUTPUT_LIMIT_EXCEEDED" &&
      packet.outcomeCode !== "RESULT_LIMIT_EXCEEDED"
    );
  }
  const outputLimit = parsePositiveSafeInteger(
    attempt.attempt_output_byte_limit,
    "attempt/output/byteLimit",
  );
  const resultLimit = parsePositiveSafeInteger(
    attempt.result_artifact_byte_limit,
    "attempt/result/byteLimit",
  );
  if (packet.output !== undefined) {
    const outputBytes =
      packet.output.stdout.totalBytes + packet.output.stderr.totalBytes;
    if (
      outputBytes > outputLimit ||
      (packet.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" &&
        outputBytes !== outputLimit)
    ) {
      return false;
    }
  }
  return packet.result === null || packet.result === undefined
    ? true
    : packet.result.totalBytes <= resultLimit;
}

function terminalPacketMatchesRetainedArtifacts(
  packet: TerminalAttemptPacket,
  retainedArtifacts: ReadonlyMap<string, ArtifactRow>,
): boolean {
  for (const reference of [packet.output?.stdout, packet.output?.stderr]) {
    if (reference === undefined) continue;
    const retained = retainedArtifacts.get(reference.artifactId);
    if (
      retained !== undefined &&
      (retained.total_bytes !== reference.totalBytes ||
        (reference.sha256 !== undefined &&
          retained.sha256 !== reference.sha256))
    ) {
      return false;
    }
  }
  if (packet.result !== undefined && packet.result !== null) {
    const retained = retainedArtifacts.get(packet.result.artifactId);
    if (
      retained !== undefined &&
      (retained.total_bytes !== packet.result.totalBytes ||
        retained.sha256 !== packet.result.sha256)
    ) {
      return false;
    }
  }
  return true;
}

function terminalPacketRespectsResourceLimits(
  attempt: AttemptFinalizationRow,
  packet: TerminalAttemptPacket,
  output: TerminalOutputMetadata,
  result: TerminalResultMetadata,
): boolean {
  if (
    attempt.attempt_output_byte_limit === null ||
    attempt.result_artifact_byte_limit === null
  ) {
    return (
      attempt.attempt_output_byte_limit === null &&
      attempt.result_artifact_byte_limit === null &&
      packet.outcomeCode !== "OUTPUT_LIMIT_EXCEEDED" &&
      packet.outcomeCode !== "RESULT_LIMIT_EXCEEDED"
    );
  }
  const outputLimit = parsePositiveSafeInteger(
    attempt.attempt_output_byte_limit,
    "attempt/output/byteLimit",
  );
  const resultLimit = parsePositiveSafeInteger(
    attempt.result_artifact_byte_limit,
    "attempt/result/byteLimit",
  );
  const outputAtOrBelowLimit =
    output.stdoutBytes <= outputLimit &&
    output.stderrBytes <= outputLimit - output.stdoutBytes;
  if (!outputAtOrBelowLimit) return false;
  if (
    packet.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" &&
    output.stdoutBytes + output.stderrBytes !== outputLimit
  ) {
    return false;
  }
  return result.bytes === null || result.bytes <= resultLimit;
}

function missingOutputArtifact(artifactId: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "OUTPUT_ARTIFACT_NOT_FOUND",
    message: "Output artifact does not exist.",
    evidence: { artifactId },
    nextAction:
      "Use an artifactId returned by 'omqueue job inspect', then retry 'omqueue output read'.",
  });
}

function jobSnapshotPayload(
  definitionSnapshotJson: string,
): DefinitionApplyPayload {
  let snapshot: DefinitionApplyDocument;
  try {
    snapshot = parseDefinitionApplyPayload(
      parseJsonText(definitionSnapshotJson, "job/definitionSnapshot"),
    );
  } catch {
    throw malformedDefinitionState(
      "job/definitionSnapshot",
      "invalid Definition snapshot",
    );
  }
  if (
    snapshot.definitionId !== undefined ||
    snapshot.baseRevision !== undefined
  ) {
    throw malformedDefinitionState(
      "job/definitionSnapshot",
      "snapshot contains apply identity fields",
    );
  }
  const payload = extractDefinitionPayload(snapshot);
  if (canonicalDefinitionApplyPayload(payload) !== definitionSnapshotJson) {
    throw malformedDefinitionState(
      "job/definitionSnapshot",
      "expected canonical OMQueue JSON",
    );
  }
  return payload;
}

function jobPayload(row: JobRow): DefinitionApplyPayload {
  return jobSnapshotPayload(row.definition_snapshot_json);
}

function durableQueueEvent(row: QueueEventRow): QueueEvent {
  const sequence = parsePositiveSafeInteger(row.event_id, "event/sequence");
  const createdAt = parseExactUtcInstant(row.created_at, "event/createdAt");
  if (typeof row.event_code !== "string" || row.event_code.length === 0) {
    throw malformedDefinitionState(
      "event/eventCode",
      "expected non-empty string",
    );
  }
  const details = parseJsonText(row.details_json, "event/details");
  if (!isRecord(details)) {
    throw malformedDefinitionState("event/details", "expected an object");
  }
  if (
    (row.definition_id === null) !== (row.definition_revision === null) ||
    (row.definition_revision !== null &&
      (!Number.isSafeInteger(row.definition_revision) ||
        row.definition_revision <= 0))
  ) {
    throw malformedDefinitionState(
      "event/definitionReference",
      "expected a complete Definition identity and positive revision",
    );
  }
  if (
    (row.schedule_id === null) !== (row.schedule_revision === null) ||
    (row.schedule_revision !== null &&
      (!Number.isSafeInteger(row.schedule_revision) ||
        row.schedule_revision <= 0))
  ) {
    throw malformedDefinitionState(
      "event/scheduleReference",
      "expected a complete Schedule identity and positive revision",
    );
  }
  if (row.occurrence_id !== null && row.occurrence_id.length === 0) {
    throw malformedDefinitionState(
      "event/occurrenceId",
      "expected non-empty string",
    );
  }
  if (row.occurrence_id !== null && row.schedule_id === null) {
    throw malformedDefinitionState(
      "event/occurrenceId",
      "Occurrence reference requires a Schedule reference",
    );
  }
  if (row.job_id !== null && row.job_id.length === 0) {
    throw malformedDefinitionState("event/jobId", "expected non-empty string");
  }
  return {
    sequence,
    createdAt,
    eventCode: row.event_code,
    ...(row.definition_id === null
      ? {}
      : {
          definitionId: row.definition_id,
          definitionRevision: row.definition_revision as number,
        }),
    ...(row.schedule_id === null
      ? {}
      : {
          scheduleId: row.schedule_id,
          scheduleRevision: row.schedule_revision as number,
        }),
    ...(row.occurrence_id === null ? {} : { occurrenceId: row.occurrence_id }),
    ...(row.job_id === null ? {} : { jobId: row.job_id }),
    details,
  };
}

function expiredEventCursor(
  cursor: QueueEventCursor,
  availableFromSequence: number,
  availableThroughSequence: number,
  firstLostSequence: number,
  lastLostSequence: number,
  lostThroughExclusive: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "EVENT_CURSOR_EXPIRED",
    message: "Queue event cursor predates retained Queue-event progress.",
    evidence: {
      requestedAfterSequence: cursor.afterSequence,
      availableFromSequence,
      availableThroughSequence,
      firstLostSequence,
      lastLostSequence,
      lostFromExclusive: cursor.positionAt,
      lostThroughExclusive,
    },
    nextAction:
      "Query and resynchronize current durable Queue state through the Queue protocol, then restart 'omqueue event catch-up' without --cursor.",
  });
}

function invalidEventCursor(reason: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "PROTOCOL_CURSOR_INVALID",
    message: "Queue event cursor contains an invalid durable sequence anchor.",
    evidence: { path: "/cursor", reason },
    nextAction: "Restart event catch-up without the invalid cursor.",
  });
}

function staleTriggerValidationCursor(
  definitionId: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "PROTOCOL_CURSOR_STALE",
    message: "Queue cursor refers to a stale Trigger validation evaluation.",
    evidence: { path: "/cursor", definitionId },
    nextAction:
      "Restart the Trigger request without the stale cursor to validate against the current Definition state.",
  });
}

function boundedRequestedDefinitionIdentity(
  definitionId: string,
): Readonly<Record<string, string | number>> {
  const canonicalIdentity = canonicalJson(definitionId);
  const canonicalBytes = Buffer.byteLength(canonicalIdentity, "utf8");
  if (canonicalBytes <= 4 * 1024)
    return { requestedDefinitionId: definitionId };
  return {
    requestedDefinitionId:
      "(exact requested Definition identity exceeds Diagnostic evidence limit)",
    requestedDefinitionIdCanonicalJsonBytes: canonicalBytes,
    requestedDefinitionIdCanonicalJsonSha256: hashUtf8(canonicalIdentity),
  };
}

function triggerIdempotencyConflict(
  requestedDefinitionId: string,
  requestedCanonicalInput: string,
  requestedLabel: string | undefined,
  binding: TriggerIdempotencyRow,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "IDEMPOTENCY_CONFLICT",
    message: "Trigger Idempotency key is already bound to a different request.",
    evidence: {
      ...boundedRequestedDefinitionIdentity(requestedDefinitionId),
      originalDefinitionId: binding.definition_id,
      requestedInputSha256: hashUtf8(requestedCanonicalInput),
      originalInputSha256: hashUtf8(binding.canonical_trigger_input_json),
      requestedLabelSha256:
        requestedLabel === undefined ? "absent" : hashUtf8(requestedLabel),
      originalLabelSha256:
        binding.label === null ? "absent" : hashUtf8(binding.label),
      originalJobId: binding.job_id,
    },
    nextAction:
      "Retry the original Definition, Trigger input, and Label to retrieve the original Job, or use a new Idempotency key for an intentional new execution.",
  });
}

function definitionDisabledForTrigger(
  definitionId: string,
  revision: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "DEFINITION_DISABLED",
    message: "Manual Trigger requires an enabled Definition.",
    evidence: { definitionId, revision, status: "disabled" },
    nextAction:
      "Make the Definition ready and enable it, then retry this Trigger with the same Idempotency key.",
  });
}

function definitionArchived(
  definitionId: string,
  revision: number,
  operation: "definition enable" | "trigger",
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "DEFINITION_ARCHIVED",
    message: "Archived Definition cannot accept this operation.",
    evidence: { definitionId, revision, status: "archived", operation },
    nextAction:
      "Restore the Definition, make it ready, and explicitly enable it before retrying.",
  });
}

function definitionNotArchived(
  definitionId: string,
  revision: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "DEFINITION_NOT_ARCHIVED",
    message: "Enabled Definition cannot be restored.",
    evidence: { definitionId, revision, status: "enabled" },
    nextAction:
      "Archive the Definition before restoring it, or leave the enabled Definition unchanged.",
  });
}

function triggerInputTooLarge(
  definitionId: string,
  revision: number,
  inputBytes: number,
  definitionLimitBytes: number,
  hostLimitBytes: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "TRIGGER_INPUT_TOO_LARGE",
    message:
      "Canonical Trigger input exceeds the effective loaded byte ceiling.",
    evidence: {
      definitionId,
      revision,
      inputBytes,
      definitionLimitBytes,
      hostLimitBytes,
      effectiveLimitBytes: Math.min(definitionLimitBytes, hostLimitBytes),
    },
    nextAction:
      "Reduce the canonical JSON Trigger input below the effective limit, then retry with the same Idempotency key.",
  });
}

function invalidTriggerLabel(reason: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "TRIGGER_LABEL_INVALID",
    message: "Manual Trigger Label is invalid.",
    evidence: { path: "/label", reason },
    nextAction:
      "Set '/label' to nonblank well-formed Unicode without null bytes and at most 256 UTF-8 bytes, or omit it, then retry the Trigger.",
  });
}

function invalidTriggerIdempotencyKey(reason: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "TRIGGER_IDEMPOTENCY_KEY_INVALID",
    message: "Manual Trigger requires one caller-supplied Idempotency key.",
    evidence: { path: "/idempotencyKey", reason },
    nextAction:
      "Set '/idempotencyKey' to a non-empty well-formed Unicode caller key for this Trigger invocation, then retry.",
  });
}

function invalidRecoveryKey(reason: string): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "RECOVERY_IDEMPOTENCY_KEY_INVALID",
    message: "Manual Retry requires one caller-supplied Recovery key.",
    evidence: { path: "/recoveryKey", reason },
    nextAction:
      "Set '/recoveryKey' to a non-empty well-formed Unicode caller key for this recovery operation, then retry.",
  });
}

function invalidCanonicalTriggerInput(cause: unknown): QueueDiagnosticError {
  return new QueueDiagnosticError(
    {
      code: "TRIGGER_INPUT_MALFORMED",
      message: "Trigger input is not representable as canonical JSON.",
      evidence: { path: "/input", reason: "expected one JSON value" },
      nextAction: "Set '/input' to one valid JSON value, then retry.",
    },
    { cause },
  );
}

function nowIsoString(clock: QueueClock): string {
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

const SYSTEM_QUEUE_CLOCK: QueueClock = {
  now: () => new Date(),
};

const FIRST_RETRY_DELAY_MS = 5_000;
const MAX_RETRY_DELAY_MS = 5 * 60 * 1_000;

function automaticRetryDelayMs(failedAttemptNumber: number): number {
  parsePositiveSafeInteger(
    failedAttemptNumber,
    "automaticRetry/failedAttemptNumber",
  );
  if (failedAttemptNumber >= 7) return MAX_RETRY_DELAY_MS;
  return FIRST_RETRY_DELAY_MS * 2 ** (failedAttemptNumber - 1);
}

function automaticRetryEligibleAt(finishedAt: string, delayMs: number): string {
  const finishedAtMs = Date.parse(
    parseExactUtcInstant(finishedAt, "attempt/finishedAt"),
  );
  return new Date(
    Math.min(finishedAtMs + delayMs, 8_640_000_000_000_000),
  ).toISOString();
}

function retryMonotonicDeadline(
  clock: QueueClock,
  eligibleAt: string,
  delayMs: number,
): number {
  const utcNow = Date.parse(nowIsoString(clock));
  const monotonicNow = clock.monotonicNow?.() ?? performance.now();
  const utcRemaining = Math.max(0, Date.parse(eligibleAt) - utcNow);
  return monotonicNow + Math.min(delayMs, utcRemaining);
}

function isOrdinaryProcessFailure(outcomeCode: AttemptOutcomeCode): boolean {
  return (
    outcomeCode === "COMMAND_EXITED_NONZERO" ||
    outcomeCode === "COMMAND_TERMINATED_BY_SIGNAL"
  );
}

function artifactExpiry(anchor: string, artifactMs: number): string {
  const anchorMilliseconds = Date.parse(anchor);
  if (Number.isNaN(anchorMilliseconds)) {
    throw malformedDefinitionState(
      "attempt/artifact/expiresAt",
      "retention anchor is not an exact UTC instant",
    );
  }
  return new Date(
    Math.min(anchorMilliseconds + artifactMs, 8_640_000_000_000_000),
  ).toISOString();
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

function insertScheduleRevisionStatement(database: DatabaseSync) {
  return database.prepare(`
    INSERT INTO schedule_revisions (
      schedule_id, revision, created_at, label, definition_id,
      trigger_input_json, time_zone, schedule_kind, at_utc, cron, late_policy,
      schedule_snapshot_hash
    ) VALUES (
      :scheduleId, :revision, :createdAt, :label, :definitionId,
      :triggerInputJson, :timeZone, :scheduleKind, :atUtc, :cron, :latePolicy,
      :scheduleSnapshotHash
    )
  `);
}

function buildScheduleRevisionParameters(
  scheduleId: string,
  revision: number,
  snapshotHash: string,
  payload: ScheduleApplyPayload,
  createdAt: string,
) {
  return {
    scheduleId,
    revision,
    createdAt,
    label: payload.label ?? null,
    definitionId: payload.definitionId,
    triggerInputJson: canonicalJson(payload.triggerInput),
    timeZone: payload.timeZone,
    scheduleKind: payload.at === undefined ? "cron" : "at",
    atUtc: payload.at ?? null,
    cron: payload.cron ?? null,
    latePolicy: payload.latePolicy,
    scheduleSnapshotHash: snapshotHash,
  };
}

function insertEventStatement(database: DatabaseSync) {
  return database.prepare(`
    INSERT INTO queue_events (
      created_at,
      event_code,
      definition_id,
      definition_revision,
      schedule_id,
      schedule_revision,
      occurrence_id,
      details_json,
      job_id
    ) VALUES (
      :createdAt,
      :eventCode,
      :definitionId,
      :definitionRevision,
      :scheduleId,
      :scheduleRevision,
      :occurrenceId,
      :detailsJson,
      :jobId
    )
  `);
}

function listDefinitionsStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT d.definition_id, d.current_revision, d.status, d.archived_at,
           d.created_at, d.updated_at, r.command_executable
      FROM definitions AS d
      JOIN definition_revisions AS r
        ON r.definition_id = d.definition_id
       AND r.revision = d.current_revision
     WHERE d.archived_at IS NULL
       AND (? IS NULL OR d.definition_id > ?)
     ORDER BY d.definition_id ASC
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

function listSchedulesStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT
      s.schedule_id, s.current_revision, s.status, s.archived_at,
      s.completed_at, s.completion_occurrence_id, s.created_at, s.updated_at,
      r.label, r.definition_id, r.time_zone, r.schedule_kind, r.at_utc,
      r.cron, r.late_policy,
      o.schedule_id AS occurrence_schedule_id,
      o.schedule_revision AS occurrence_schedule_revision,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.accounted_at AS occurrence_accounted_at,
      o.time_zone AS occurrence_time_zone,
      o.status AS occurrence_status,
      o.miss_reason AS occurrence_miss_reason,
      o.lateness_ms AS occurrence_lateness_ms,
      o.job_id AS occurrence_job_id,
      o.overlap_blocking_job_id AS occurrence_overlap_blocking_job_id,
      o.overlap_blocking_job_state AS occurrence_overlap_blocking_job_state,
      o.overlap_blocking_execution_hold_attempt_id
        AS occurrence_overlap_blocking_execution_hold_attempt_id
      FROM schedules AS s
      JOIN schedule_revisions AS r
        ON r.schedule_id = s.schedule_id
       AND r.revision = s.current_revision
      LEFT JOIN schedule_occurrences AS o
        ON o.occurrence_id = s.completion_occurrence_id
     WHERE s.archived_at IS NULL
       AND (
         :status0 IS NULL OR
         CASE
           WHEN s.completed_at IS NOT NULL THEN 'completed'
           ELSE s.status
         END IN (:status0, :status1, :status2)
       )
       AND (:label IS NULL OR r.label = :label COLLATE BINARY)
       AND (:afterScheduleId IS NULL OR s.schedule_id > :afterScheduleId)
     ORDER BY s.schedule_id ASC
     LIMIT :limit
  `);
}

function listScheduleRevisionsStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT revision, created_at
      FROM schedule_revisions
     WHERE schedule_id = ?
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
      d.archived_at,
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
      d.archived_at,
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

function inspectLatestScheduleStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT
      s.schedule_id, s.current_revision, s.status, s.archived_at,
      s.completed_at, s.completion_occurrence_id,
      r.revision, r.created_at, r.label, r.definition_id, r.trigger_input_json,
      r.time_zone, r.schedule_kind, r.at_utc, r.cron, r.late_policy,
      r.schedule_snapshot_hash,
      o.schedule_id AS occurrence_schedule_id,
      o.schedule_revision AS occurrence_schedule_revision,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.accounted_at AS occurrence_accounted_at,
      o.time_zone AS occurrence_time_zone,
      o.status AS occurrence_status,
      o.miss_reason AS occurrence_miss_reason,
      o.lateness_ms AS occurrence_lateness_ms,
      o.job_id AS occurrence_job_id,
      o.overlap_blocking_job_id AS occurrence_overlap_blocking_job_id,
      o.overlap_blocking_job_state AS occurrence_overlap_blocking_job_state,
      o.overlap_blocking_execution_hold_attempt_id
        AS occurrence_overlap_blocking_execution_hold_attempt_id
    FROM schedules AS s
    JOIN schedule_revisions AS r
      ON r.schedule_id = s.schedule_id
     AND r.revision = s.current_revision
    LEFT JOIN schedule_occurrences AS o
      ON o.occurrence_id = s.completion_occurrence_id
    WHERE s.schedule_id = ?
  `);
}

function inspectScheduleRevisionStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT
      s.current_revision, s.status, s.archived_at,
      s.completed_at, s.completion_occurrence_id,
      r.schedule_id, r.revision, r.created_at, r.label, r.definition_id,
      r.trigger_input_json, r.time_zone, r.schedule_kind, r.at_utc, r.cron,
      r.late_policy, r.schedule_snapshot_hash,
      o.schedule_id AS occurrence_schedule_id,
      o.schedule_revision AS occurrence_schedule_revision,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.accounted_at AS occurrence_accounted_at,
      o.time_zone AS occurrence_time_zone,
      o.status AS occurrence_status,
      o.miss_reason AS occurrence_miss_reason,
      o.lateness_ms AS occurrence_lateness_ms,
      o.job_id AS occurrence_job_id,
      o.overlap_blocking_job_id AS occurrence_overlap_blocking_job_id,
      o.overlap_blocking_job_state AS occurrence_overlap_blocking_job_state,
      o.overlap_blocking_execution_hold_attempt_id
        AS occurrence_overlap_blocking_execution_hold_attempt_id
    FROM schedule_revisions AS r
    JOIN schedules AS s ON s.schedule_id = r.schedule_id
    LEFT JOIN schedule_occurrences AS o
      ON o.occurrence_id = s.completion_occurrence_id
    WHERE r.schedule_id = ? AND r.revision = ?
  `);
}

function scheduleSummaryStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT
      s.schedule_id, s.current_revision, s.status, s.archived_at,
      s.completed_at, s.completion_occurrence_id, s.created_at, s.updated_at,
      o.schedule_id AS occurrence_schedule_id,
      o.schedule_revision AS occurrence_schedule_revision,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.accounted_at AS occurrence_accounted_at,
      o.time_zone AS occurrence_time_zone,
      o.status AS occurrence_status,
      o.miss_reason AS occurrence_miss_reason,
      o.lateness_ms AS occurrence_lateness_ms,
      o.job_id AS occurrence_job_id,
      o.overlap_blocking_job_id AS occurrence_overlap_blocking_job_id,
      o.overlap_blocking_job_state AS occurrence_overlap_blocking_job_state,
      o.overlap_blocking_execution_hold_attempt_id
        AS occurrence_overlap_blocking_execution_hold_attempt_id
      FROM schedules AS s
      LEFT JOIN schedule_occurrences AS o
        ON o.occurrence_id = s.completion_occurrence_id
     WHERE s.schedule_id = ?
  `);
}

function definitionSummaryStatement(database: DatabaseSync) {
  return database.prepare(`
    SELECT definition_id, current_revision, status, archived_at, created_at, updated_at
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
  parseDefinitionStatus(row.status, row.archived_at, "status");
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

function scheduleExists(database: DatabaseSync, scheduleId: string): boolean {
  return (
    database
      .prepare("SELECT 1 FROM schedules WHERE schedule_id = ?")
      .get(scheduleId) !== undefined
  );
}

function scheduleRow(
  database: DatabaseSync,
  scheduleId: string,
): ScheduleSummaryRow {
  const row = scheduleSummaryStatement(database).get(scheduleId) as
    ScheduleSummaryRow | undefined;
  if (row === undefined) throw missingSchedule(scheduleId);
  parseScheduleStatus(
    row.status,
    row.archived_at,
    "schedule/status",
    row.completed_at,
  );
  return row;
}

function scheduleRevisionRow(
  database: DatabaseSync,
  scheduleId: string,
  revision: number,
): ScheduleRevisionRow {
  const row = inspectScheduleRevisionStatement(database).get(
    scheduleId,
    revision,
  ) as ScheduleRevisionRow | undefined;
  if (row === undefined) throw missingScheduleRevision(scheduleId, revision);
  return row;
}

function rollback(database: DatabaseSync): void {
  try {
    database.exec("ROLLBACK");
  } catch {
    // Rollback failure is surfaced by the surrounding diagnostic.
  }
}

function staleDefinitionProtectionCursor(
  operation: DefinitionProtectionOperation,
  definitionId: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "PROTOCOL_CURSOR_STALE",
    message: "Queue cursor refers to a stale Definition protection evaluation.",
    evidence: { path: "/cursor", operation, definitionId },
    nextAction:
      "Repeat the Definition operation without the stale cursor to evaluate the current Definition and enabled Schedule references.",
  });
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

function scheduleArchived(
  scheduleId: string,
  currentRevision: number,
  operation: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_ARCHIVED",
    message: "Archived Schedule cannot perform this operation.",
    evidence: { scheduleId, currentRevision, operation },
    nextAction: "Restore the Schedule, then retry the requested operation.",
  });
}

function scheduleNotArchived(
  scheduleId: string,
  currentRevision: number,
  status: ScheduleStatus,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_NOT_ARCHIVED",
    message: "Schedule restore requires an archived Schedule.",
    evidence: { scheduleId, currentRevision, status },
    nextAction:
      "Archive the Schedule before restoring it, or disable it directly.",
  });
}

function toScheduleSummary(row: ScheduleListRow): ScheduleSummary {
  const validRule =
    (row.schedule_kind === "at" && row.at_utc !== null && row.cron === null) ||
    (row.schedule_kind === "cron" && row.cron !== null && row.at_utc === null);
  if (!validRule) {
    throw malformedDefinitionState(
      "schedule/list/rule",
      "invalid Schedule rule association",
    );
  }

  let payload: ScheduleApplyPayload;
  try {
    payload = extractSchedulePayload(
      parseScheduleApplyPayload({
        ...(row.label === null ? {} : { label: row.label }),
        definitionId: row.definition_id,
        triggerInput: null,
        timeZone: row.time_zone,
        ...(row.at_utc === null ? {} : { at: row.at_utc }),
        ...(row.cron === null ? {} : { cron: row.cron }),
        latePolicy: row.late_policy,
      }),
    );
  } catch {
    throw malformedDefinitionState(
      "schedule/list/revision",
      "stored current Schedule revision summary is invalid",
    );
  }
  if (
    payload.timeZone !== row.time_zone ||
    payload.at !== (row.at_utc ?? undefined) ||
    payload.cron !== (row.cron ?? undefined) ||
    payload.latePolicy !== row.late_policy
  ) {
    throw malformedDefinitionState(
      "schedule/list/revision",
      "stored current Schedule revision summary is not canonical",
    );
  }

  const summary: ScheduleSummaryBase = {
    scheduleId: row.schedule_id,
    currentRevision: row.current_revision,
    status: parseScheduleStatus(
      row.status,
      row.archived_at,
      "schedule/status",
      row.completed_at,
    ),
    createdAt: parseExactUtcInstant(row.created_at, "schedule/createdAt"),
    updatedAt: parseExactUtcInstant(row.updated_at, "schedule/updatedAt"),
    completion: scheduleCompletion(row),
    ...(payload.label === undefined ? {} : { label: payload.label }),
    definitionId: payload.definitionId,
    timeZone: payload.timeZone,
    latePolicy: payload.latePolicy,
  };
  if (payload.at !== undefined) return { ...summary, at: payload.at };
  if (payload.cron !== undefined) return { ...summary, cron: payload.cron };
  throw malformedDefinitionState(
    "schedule/list/rule",
    "current Schedule revision has no timing rule",
  );
}

function toSummary(
  row: DefinitionSummaryRow,
  readiness: DefinitionReadinessEvaluation,
): DefinitionSummary {
  return {
    definitionId: row.definition_id,
    currentRevision: row.current_revision,
    status: parseDefinitionStatus(row.status, row.archived_at, "status"),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    commandExecutable: row.command_executable,
    readiness: {
      ready: readiness.ready,
      findingCount: readiness.findings.length,
      checkedAt: readiness.checkedAt,
      nextAction:
        readiness.findings[0]?.nextAction ??
        "No readiness repair is needed for this current revision.",
    },
  };
}

function definitionMutationFailure(
  code: string,
  message: string,
  evidence: Readonly<Record<string, string | number | boolean>>,
  cause: unknown,
  nextAction = "Retry the Definition request after correcting the payload.",
): QueueDiagnosticError {
  return new QueueDiagnosticError(
    {
      code,
      message,
      evidence,
      nextAction,
    },
    { cause },
  );
}

export function openQueueState(
  databasePath: string,
  readinessContext: DefinitionReadinessContext,
  options: QueueStateOptions = {},
): QueueState {
  const database = new DatabaseSync(databasePath, { timeout: 5_000 });
  const stateRoot = dirname(databasePath);
  const clock = options.clock ?? SYSTEM_QUEUE_CLOCK;
  const removeArtifactBytes =
    options.removeArtifactBytes ??
    (async (artifact: ArtifactDeletion): Promise<void> => {
      if (artifact.kind === "result") {
        removeResultArtifactBytesSync(stateRoot, artifact.artifactId);
      } else {
        removeOutputArtifactBytesSync(stateRoot, artifact.artifactId);
      }
    });
  database.exec("PRAGMA foreign_keys = ON");
  database.exec(`
    CREATE TEMP TABLE eligible_automatic_retries (
      job_id TEXT PRIMARY KEY
    ) STRICT;
  `);
  const automaticRetryDeadlines = new Map<string, number>();
  const pendingAutomaticRetryRows = database
    .prepare(
      `
      SELECT ar.job_id, ar.failed_attempt_id, ar.failed_attempt_number,
             ar.next_attempt_number, ar.eligible_at, ar.delay_ms,
             ar.claimed_at
        FROM automatic_retries AS ar
        JOIN jobs AS j ON j.job_id = ar.job_id
       WHERE ar.claimed_at IS NULL
         AND j.state = 'retry_wait'
       ORDER BY ar.eligible_at ASC, ar.job_id ASC
    `,
    )
    .all() as unknown as readonly AutomaticRetryRow[];
  for (const retry of pendingAutomaticRetryRows) {
    const parsed = durableAutomaticRetry(retry);
    automaticRetryDeadlines.set(
      retry.job_id,
      retryMonotonicDeadline(clock, parsed.eligibleAt, parsed.delayMs),
    );
  }
  const markAutomaticRetryEligibleSql = database.prepare(`
    INSERT OR IGNORE INTO eligible_automatic_retries (job_id) VALUES (?)
  `);
  const clearAutomaticRetryEligibilitySql = database.prepare(`
    DELETE FROM eligible_automatic_retries WHERE job_id = ?
  `);
  const refreshAutomaticRetryEligibility = (): void => {
    const monotonicNow = clock.monotonicNow?.() ?? performance.now();
    for (const [jobId, deadline] of automaticRetryDeadlines) {
      if (monotonicNow >= deadline) markAutomaticRetryEligibleSql.run(jobId);
    }
  };

  const missingExpiryRows = database
    .prepare(
      `
      SELECT a.attempt_id,
             CASE
               WHEN u.attempt_id IS NOT NULL THEN h.released_at
               ELSE a.finished_at
             END AS retention_anchor
        FROM attempts AS a
        LEFT JOIN attempt_unknown_outcomes AS u
          ON u.attempt_id = a.attempt_id
        LEFT JOIN execution_holds AS h
          ON h.attempt_id = a.attempt_id
       WHERE a.artifacts_expire_at IS NULL
         AND (
           (u.attempt_id IS NULL AND a.state IN ('succeeded', 'failed')) OR
           (u.attempt_id IS NOT NULL AND h.released_at IS NOT NULL)
         )
      `,
    )
    .all() as unknown as readonly {
    readonly attempt_id: string;
    readonly retention_anchor: string;
  }[];
  if (missingExpiryRows.length > 0) {
    const backfillExpiry = database.prepare(`
      UPDATE attempts
         SET artifacts_expire_at = ?
       WHERE attempt_id = ? AND artifacts_expire_at IS NULL
    `);
    database.exec("BEGIN IMMEDIATE");
    try {
      for (const row of missingExpiryRows) {
        backfillExpiry.run(
          artifactExpiry(
            row.retention_anchor,
            readinessContext.hostConfiguration.retention.artifactMs,
          ),
          row.attempt_id,
        );
      }
      database.exec("COMMIT");
    } catch (error) {
      rollback(database);
      database.close();
      throw error;
    }
  }

  const insertRevision = statementInsertRevision(database);
  const insertScheduleRevision = insertScheduleRevisionStatement(database);
  const insertEvent = insertEventStatement(database);
  const listDefinitionsSql = listDefinitionsStatement(database);
  const listRevisionsSql = listDefinitionRevisionsStatement(database);
  const listSchedulesSql = listSchedulesStatement(database);
  const listScheduleRevisionsSql = listScheduleRevisionsStatement(database);
  const inspectLatestSql = inspectLatestStatement(database);
  const listAllDefinitionIdsSql = database.prepare(`
    SELECT definition_id
      FROM definitions
     ORDER BY definition_id ASC
  `);
  const inspectLatestScheduleSql = inspectLatestScheduleStatement(database);
  const definitionScheduleReferencesSql = database.prepare(`
    SELECT
      s.schedule_id, s.current_revision, s.status, s.archived_at,
      s.completed_at, s.completion_occurrence_id,
      r.revision, r.created_at, r.label, r.definition_id, r.trigger_input_json,
      r.time_zone, r.schedule_kind, r.at_utc, r.cron, r.late_policy,
      r.schedule_snapshot_hash,
      o.schedule_id AS occurrence_schedule_id,
      o.schedule_revision AS occurrence_schedule_revision,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.accounted_at AS occurrence_accounted_at,
      o.time_zone AS occurrence_time_zone,
      o.status AS occurrence_status,
      o.miss_reason AS occurrence_miss_reason,
      o.lateness_ms AS occurrence_lateness_ms,
      o.job_id AS occurrence_job_id,
      o.overlap_blocking_job_id AS occurrence_overlap_blocking_job_id,
      o.overlap_blocking_job_state AS occurrence_overlap_blocking_job_state,
      o.overlap_blocking_execution_hold_attempt_id
        AS occurrence_overlap_blocking_execution_hold_attempt_id
    FROM schedules AS s
    JOIN schedule_revisions AS r
      ON r.schedule_id = s.schedule_id
     AND r.revision = s.current_revision
    LEFT JOIN schedule_occurrences AS o
      ON o.occurrence_id = s.completion_occurrence_id
    WHERE r.definition_id = ?
    ORDER BY s.schedule_id ASC
  `);
  const enabledScheduleReferencesSql = database.prepare(`
    SELECT
      s.schedule_id, s.current_revision, s.status, s.archived_at,
      s.completed_at, s.completion_occurrence_id,
      r.revision, r.created_at, r.label, r.definition_id, r.trigger_input_json,
      r.time_zone, r.schedule_kind, r.at_utc, r.cron, r.late_policy,
      r.schedule_snapshot_hash,
      o.schedule_id AS occurrence_schedule_id,
      o.schedule_revision AS occurrence_schedule_revision,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.accounted_at AS occurrence_accounted_at,
      o.time_zone AS occurrence_time_zone,
      o.status AS occurrence_status,
      o.miss_reason AS occurrence_miss_reason,
      o.lateness_ms AS occurrence_lateness_ms,
      o.job_id AS occurrence_job_id,
      o.overlap_blocking_job_id AS occurrence_overlap_blocking_job_id,
      o.overlap_blocking_job_state AS occurrence_overlap_blocking_job_state,
      o.overlap_blocking_execution_hold_attempt_id
        AS occurrence_overlap_blocking_execution_hold_attempt_id
    FROM schedules AS s
    JOIN schedule_revisions AS r
      ON r.schedule_id = s.schedule_id
     AND r.revision = s.current_revision
    LEFT JOIN schedule_occurrences AS o
      ON o.occurrence_id = s.completion_occurrence_id
    WHERE s.status = 'enabled'
      AND s.archived_at IS NULL
      AND r.definition_id = ?
    ORDER BY s.schedule_id ASC
  `);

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

  const archiveDefinitionSql = database.prepare(`
    UPDATE definitions
       SET status = 'disabled',
           archived_at = :archivedAt,
           updated_at = :updatedAt
     WHERE definition_id = :definitionId
  `);

  const restoreDefinitionSql = database.prepare(`
    UPDATE definitions
       SET status = 'disabled',
           archived_at = NULL,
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

  const insertScheduleSql = database.prepare(`
    INSERT INTO schedules (
      schedule_id, current_revision, status, created_at, updated_at
    ) VALUES (
      :scheduleId, :currentRevision, 'disabled', :createdAt, :updatedAt
    )
  `);

  const updateScheduleRevisionSql = database.prepare(`
    UPDATE schedules
       SET current_revision = :currentRevision,
           updated_at = :updatedAt
     WHERE schedule_id = :scheduleId
  `);

  const enableScheduleSql = database.prepare(`
    UPDATE schedules
       SET status = 'enabled',
           accounting_frontier_at = :accountingFrontierAt,
           updated_at = :updatedAt
     WHERE schedule_id = :scheduleId
  `);

  const updateScheduleStatusSql = database.prepare(`
    UPDATE schedules
       SET status = :status,
           updated_at = :updatedAt
     WHERE schedule_id = :scheduleId
  `);

  const archiveScheduleSql = database.prepare(`
    UPDATE schedules
       SET status = 'disabled', archived_at = :archivedAt, updated_at = :updatedAt
     WHERE schedule_id = :scheduleId
  `);

  const restoreScheduleSql = database.prepare(`
    UPDATE schedules
       SET status = 'disabled', archived_at = NULL, updated_at = :updatedAt
     WHERE schedule_id = :scheduleId
  `);

  const dueOneTimeSchedulesSql = database.prepare(`
    SELECT
      s.schedule_id,
      s.current_revision AS schedule_revision,
      s.accounting_frontier_at,
      r.label,
      r.definition_id,
      r.trigger_input_json,
      r.time_zone,
      r.at_utc,
      r.late_policy
      FROM schedules AS s
      JOIN schedule_revisions AS r
        ON r.schedule_id = s.schedule_id
       AND r.revision = s.current_revision
     WHERE s.status = 'enabled'
       AND s.archived_at IS NULL
       AND s.completed_at IS NULL
       AND r.schedule_kind = 'at'
     ORDER BY r.at_utc ASC, s.schedule_id ASC
  `);

  const dueRecurringSchedulesSql = database.prepare(`
    SELECT
      s.schedule_id,
      s.current_revision AS schedule_revision,
      s.accounting_frontier_at,
      r.label,
      r.definition_id,
      r.trigger_input_json,
      r.time_zone,
      r.cron,
      r.late_policy
      FROM schedules AS s
      JOIN schedule_revisions AS r
        ON r.schedule_id = s.schedule_id
       AND r.revision = s.current_revision
     WHERE s.status = 'enabled'
       AND s.archived_at IS NULL
       AND s.completed_at IS NULL
       AND r.schedule_kind = 'cron'
     ORDER BY s.schedule_id ASC
  `);

  const advanceScheduleFrontierSql = database.prepare(`
    UPDATE schedules
       SET accounting_frontier_at = :accountingFrontierAt
     WHERE schedule_id = :scheduleId
       AND status = 'enabled'
       AND archived_at IS NULL
       AND (
         accounting_frontier_at IS NULL OR
         accounting_frontier_at < :accountingFrontierAt
       )
  `);

  const occurrenceExistsSql = database.prepare(`
    SELECT 1
      FROM schedule_occurrences
     WHERE schedule_id = ?
       AND (
         scheduled_at = ? OR
         (local_minute = ? AND time_zone = ?)
       )
     LIMIT 1
  `);

  const insertOccurrenceSql = database.prepare(`
    INSERT INTO schedule_occurrences (
      occurrence_id, schedule_id, schedule_revision, scheduled_at,
      local_minute, accounted_at, time_zone, status, miss_reason,
      lateness_ms, job_id, coalesced_by_fire_once,
      overlap_blocking_job_id, overlap_blocking_job_state,
      overlap_blocking_execution_hold_attempt_id
    ) VALUES (
      :occurrenceId, :scheduleId, :scheduleRevision, :scheduledAt,
      :localMinute, :accountedAt, :timeZone, :status, :storedMissReason,
      :latenessMs, :jobId, :coalescedByFireOnce,
      :overlapBlockingJobId, :overlapBlockingJobState,
      :overlapBlockingExecutionHoldAttemptId
    )
  `);

  const findScheduleOverlapBlockerSql = database.prepare(`
    SELECT
      j.job_id,
      j.state,
      h.attempt_id AS execution_hold_attempt_id
    FROM jobs AS j
    LEFT JOIN execution_holds AS h
      ON h.job_id = j.job_id
     AND h.released_at IS NULL
    WHERE j.schedule_id = :scheduleId
      AND (:excludedJobId IS NULL OR j.job_id != :excludedJobId)
      AND (
        j.state IN ('queued', 'running', 'retry_wait', 'cancel_requested') OR
        (j.state = 'unknown' AND h.attempt_id IS NOT NULL)
      )
    ORDER BY j.created_at ASC, j.job_id ASC, h.attempt_id ASC
    LIMIT 1
  `);

  const completeScheduleSql = database.prepare(`
    UPDATE schedules
       SET status = 'disabled',
           completed_at = :completedAt,
           completion_occurrence_id = :occurrenceId,
           updated_at = :completedAt
     WHERE schedule_id = :scheduleId
       AND status = 'enabled'
       AND archived_at IS NULL
       AND completed_at IS NULL
  `);

  const findTriggerBindingSql = database.prepare(`
    SELECT
      j.trigger_input_json AS canonical_trigger_input_json,
      j.job_id,
      j.definition_id,
      j.definition_revision,
      j.label,
      j.schedule_id,
      j.schedule_revision,
      j.occurrence_id,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.time_zone AS occurrence_time_zone,
      o.lateness_ms AS occurrence_lateness_ms,
      j.state,
      j.created_at,
      j.queued_at,
      j.trigger_input_json,
      j.definition_snapshot_json
    FROM trigger_idempotency_bindings AS b
    JOIN jobs AS j ON j.job_id = b.job_id
    LEFT JOIN schedule_occurrences AS o ON o.occurrence_id = j.occurrence_id
    WHERE b.idempotency_key = ?
  `);

  const insertJobSql = database.prepare(`
    INSERT INTO jobs (
      job_id,
      definition_id,
      definition_revision,
      label,
      schedule_id,
      schedule_revision,
      occurrence_id,
      state,
      created_at,
      queued_at,
      trigger_input_json,
      definition_snapshot_json
    ) VALUES (
      :jobId,
      :definitionId,
      :definitionRevision,
      :label,
      :scheduleId,
      :scheduleRevision,
      :occurrenceId,
      'queued',
      :createdAt,
      :queuedAt,
      :triggerInputJson,
      :definitionSnapshotJson
    )
  `);

  const insertTriggerBindingSql = database.prepare(`
    INSERT INTO trigger_idempotency_bindings (
      idempotency_key,
      definition_id,
      job_id,
      created_at
    ) VALUES (
      :idempotencyKey,
      :definitionId,
      :jobId,
      :createdAt
    )
  `);

  const listJobsSql = database.prepare(`
    SELECT
      j.job_id,
      j.definition_id,
      j.definition_revision,
      j.label,
      j.schedule_id,
      j.state,
      j.created_at,
      j.queued_at,
      j.definition_snapshot_json,
      a.attempt_id,
      a.attempt_number,
      a.state AS attempt_state,
      a.claimed_at AS attempt_claimed_at,
      a.finished_at AS attempt_finished_at,
      a.outcome_code AS attempt_outcome_code,
      a.stdout_artifact_id,
      a.stderr_artifact_id,
      a.result_artifact_id,
      a.result_present,
      unknown_outcome.unknown_at,
      cancellation.disposition AS cancellation_disposition,
      timeout.disposition AS timeout_disposition
    FROM jobs AS j
    LEFT JOIN attempts AS a
      ON a.job_id = j.job_id
     AND a.attempt_number = (
       SELECT max(latest_attempt.attempt_number)
         FROM attempts AS latest_attempt
        WHERE latest_attempt.job_id = j.job_id
     )
    LEFT JOIN attempt_unknown_outcomes AS unknown_outcome
      ON unknown_outcome.attempt_id = a.attempt_id
    LEFT JOIN attempt_cancellations AS cancellation
      ON cancellation.attempt_id = a.attempt_id
    LEFT JOIN attempt_execution_timeouts AS timeout
      ON timeout.attempt_id = a.attempt_id
    WHERE (
      :state0 IS NULL OR
      j.state IN (:state0, :state1, :state2, :state3, :state4, :state5, :state6, :state7)
    ) AND (
      :concurrencyKey IS NULL OR
      json_extract(j.definition_snapshot_json, '$.concurrencyKey') = :concurrencyKey
    ) AND (
      :label IS NULL OR
      j.label = :label COLLATE BINARY
    ) AND (
      :createdAt IS NULL OR
      j.created_at < :createdAt OR
      (j.created_at = :createdAt AND j.job_id < :jobId)
    )
    ORDER BY j.created_at DESC, j.job_id DESC
    LIMIT :limit
  `);

  const inspectJobSql = database.prepare(`
    SELECT
      j.job_id,
      j.definition_id,
      j.definition_revision,
      j.label,
      j.schedule_id,
      j.schedule_revision,
      j.occurrence_id,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.time_zone AS occurrence_time_zone,
      o.lateness_ms AS occurrence_lateness_ms,
      j.state,
      j.created_at,
      j.queued_at,
      j.trigger_input_json,
      j.definition_snapshot_json
      FROM jobs AS j
      LEFT JOIN schedule_occurrences AS o ON o.occurrence_id = j.occurrence_id
     WHERE j.job_id = ?
  `);

  const inspectJobAttemptsSql = database.prepare(`
    SELECT
      attempt_id,
      job_id,
      attempt_number,
      ownership_fence,
      state,
      claimed_at,
      finished_at,
      outcome_code,
      exit_code,
      exit_signal,
      diagnostic,
      output_capture,
      stdout_artifact_id,
      stderr_artifact_id,
      stdout_bytes,
      stderr_bytes,
      result_capture,
      result_artifact_id,
      result_present,
      result_bytes,
      result_sha256,
      artifacts_expire_at,
      attempt_output_byte_limit,
      result_artifact_byte_limit
      FROM attempts
     WHERE job_id = ?
     ORDER BY attempt_number ASC
  `);

  const inspectAutomaticRetriesSql = database.prepare(`
    SELECT job_id, failed_attempt_id, failed_attempt_number,
           next_attempt_number, eligible_at, delay_ms, claimed_at
      FROM automatic_retries
     WHERE job_id = ?
     ORDER BY next_attempt_number ASC
  `);

  const inspectManualRetriesSql = database.prepare(`
    SELECT recovery_key, job_id, attempt_id, attempt_number, requested_at,
           claimed_at, duplicate_effects_acknowledged
      FROM manual_retries
     WHERE job_id = ?
     ORDER BY attempt_number ASC
  `);

  const findManualRetryByKeySql = database.prepare(`
    SELECT recovery_key, job_id, attempt_id, attempt_number, requested_at,
           claimed_at, duplicate_effects_acknowledged
      FROM manual_retries
     WHERE recovery_key = ?
  `);

  const pendingManualRetrySql = database.prepare(`
    SELECT recovery_key, job_id, attempt_id, attempt_number, requested_at,
           claimed_at, duplicate_effects_acknowledged
      FROM manual_retries
     WHERE job_id = ? AND claimed_at IS NULL
  `);

  const findManualRetryByAttemptSql = database.prepare(`
    SELECT recovery_key, job_id, attempt_id, attempt_number, requested_at,
           claimed_at, duplicate_effects_acknowledged
      FROM manual_retries
     WHERE attempt_id = ?
  `);

  const insertManualRetrySql = database.prepare(`
    INSERT INTO manual_retries (
      recovery_key, job_id, attempt_id, attempt_number, requested_at,
      duplicate_effects_acknowledged
    ) VALUES (
      :recoveryKey, :jobId, :attemptId, :attemptNumber, :requestedAt,
      :duplicateEffectsAcknowledged
    )
  `);

  const claimManualRetrySql = database.prepare(`
    UPDATE manual_retries
       SET claimed_at = :claimedAt
     WHERE attempt_id = :attemptId AND claimed_at IS NULL
  `);

  const latestAttemptNumberSql = database.prepare(`
    SELECT attempt_id, attempt_number
      FROM attempts
     WHERE job_id = ?
     ORDER BY attempt_number DESC
     LIMIT 1
  `);

  const pendingAutomaticRetryForJobSql = database.prepare(`
    SELECT 1 FROM automatic_retries
     WHERE job_id = ? AND claimed_at IS NULL
  `);

  const queueManualRetryJobSql = database.prepare(`
    UPDATE jobs SET state = 'queued'
     WHERE job_id = :jobId AND state = :expectedState
  `);

  const inspectUnknownOutcomesSql = database.prepare(`
    SELECT attempt_id, job_id, unknown_at, outcome_code, diagnostic,
           termination_evidence
      FROM attempt_unknown_outcomes
     WHERE job_id = ?
  `);

  const findUnknownOutcomeSql = database.prepare(`
    SELECT attempt_id, job_id, unknown_at, outcome_code, diagnostic,
           termination_evidence
      FROM attempt_unknown_outcomes
     WHERE attempt_id = ?
  `);

  const inspectExecutionHoldSql = database.prepare(`
    SELECT attempt_id, job_id, definition_id, definition_revision,
           concurrency_key, created_at, released_at, release_reason,
           duplicate_effects_acknowledged
      FROM execution_holds
     WHERE job_id = ?
     ORDER BY released_at IS NOT NULL ASC, created_at DESC, attempt_id DESC
     LIMIT 1
  `);

  const findExecutionHoldByAttemptSql = database.prepare(`
    SELECT attempt_id, job_id, definition_id, definition_revision,
           concurrency_key, created_at, released_at, release_reason,
           duplicate_effects_acknowledged
      FROM execution_holds
     WHERE attempt_id = ?
  `);

  const inspectLateEvidenceSql = database.prepare(`
    SELECT attempt_id, attached_at, packet_json
      FROM attempt_late_terminal_evidence
     WHERE attempt_id IN (
       SELECT attempt_id FROM attempts WHERE job_id = ?
     )
  `);

  const inspectCancellationSql = database.prepare(`
    SELECT request_id, attempt_id, job_id, ownership_fence, requested_at,
           signal_delivered_at, resolved_at, disposition
      FROM attempt_cancellations
     WHERE job_id = ?
     ORDER BY requested_at DESC, request_id DESC
     LIMIT 1
  `);

  const inspectWaitingCancellationSql = database.prepare(`
    SELECT request_id, job_id, requested_at
      FROM waiting_job_cancellations
     WHERE job_id = ?
  `);

  const insertWaitingCancellationSql = database.prepare(`
    INSERT INTO waiting_job_cancellations (request_id, job_id, requested_at)
    VALUES (:requestId, :jobId, :requestedAt)
  `);

  const cancelWaitingJobSql = database.prepare(`
    UPDATE jobs
       SET state = 'cancelled'
     WHERE job_id = :jobId
       AND state = :expectedState
  `);

  const findCancellationByAttemptSql = database.prepare(`
    SELECT request_id, attempt_id, job_id, ownership_fence, requested_at,
           signal_delivered_at, resolved_at, disposition
      FROM attempt_cancellations
     WHERE attempt_id = ?
  `);

  const activeCancellationsSql = database.prepare(`
    SELECT request_id AS requestId, attempt_id AS attemptId,
           job_id AS jobId, ownership_fence AS ownershipFence,
           requested_at AS requestedAt
      FROM attempt_cancellations
     WHERE disposition = 'requested'
     ORDER BY requested_at ASC, request_id ASC
  `);

  const insertCancellationSql = database.prepare(`
    INSERT INTO attempt_cancellations (
      request_id, attempt_id, job_id, ownership_fence, requested_at,
      disposition
    ) VALUES (
      :requestId, :attemptId, :jobId, :ownershipFence, :requestedAt,
      'requested'
    )
  `);

  const requestCancellationSql = database.prepare(`
    UPDATE jobs
       SET state = 'cancel_requested'
     WHERE job_id = :jobId
       AND state = 'running'
  `);

  const resolveCancellationSql = database.prepare(`
    UPDATE attempt_cancellations
       SET signal_delivered_at = :signalDeliveredAt,
           resolved_at = :resolvedAt,
           disposition = :disposition
     WHERE request_id = :requestId
       AND attempt_id = :attemptId
       AND ownership_fence = :ownershipFence
       AND disposition = 'requested'
  `);

  const inspectExecutionTimeoutSql = database.prepare(`
    SELECT timeout.request_id, timeout.attempt_id, timeout.job_id,
           timeout.ownership_fence, timeout.timeout_ms, timeout.started_at,
           timeout.requested_at, timeout.signal_delivered_at,
           timeout.resolved_at, timeout.disposition,
           timeout.automatic_retry_eligible
      FROM attempt_execution_timeouts AS timeout
      JOIN attempts AS attempt ON attempt.attempt_id = timeout.attempt_id
     WHERE timeout.job_id = ?
     ORDER BY attempt.attempt_number DESC
     LIMIT 1
  `);

  const inspectExecutionTimeoutsSql = database.prepare(`
    SELECT request_id, attempt_id, job_id, ownership_fence, timeout_ms,
           started_at, requested_at, signal_delivered_at, resolved_at,
           disposition, automatic_retry_eligible
      FROM attempt_execution_timeouts
     WHERE job_id = ?
     ORDER BY started_at ASC, request_id ASC
  `);

  const findExecutionTimeoutByAttemptSql = database.prepare(`
    SELECT request_id, attempt_id, job_id, ownership_fence, timeout_ms,
           started_at, requested_at, signal_delivered_at, resolved_at,
           disposition, automatic_retry_eligible
      FROM attempt_execution_timeouts
     WHERE attempt_id = ?
  `);

  const activeExecutionTimeoutsSql = database.prepare(`
    SELECT request_id AS requestId, attempt_id AS attemptId,
           job_id AS jobId, ownership_fence AS ownershipFence,
           timeout_ms AS timeoutMs, started_at AS startedAt,
           requested_at AS requestedAt, disposition AS status
      FROM attempt_execution_timeouts
     WHERE disposition IN ('pending', 'requested')
     ORDER BY started_at ASC, request_id ASC
  `);

  const insertExecutionTimeoutSql = database.prepare(`
    INSERT INTO attempt_execution_timeouts (
      request_id, attempt_id, job_id, ownership_fence, timeout_ms,
      started_at, disposition
    ) VALUES (
      :requestId, :attemptId, :jobId, :ownershipFence, :timeoutMs,
      :startedAt, 'pending'
    )
  `);

  const requestExecutionTimeoutSql = database.prepare(`
    UPDATE attempt_execution_timeouts
       SET requested_at = :requestedAt,
           disposition = 'requested'
     WHERE attempt_id = :attemptId
       AND ownership_fence = :ownershipFence
       AND disposition = 'pending'
       AND EXISTS (
         SELECT 1 FROM attempts AS a
          WHERE a.attempt_id = :attemptId AND a.state = 'running'
       )
  `);

  const resolveUnelapsedExecutionTimeoutSql = database.prepare(`
    UPDATE attempt_execution_timeouts
       SET resolved_at = :resolvedAt,
           disposition = 'not_reached',
           automatic_retry_eligible = 0
     WHERE attempt_id = :attemptId
       AND ownership_fence = :ownershipFence
       AND disposition = 'pending'
  `);

  const resolveExecutionTimeoutSql = database.prepare(`
    UPDATE attempt_execution_timeouts
       SET signal_delivered_at = :signalDeliveredAt,
           resolved_at = :resolvedAt,
           disposition = :disposition,
           automatic_retry_eligible = :automaticRetryEligible
     WHERE request_id = :requestId
       AND attempt_id = :attemptId
       AND ownership_fence = :ownershipFence
       AND disposition = 'requested'
  `);

  const durableRecordCountsSql = database.prepare(`
    SELECT
      (SELECT count(*) FROM definitions) AS definitions,
      (SELECT count(*) FROM definition_revisions) AS definitionRevisions,
      (SELECT count(*) FROM schedules) AS schedules,
      (SELECT count(*) FROM schedule_revisions) AS scheduleRevisions,
      (SELECT count(*) FROM schedule_occurrences) AS scheduleOccurrences,
      (SELECT count(*) FROM jobs) AS jobs,
      (SELECT count(*) FROM attempts) AS attempts,
      (SELECT count(*) FROM automatic_retries) AS automaticRetries,
      (SELECT count(*) FROM manual_retries) AS manualRetries,
      (SELECT count(*) FROM execution_holds) AS executionHolds,
      (SELECT count(*) FROM attempt_unknown_outcomes) AS unknownOutcomes,
      (SELECT count(*) FROM attempt_late_terminal_evidence)
        AS lateTerminalEvidence,
      (SELECT count(*) FROM trigger_idempotency_bindings)
        AS triggerIdempotencyBindings,
      (SELECT count(*) FROM attempt_cancellations) AS attemptCancellations,
      (SELECT count(*) FROM waiting_job_cancellations)
        AS waitingCancellations,
      (SELECT count(*) FROM attempt_execution_timeouts) AS executionTimeouts,
      (SELECT count(*) FROM attempt_artifacts) AS attemptArtifacts,
      (SELECT count(*) FROM queue_events) AS queueEvents
  `);

  const queueDepthSql = database.prepare(`
    SELECT state, count(*) AS count
      FROM jobs
     GROUP BY state
  `);

  const deadLetterCountSql = database.prepare(`
    SELECT count(*) AS count FROM jobs WHERE state = 'failed'
  `);

  const capacityUsageSql = database.prepare(`
    SELECT
      (SELECT count(*)
         FROM attempts AS a
        WHERE a.state = 'running'
          AND NOT EXISTS (
            SELECT 1 FROM attempt_unknown_outcomes AS u
             WHERE u.attempt_id = a.attempt_id
          )) AS activeAttempts,
      (SELECT count(*)
         FROM execution_holds AS h
        WHERE h.released_at IS NULL) AS executionHolds
  `);

  const capacityUsageReferencesSql = database.prepare(`
    SELECT kind, attemptId, jobId
      FROM (
        SELECT 'active_attempt' AS kind, a.attempt_id AS attemptId,
               a.job_id AS jobId, a.claimed_at AS orderedAt
          FROM attempts AS a
         WHERE a.state = 'running'
           AND NOT EXISTS (
             SELECT 1 FROM attempt_unknown_outcomes AS u
              WHERE u.attempt_id = a.attempt_id
           )
        UNION ALL
        SELECT 'execution_hold' AS kind, h.attempt_id AS attemptId,
               h.job_id AS jobId, h.created_at AS orderedAt
          FROM execution_holds AS h
         WHERE h.released_at IS NULL
      )
     ORDER BY CASE kind WHEN 'execution_hold' THEN 0 ELSE 1 END,
              orderedAt ASC, attemptId ASC
     LIMIT 51
  `);

  const nextQueuedJobSql = database.prepare(`
    SELECT
      j.job_id,
      j.definition_id,
      j.definition_revision,
      j.schedule_id,
      j.schedule_revision,
      j.occurrence_id,
      o.scheduled_at AS occurrence_scheduled_at,
      o.local_minute AS occurrence_local_minute,
      o.time_zone AS occurrence_time_zone,
      o.lateness_ms AS occurrence_lateness_ms,
      j.state,
      j.created_at,
      j.queued_at,
      j.trigger_input_json,
      j.definition_snapshot_json
      FROM jobs AS j
      JOIN definition_revisions AS candidate_revision
        ON candidate_revision.definition_id = j.definition_id
       AND candidate_revision.revision = j.definition_revision
      LEFT JOIN schedule_occurrences AS o ON o.occurrence_id = j.occurrence_id
     WHERE (
         j.state = 'queued' OR
         (j.state = 'retry_wait' AND EXISTS (
           SELECT 1 FROM eligible_automatic_retries AS eligible_retry
            WHERE eligible_retry.job_id = j.job_id
         ))
       )
       AND (
         (SELECT count(*)
            FROM attempts AS active_attempt
           WHERE active_attempt.state = 'running'
             AND NOT EXISTS (
               SELECT 1
                 FROM attempt_unknown_outcomes AS unknown_outcome
                WHERE unknown_outcome.attempt_id = active_attempt.attempt_id
             )) +
         (SELECT count(*)
            FROM execution_holds AS active_hold
           WHERE active_hold.released_at IS NULL)
       ) < :capacity
       AND (
         candidate_revision.concurrency_key IS NULL OR
         (
           NOT EXISTS (
             SELECT 1
               FROM attempts AS active_attempt
               JOIN jobs AS active_job
                 ON active_job.job_id = active_attempt.job_id
               JOIN definition_revisions AS active_revision
                 ON active_revision.definition_id = active_job.definition_id
                AND active_revision.revision = active_job.definition_revision
              WHERE active_attempt.state = 'running'
                AND NOT EXISTS (
                  SELECT 1
                    FROM attempt_unknown_outcomes AS unknown_outcome
                   WHERE unknown_outcome.attempt_id = active_attempt.attempt_id
                )
                AND active_revision.concurrency_key =
                    candidate_revision.concurrency_key
           )
           AND NOT EXISTS (
             SELECT 1
               FROM execution_holds AS active_hold
              WHERE active_hold.released_at IS NULL
                AND active_hold.concurrency_key =
                    candidate_revision.concurrency_key
           )
         )
       )
     ORDER BY
       CASE
         WHEN j.state = 'queued' THEN coalesce(
           (SELECT pending_manual.requested_at
              FROM manual_retries AS pending_manual
             WHERE pending_manual.job_id = j.job_id
               AND pending_manual.claimed_at IS NULL),
           j.queued_at
         )
         ELSE (
           SELECT pending_retry.eligible_at
             FROM automatic_retries AS pending_retry
            WHERE pending_retry.job_id = j.job_id
              AND pending_retry.claimed_at IS NULL
         )
       END ASC,
       j.job_id ASC
     LIMIT 1
  `);

  const claimJobSql = database.prepare(`
    UPDATE jobs
       SET state = 'running'
     WHERE job_id = :jobId
       AND state = :expectedState
  `);

  const pendingAutomaticRetrySql = database.prepare(`
    SELECT job_id, failed_attempt_id, failed_attempt_number,
           next_attempt_number, eligible_at, delay_ms, claimed_at
      FROM automatic_retries
     WHERE job_id = ?
       AND claimed_at IS NULL
  `);

  const claimAutomaticRetrySql = database.prepare(`
    UPDATE automatic_retries
       SET claimed_at = :claimedAt
     WHERE job_id = :jobId
       AND next_attempt_number = :nextAttemptNumber
       AND claimed_at IS NULL
  `);

  const insertAttemptSql = database.prepare(`
    INSERT INTO attempts (
      attempt_id,
      job_id,
      attempt_number,
      ownership_fence,
      state,
      claimed_at,
      output_capture,
      stdout_artifact_id,
      stderr_artifact_id,
      result_capture,
      result_artifact_id,
      lease_heartbeat_at,
      attempt_output_byte_limit,
      result_artifact_byte_limit
    ) VALUES (
      :attemptId,
      :jobId,
      :attemptNumber,
      :ownershipFence,
      'running',
      :claimedAt,
      1,
      :stdoutArtifactId,
      :stderrArtifactId,
      1,
      :resultArtifactId,
      :leaseHeartbeatAt,
      :attemptOutputByteLimit,
      :resultArtifactByteLimit
    )
  `);

  const activeAttemptLeasesSql = database.prepare(`
    SELECT
      attempt_id AS attemptId,
      job_id AS jobId,
      ownership_fence AS ownershipFence,
      lease_heartbeat_at AS leaseHeartbeatAt
      FROM attempts AS a
     WHERE state = 'running'
       AND NOT EXISTS (
         SELECT 1 FROM attempt_unknown_outcomes AS u
          WHERE u.attempt_id = a.attempt_id
       )
     ORDER BY claimed_at ASC, attempt_id ASC
  `);

  const activeExecutionHoldsSql = database.prepare(`
    SELECT attempt_id, job_id, definition_id, definition_revision,
           concurrency_key, created_at, released_at, release_reason,
           duplicate_effects_acknowledged
      FROM execution_holds
     WHERE released_at IS NULL
     ORDER BY created_at ASC, attempt_id ASC
  `);

  const heartbeatAttemptLeaseSql = database.prepare(`
    UPDATE attempts
       SET lease_heartbeat_at = :heartbeatAt
     WHERE attempt_id = :attemptId
       AND ownership_fence = :ownershipFence
       AND state = 'running'
  `);

  const findAttemptSql = database.prepare(`
    SELECT
      a.attempt_id,
      a.job_id,
      a.attempt_number,
      a.ownership_fence,
      a.state,
      a.claimed_at,
      a.finished_at,
      a.outcome_code,
      a.exit_code,
      a.exit_signal,
      a.diagnostic,
      a.output_capture,
      a.stdout_artifact_id,
      a.stderr_artifact_id,
      a.stdout_bytes,
      a.stderr_bytes,
      a.result_capture,
      a.result_artifact_id,
      a.result_present,
      a.result_bytes,
      a.result_sha256,
      a.artifacts_expire_at,
      a.attempt_output_byte_limit,
      a.result_artifact_byte_limit,
      j.definition_id,
      j.definition_revision,
      j.definition_snapshot_json,
      j.state AS job_state
      FROM attempts AS a
      JOIN jobs AS j ON j.job_id = a.job_id
     WHERE a.attempt_id = ?
  `);

  const finalizeAttemptSql = database.prepare(`
    UPDATE attempts
       SET state = :state,
           finished_at = :finishedAt,
           outcome_code = :outcomeCode,
           exit_code = :exitCode,
           exit_signal = :exitSignal,
           diagnostic = :diagnostic,
           stdout_bytes = :stdoutBytes,
           stderr_bytes = :stderrBytes,
           result_present = :resultPresent,
           result_bytes = :resultBytes,
           result_sha256 = :resultSha256,
           artifacts_expire_at = :artifactsExpireAt
     WHERE attempt_id = :attemptId
       AND ownership_fence = :ownershipFence
       AND state = 'running'
  `);

  const insertAutomaticRetrySql = database.prepare(`
    INSERT INTO automatic_retries (
      job_id, failed_attempt_id, failed_attempt_number,
      next_attempt_number, eligible_at, delay_ms
    ) VALUES (
      :jobId, :failedAttemptId, :failedAttemptNumber,
      :nextAttemptNumber, :eligibleAt, :delayMs
    )
  `);

  const insertUnknownOutcomeSql = database.prepare(`
    INSERT INTO attempt_unknown_outcomes (
      attempt_id, job_id, unknown_at, outcome_code, diagnostic,
      termination_evidence
    ) VALUES (
      :attemptId, :jobId, :unknownAt, 'EXECUTION_OUTCOME_UNKNOWN', :diagnostic,
      :terminationEvidence
    )
  `);

  const insertExecutionHoldSql = database.prepare(`
    INSERT INTO execution_holds (
      attempt_id, job_id, definition_id, definition_revision,
      concurrency_key, created_at
    ) VALUES (
      :attemptId, :jobId, :definitionId, :definitionRevision,
      :concurrencyKey, :createdAt
    )
  `);

  const findLateEvidenceSql = database.prepare(`
    SELECT attempt_id, attached_at, packet_json
      FROM attempt_late_terminal_evidence
     WHERE attempt_id = ?
  `);

  const insertLateEvidenceSql = database.prepare(`
    INSERT INTO attempt_late_terminal_evidence (
      attempt_id, attached_at, packet_json
    ) VALUES (:attemptId, :attachedAt, :packetJson)
  `);

  const setAttemptArtifactExpirySql = database.prepare(`
    UPDATE attempts
       SET artifacts_expire_at = :artifactsExpireAt
     WHERE attempt_id = :attemptId
       AND artifacts_expire_at IS NULL
  `);

  const releaseExecutionHoldSql = database.prepare(`
    UPDATE execution_holds
       SET released_at = :releasedAt,
           release_reason = :releaseReason,
           duplicate_effects_acknowledged = :acknowledged
     WHERE attempt_id = :attemptId
       AND released_at IS NULL
  `);

  const findOutputArtifactSql = database.prepare(`
    SELECT
      attempt_id,
      state,
      output_capture,
      stdout_artifact_id,
      stderr_artifact_id,
      stdout_bytes,
      stderr_bytes,
      artifacts_expire_at
      FROM attempts
     WHERE stdout_artifact_id = ? OR stderr_artifact_id = ?
  `);

  const artifactsForJobSql = database.prepare(`
    SELECT artifact_id, attempt_id, artifact_kind, total_bytes, sha256,
           expires_at, expired_at
      FROM attempt_artifacts
     WHERE attempt_id IN (SELECT attempt_id FROM attempts WHERE job_id = ?)
  `);

  const findArtifactSql = database.prepare(`
    SELECT artifact_id, attempt_id, artifact_kind, total_bytes, sha256,
           expires_at, expired_at
      FROM attempt_artifacts
     WHERE artifact_id = ?
  `);

  const insertArtifactSql = database.prepare(`
    INSERT OR IGNORE INTO attempt_artifacts (
      artifact_id, attempt_id, artifact_kind, total_bytes, sha256, expires_at
    ) VALUES (
      :artifactId, :attemptId, :artifactKind, :totalBytes, :sha256, :expiresAt
    )
  `);

  const artifactPreparationSql = database.prepare(`
    SELECT
      a.attempt_id, a.job_id, a.attempt_number, a.ownership_fence, a.state,
      a.claimed_at, a.finished_at, a.outcome_code, a.exit_code,
      a.exit_signal, a.diagnostic, a.output_capture, a.stdout_artifact_id,
      a.stderr_artifact_id, a.stdout_bytes, a.stderr_bytes, a.result_capture,
      a.result_artifact_id, a.result_present, a.result_bytes,
      a.result_sha256, a.artifacts_expire_at, a.attempt_output_byte_limit,
      a.result_artifact_byte_limit
      FROM attempts AS a
      LEFT JOIN attempt_unknown_outcomes AS u ON u.attempt_id = a.attempt_id
      LEFT JOIN execution_holds AS h ON h.attempt_id = a.attempt_id
     WHERE a.artifacts_expire_at IS NOT NULL
       AND (
         (u.attempt_id IS NULL AND a.state IN ('succeeded', 'failed')) OR
         (u.attempt_id IS NOT NULL AND
           ((h.attempt_id IS NULL AND u.termination_evidence = 'host_reboot') OR
            h.released_at IS NOT NULL))
       )
     ORDER BY a.attempt_id ASC
  `);

  const interruptedArtifactCollectionSql = database.prepare(`
    SELECT ar.artifact_id, ar.attempt_id, ar.artifact_kind, ar.total_bytes,
           ar.sha256, ar.expires_at, ar.expired_at, a.output_capture
      FROM attempt_artifacts AS ar
      JOIN attempts AS a ON a.attempt_id = ar.attempt_id
     WHERE ar.expired_at IS NULL
       AND ar.collection_started_at IS NOT NULL
     ORDER BY ar.collection_started_at ASC, ar.artifact_id ASC
  `);

  const eligibleArtifactsSql = database.prepare(`
    SELECT ar.artifact_id, ar.attempt_id, ar.artifact_kind, ar.total_bytes,
           ar.sha256, ar.expires_at, ar.expired_at, a.output_capture
      FROM attempt_artifacts AS ar
      JOIN attempts AS a ON a.attempt_id = ar.attempt_id
      LEFT JOIN attempt_unknown_outcomes AS u ON u.attempt_id = a.attempt_id
      LEFT JOIN execution_holds AS h ON h.attempt_id = a.attempt_id
     WHERE ar.expired_at IS NULL
       AND ar.collection_started_at IS NULL
       AND ar.expires_at <= ?
       AND (
         (u.attempt_id IS NULL AND a.state IN ('succeeded', 'failed')) OR
         (u.attempt_id IS NOT NULL AND
           ((h.attempt_id IS NULL AND u.termination_evidence = 'host_reboot') OR
            h.released_at IS NOT NULL))
       )
     ORDER BY ar.expires_at ASC, ar.artifact_id ASC
  `);

  const beginArtifactCollectionSql = database.prepare(`
    UPDATE attempt_artifacts
       SET collection_started_at = :collectionStartedAt
     WHERE artifact_id = :artifactId
       AND collection_started_at IS NULL
       AND expired_at IS NULL
  `);

  const cancelArtifactCollectionSql = database.prepare(`
    UPDATE attempt_artifacts
       SET collection_started_at = NULL
     WHERE artifact_id = :artifactId
       AND expired_at IS NULL
  `);

  const markArtifactExpiredSql = database.prepare(`
    UPDATE attempt_artifacts
       SET expired_at = :expiredAt
     WHERE artifact_id = :artifactId
       AND collection_started_at IS NOT NULL
       AND expired_at IS NULL
  `);

  const finalizeJobSql = database.prepare(`
    UPDATE jobs
       SET state = :state
     WHERE job_id = :jobId
       AND state IN ('running', 'cancel_requested')
  `);

  const deleteEventsByAgeSql = database.prepare(`
    DELETE FROM queue_events
     WHERE created_at <= ?
  `);

  const retainedEventCountSql = database.prepare(`
    SELECT count(*) AS count
      FROM queue_events
  `);

  const deleteOldestEventsSql = database.prepare(`
    DELETE FROM queue_events
     WHERE event_id IN (
       SELECT event_id
         FROM queue_events
        ORDER BY event_id ASC
        LIMIT ?
     )
  `);

  const eventBoundsSql = database.prepare(`
    SELECT
      event_id,
      created_at
      FROM queue_events
     ORDER BY event_id ASC
     LIMIT 1
  `);

  const latestRetainedEventSql = database.prepare(`
    SELECT event_id, created_at
      FROM queue_events
     ORDER BY event_id DESC
     LIMIT 1
  `);

  const nextRetainedEventSql = database.prepare(`
    SELECT event_id, created_at
      FROM queue_events
     WHERE event_id > ?
     ORDER BY event_id ASC
     LIMIT 1
  `);

  const latestEventSequenceSql = database.prepare(`
    SELECT seq
      FROM sqlite_sequence
     WHERE name = 'queue_events'
  `);

  const catchUpEventsSql = database.prepare(`
    SELECT
      event_id,
      created_at,
      event_code,
      definition_id,
      definition_revision,
      schedule_id,
      schedule_revision,
      occurrence_id,
      job_id,
      details_json
      FROM queue_events
     WHERE event_id > ?
       AND event_id <= ?
     ORDER BY event_id ASC
     LIMIT ?
  `);

  const eventCountLimit =
    readinessContext.hostConfiguration.retention.eventCount;
  const initialRetainedEventCount = (
    retainedEventCountSql.get() as { readonly count: number }
  ).count;
  // Only the Queue daemon writes SQLite. Consume known headroom after appends,
  // but never restore it from transactional deletes because a later rollback
  // could make that optimistic cache incorrect. Reaching zero merely falls
  // back to an exact count, so rollback can only cause extra work.
  let appendEventCountHeadroom = Math.max(
    0,
    eventCountLimit - initialRetainedEventCount,
  );
  let catchUpCountRetentionRequired =
    initialRetainedEventCount > eventCountLimit;
  const pruneQueueEvents = (
    now: string,
    enforceCountRetention: boolean,
  ): void => {
    const eventRetention = readinessContext.hostConfiguration.retention;
    const cutoffMilliseconds = Math.max(
      Date.parse(now) - eventRetention.eventMs,
      -8_640_000_000_000_000,
    );
    const cutoff = new Date(cutoffMilliseconds).toISOString();
    deleteEventsByAgeSql.run(cutoff);
    if (!enforceCountRetention) return;
    const retainedEventCount = (
      retainedEventCountSql.get() as { readonly count: number }
    ).count;
    const excessEventCount = retainedEventCount - eventCountLimit;
    if (excessEventCount > 0) deleteOldestEventsSql.run(excessEventCount);
  };

  const appendEvent = (event: {
    readonly createdAt: string;
    readonly eventCode: string;
    readonly definitionId?: string;
    readonly definitionRevision?: number;
    readonly scheduleId?: string;
    readonly scheduleRevision?: number;
    readonly occurrenceId?: string;
    readonly jobId?: string;
    readonly details: Readonly<Record<string, unknown>>;
  }): void => {
    insertEvent.run({
      createdAt: event.createdAt,
      eventCode: event.eventCode,
      definitionId: event.definitionId ?? null,
      definitionRevision: event.definitionRevision ?? null,
      scheduleId: event.scheduleId ?? null,
      scheduleRevision: event.scheduleRevision ?? null,
      occurrenceId: event.occurrenceId ?? null,
      detailsJson: canonicalJson(event.details),
      jobId: event.jobId ?? null,
    });
    const enforceCountRetention =
      catchUpCountRetentionRequired || appendEventCountHeadroom === 0;
    if (appendEventCountHeadroom > 0) appendEventCountHeadroom -= 1;
    pruneQueueEvents(event.createdAt, enforceCountRetention);
  };

  const enabledScheduleReferences = (
    definitionId: string,
  ): readonly (ScheduleInspectResult & { readonly snapshotHash: string })[] =>
    (
      enabledScheduleReferencesSql.all(
        definitionId,
      ) as unknown as readonly ScheduleRevisionRow[]
    ).map((row) => ({
      ...inspectScheduleRevisionRow(row),
      snapshotHash: row.schedule_snapshot_hash,
    }));

  const buildProtectionEvaluation = (
    operation: DefinitionProtectionOperation,
    definitionId: string,
    definitionStatus: DefinitionStatus,
    currentRevision: number,
    candidateRevision: number,
    candidateSnapshotHash: string,
    candidatePayload?: DefinitionApplyPayload,
  ): DefinitionProtectionEvaluation => {
    const schedules = enabledScheduleReferences(definitionId);
    const findings: DiagnosticFinding[] = [];

    for (const schedule of schedules) {
      if (operation === "definition archive") {
        findings.push({
          code: "DEFINITION_ENABLED_SCHEDULE_REFERENCE",
          severity: "error",
          message: "Enabled Schedule references the Definition being archived.",
          evidence: {
            path: "/definitionId",
            scheduleId: schedule.scheduleId,
            scheduleRevision: schedule.revision,
            definitionId,
            candidateRevision,
          },
          nextAction: `Disable, archive, or retarget Schedule ${JSON.stringify(schedule.scheduleId)} at revision ${schedule.revision}, then retry archiving Definition ${JSON.stringify(definitionId)}.`,
        });
        continue;
      }

      if (candidatePayload === undefined) {
        throw malformedDefinitionState(
          "definition/protection",
          "candidate Definition payload is missing",
        );
      }
      const canonicalInput = canonicalJson(schedule.triggerInput);
      const inputBytes = Buffer.byteLength(canonicalInput, "utf8");
      const definitionLimit = candidatePayload.resourceLimits.triggerInputBytes;
      const hostLimit =
        readinessContext.hostConfiguration.resources.triggerInputBytes;
      const effectiveLimit = Math.min(definitionLimit, hostLimit);
      if (inputBytes > effectiveLimit) {
        findings.push({
          code: "SCHEDULE_TRIGGER_INPUT_TOO_LARGE",
          severity: "error",
          message:
            "Enabled Schedule Trigger input exceeds the candidate Definition byte ceiling.",
          evidence: {
            path: "/triggerInput",
            scheduleId: schedule.scheduleId,
            scheduleRevision: schedule.revision,
            definitionId,
            candidateRevision,
            inputBytes,
            definitionLimitBytes: definitionLimit,
            hostLimitBytes: hostLimit,
            effectiveLimitBytes: effectiveLimit,
          },
          nextAction: `Reduce the Trigger input in Schedule ${JSON.stringify(schedule.scheduleId)}, disable or archive that Schedule, or raise the candidate Definition limit without exceeding the loaded Host ceiling, then retry the Definition apply.`,
        });
      }

      const validation = evaluateTriggerInput(
        definitionId,
        candidateRevision,
        candidatePayload.triggerInputSchema,
        schedule.triggerInput,
        canonicalInput,
        effectiveLimit,
      );
      for (const finding of validation.findings) {
        findings.push({
          code: "SCHEDULE_TRIGGER_INPUT_SCHEMA_VIOLATION",
          severity: "error",
          message:
            "Enabled Schedule Trigger input violates the candidate Definition schema.",
          evidence: {
            ...finding.evidence,
            scheduleId: schedule.scheduleId,
            scheduleRevision: schedule.revision,
            definitionId,
            candidateRevision,
          },
          nextAction: `Correct the reported Trigger input path in Schedule ${JSON.stringify(schedule.scheduleId)}, disable or archive that Schedule, or change the candidate Definition schema, then retry the Definition apply.`,
        });
      }
    }

    findings.sort((left, right) => {
      for (const field of [
        "scheduleId",
        "path",
        "schemaPath",
        "code",
      ] as const) {
        const leftValue =
          field === "code" ? left.code : String(left.evidence[field] ?? "");
        const rightValue =
          field === "code" ? right.code : String(right.evidence[field] ?? "");
        const compared =
          leftValue < rightValue ? -1 : leftValue > rightValue ? 1 : 0;
        if (compared !== 0) return compared;
      }
      return 0;
    });
    const summary = summarizeDefinitionProtectionFindings(findings);
    const base = {
      operation,
      definitionId,
      definitionStatus,
      currentRevision,
      candidateRevision,
      summary,
      findings,
    } as const;
    const sources = {
      candidateSnapshotHash,
      schedules: schedules.map((schedule) => ({
        scheduleId: schedule.scheduleId,
        revision: schedule.revision,
        snapshotHash: schedule.snapshotHash,
      })),
    };
    return {
      ...base,
      checkedAt: nowIsoString(clock),
      fingerprint: fingerprintDefinitionProtection(base, sources),
    };
  };

  const assertProtectionCursorCurrent = (
    evaluation: DefinitionProtectionEvaluation,
    expectation: DefinitionProtectionCursorExpectation | undefined,
  ): void => {
    if (expectation === undefined) return;
    if (
      expectation.definitionStatus !== evaluation.definitionStatus ||
      expectation.currentRevision !== evaluation.currentRevision ||
      expectation.candidateRevision !== evaluation.candidateRevision ||
      expectation.fingerprint !== evaluation.fingerprint
    ) {
      throw staleDefinitionProtectionCursor(
        evaluation.operation,
        evaluation.definitionId,
      );
    }
  };

  const validateScheduleReference = (
    payload: ScheduleApplyPayload,
    requireEnabled: boolean,
    operation: "schedule apply" | "schedule enable",
  ): void => {
    if (!definitionExists(database, payload.definitionId)) {
      throw scheduleDefinitionMissing(payload.definitionId, operation);
    }
    if (!requireEnabled) return;

    const definition = definitionRow(database, payload.definitionId);
    const status = parseDefinitionStatus(
      definition.status,
      definition.archived_at,
      "status",
    );
    if (status !== "enabled") {
      throw new QueueDiagnosticError({
        code: "SCHEDULE_DEFINITION_NOT_ENABLED",
        message: "Schedule requires an enabled current Definition.",
        evidence: {
          definitionId: payload.definitionId,
          definitionRevision: definition.current_revision,
          definitionStatus: status,
          operation,
        },
        nextAction:
          "Enable the referenced Definition, or update the Schedule to an enabled compatible Definition, then retry.",
      });
    }

    const selected = inspectRevisionRow(
      revisionRow(database, payload.definitionId, definition.current_revision),
    );
    const definitionPayloadValue = definitionPayload(selected);
    const canonicalInput = canonicalJson(payload.triggerInput);
    const inputBytes = Buffer.byteLength(canonicalInput, "utf8");
    const definitionLimit =
      definitionPayloadValue.resourceLimits.triggerInputBytes;
    const hostLimit =
      readinessContext.hostConfiguration.resources.triggerInputBytes;
    const effectiveLimit = Math.min(definitionLimit, hostLimit);
    if (inputBytes > effectiveLimit) {
      throw new QueueDiagnosticError({
        code: "SCHEDULE_TRIGGER_INPUT_TOO_LARGE",
        message: "Schedule Trigger input exceeds its effective byte ceiling.",
        evidence: {
          definitionId: payload.definitionId,
          definitionRevision: definition.current_revision,
          inputBytes,
          definitionLimitBytes: definitionLimit,
          hostLimitBytes: hostLimit,
          effectiveLimitBytes: effectiveLimit,
          operation,
        },
        nextAction:
          "Reduce the Schedule Trigger input or apply and enable a compatible Definition with an allowed higher limit, then retry.",
      });
    }
    const evaluation = evaluateTriggerInput(
      payload.definitionId,
      definition.current_revision,
      definitionPayloadValue.triggerInputSchema,
      payload.triggerInput,
      canonicalInput,
      effectiveLimit,
    );
    if (evaluation.findings.length > 0) {
      const validation = buildTriggerValidationPage(evaluation, 200);
      throw new QueueDiagnosticError({
        code: "SCHEDULE_TRIGGER_INPUT_INVALID",
        message:
          "Schedule Trigger input does not satisfy the current Definition revision.",
        evidence: {
          definitionId: payload.definitionId,
          definitionRevision: definition.current_revision,
          findingCount: evaluation.findings.length,
          operation,
        },
        nextAction: validation.hasMore
          ? "Inspect the current Definition Trigger input schema and correct all Schedule input violations, then retry."
          : "Correct every reported Schedule Trigger input path or select a compatible enabled Definition, then retry.",
        ...(validation.hasMore ? {} : { validation }),
      });
    }
  };

  const prepareLateEvidenceArtifacts = (): void => {
    const attempts = artifactPreparationSql.all() as unknown as AttemptRow[];
    database.exec("BEGIN IMMEDIATE");
    try {
      for (const attempt of attempts) {
        const late = findLateEvidenceSql.get(attempt.attempt_id) as
          LateEvidenceRow | undefined;
        if (late === undefined) continue;
        const packet = parseTerminalAttemptPacket(JSON.parse(late.packet_json));
        if (packet === undefined || attempt.artifacts_expire_at === null) {
          throw malformedDefinitionState(
            "attempt/lateEvidence",
            "late terminal evidence cannot be prepared for retention",
          );
        }
        const retainedArtifacts = new Map<string, ArtifactRow>();
        for (const reference of [
          packet.output?.stdout,
          packet.output?.stderr,
          packet.result ?? undefined,
        ]) {
          if (reference === undefined) continue;
          const retained = findArtifactSql.get(reference.artifactId) as
            ArtifactRow | undefined;
          if (retained !== undefined) {
            retainedArtifacts.set(
              retained.artifact_id,
              parseArtifactRow(retained),
            );
          }
        }
        const outputInspection = terminalPacketOutputMetadata(
          attempt as AttemptFinalizationRow,
          packet,
          stateRoot,
          retainedArtifacts,
        );
        const resultInspection = terminalPacketResult(
          attempt as AttemptFinalizationRow,
          packet,
          stateRoot,
          packet.result === undefined || packet.result === null
            ? undefined
            : retainedArtifacts.get(packet.result.artifactId),
        );
        if (
          outputInspection.status !== "valid" ||
          resultInspection.status !== "valid"
        ) {
          throw malformedDefinitionState(
            "attempt/lateEvidence/artifact",
            "late evidence retention metadata is incomplete",
          );
        }
        const output = outputInspection.value;
        insertArtifactSql.run({
          artifactId: attempt.stdout_artifact_id,
          attemptId: attempt.attempt_id,
          artifactKind: "stdout",
          totalBytes: output.stdoutBytes,
          sha256: output.stdoutSha256,
          expiresAt: attempt.artifacts_expire_at,
        });
        insertArtifactSql.run({
          artifactId: attempt.stderr_artifact_id,
          attemptId: attempt.attempt_id,
          artifactKind: "stderr",
          totalBytes: output.stderrBytes,
          sha256: output.stderrSha256,
          expiresAt: attempt.artifacts_expire_at,
        });
        if (packet.result !== undefined && packet.result !== null) {
          insertArtifactSql.run({
            artifactId: packet.result.artifactId,
            attemptId: attempt.attempt_id,
            artifactKind: "result",
            totalBytes: packet.result.totalBytes,
            sha256: packet.result.sha256,
            expiresAt: attempt.artifacts_expire_at,
          });
        }
      }
      database.exec("COMMIT");
    } catch (error) {
      rollback(database);
      database.close();
      throw error;
    }
  };

  type CollectableArtifact = ArtifactRow & { readonly output_capture: number };
  const finishArtifactCollection = async (
    artifact: CollectableArtifact,
    expiredAt: string,
  ): Promise<boolean> => {
    try {
      if (!(
        artifact.artifact_kind !== "result" &&
        artifact.output_capture === 0 &&
        artifact.total_bytes === 0
      )) {
        await removeArtifactBytes({
          artifactId: artifact.artifact_id,
          kind: artifact.artifact_kind,
        });
      }
    } catch {
      cancelArtifactCollectionSql.run({ artifactId: artifact.artifact_id });
      return false;
    }
    return (
      markArtifactExpiredSql.run({
        artifactId: artifact.artifact_id,
        expiredAt,
      }).changes === 1
    );
  };

  const reconcileInterruptedArtifactCollection =
    async (): Promise<ArtifactCollectionResult> => {
      const now = nowIsoString(clock);
      const interrupted =
        interruptedArtifactCollectionSql.all() as unknown as CollectableArtifact[];
      let expired = 0;
      let failed = 0;
      for (const artifact of interrupted) {
        if (await finishArtifactCollection(artifact, now)) {
          expired += 1;
        } else {
          failed += 1;
        }
      }
      return { eligible: interrupted.length, expired, failed };
    };

  prepareLateEvidenceArtifacts();

  const state: QueueState = {
    applyDefinition(
      document: DefinitionApplyDocument,
      protection,
    ): DefinitionApplyResult {
      const payload = extractDefinitionPayload(document);
      const snapshotHash = hashDefinitionApplyPayload(payload);
      const now = nowIsoString(clock);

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
          appendEvent({
            createdAt: now,
            eventCode: "DEFINITION_APPLIED",
            definitionId,
            definitionRevision: 1,
            details: {
              created: true,
              definitionId,
              revision: 1,
              status: "disabled",
            },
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
        const status = parseDefinitionStatus(
          definition.status,
          definition.archived_at,
          "status",
        );
        const currentRow = revisionRow(database, definitionId, currentRevision);
        const candidateRevision = currentRevision + 1;
        const cursorExpectation = protection?.cursorExpectation;
        if (
          cursorExpectation !== undefined &&
          (status !== "enabled" ||
            cursorExpectation.definitionStatus !== status ||
            cursorExpectation.currentRevision !== currentRevision ||
            cursorExpectation.candidateRevision !== candidateRevision)
        ) {
          throw staleDefinitionProtectionCursor(
            "definition apply",
            definitionId,
          );
        }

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

        const nextRevision = candidateRevision;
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
          (status !== "disabled" || hasDefinitionHostCeilingFinding(readiness))
        ) {
          throw readinessError(readiness, "definition apply");
        }

        if (status === "enabled") {
          const evaluation = buildProtectionEvaluation(
            "definition apply",
            definitionId,
            status,
            currentRevision,
            nextRevision,
            snapshotHash,
            payload,
          );
          assertProtectionCursorCurrent(evaluation, cursorExpectation);
          if (evaluation.findings.length > 0) {
            throw new DefinitionProtectionError(
              "SCHEDULE_INPUT_INCOMPATIBLE",
              evaluation,
            );
          }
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
        appendEvent({
          createdAt: now,
          eventCode: "DEFINITION_APPLIED",
          definitionId,
          definitionRevision: nextRevision,
          details: {
            baseRevision: document.baseRevision,
            definitionId,
            revision: nextRevision,
            status,
          },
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
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const definition = definitionRow(database, definitionId);
        const currentRevision = definition.current_revision;
        const status = parseDefinitionStatus(
          definition.status,
          definition.archived_at,
          "status",
        );

        if (status === "enabled") {
          database.exec("COMMIT");
          return {
            definitionId,
            revision: currentRevision,
            status: "enabled",
            changed: false,
          };
        }
        if (status === "archived") {
          throw definitionArchived(
            definitionId,
            currentRevision,
            "definition enable",
          );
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
        appendEvent({
          createdAt: now,
          eventCode: "DEFINITION_ENABLED",
          definitionId,
          definitionRevision: currentRevision,
          details: {
            definitionId,
            revision: currentRevision,
            status: "enabled",
          },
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
    disableDefinition(definitionId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const definition = definitionRow(database, definitionId);
        const currentRevision = definition.current_revision;
        const status = parseDefinitionStatus(
          definition.status,
          definition.archived_at,
          "status",
        );

        if (status === "disabled" || status === "archived") {
          database.exec("COMMIT");
          return {
            definitionId,
            revision: currentRevision,
            status,
            changed: false,
          };
        }

        updateDefinitionStatusSql.run({
          definitionId,
          status: "disabled",
          updatedAt: now,
        });
        appendEvent({
          createdAt: now,
          eventCode: "DEFINITION_DISABLED",
          definitionId,
          definitionRevision: currentRevision,
          details: {
            definitionId,
            revision: currentRevision,
            status: "disabled",
          },
        });
        database.exec("COMMIT");
        return {
          definitionId,
          revision: currentRevision,
          status: "disabled",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "DEFINITION_STATE_MUTATION_FAILED",
          "Could not disable Definition.",
          { definitionId },
          error,
        );
      }
    },
    archiveDefinition(definitionId, protection) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const definition = definitionRow(database, definitionId);
        const currentRevision = definition.current_revision;
        const status = parseDefinitionStatus(
          definition.status,
          definition.archived_at,
          "status",
        );

        const cursorExpectation = protection?.cursorExpectation;
        if (
          cursorExpectation !== undefined &&
          (status === "archived" ||
            cursorExpectation.definitionStatus !== status ||
            cursorExpectation.currentRevision !== currentRevision ||
            cursorExpectation.candidateRevision !== currentRevision)
        ) {
          throw staleDefinitionProtectionCursor(
            "definition archive",
            definitionId,
          );
        }

        if (status === "archived") {
          database.exec("COMMIT");
          return {
            definitionId,
            revision: currentRevision,
            status: "archived",
            changed: false,
          };
        }

        const currentRow = revisionRow(database, definitionId, currentRevision);
        const evaluation = buildProtectionEvaluation(
          "definition archive",
          definitionId,
          status,
          currentRevision,
          currentRevision,
          currentRow.definition_snapshot_hash,
        );
        assertProtectionCursorCurrent(evaluation, cursorExpectation);
        if (evaluation.findings.length > 0) {
          throw new DefinitionProtectionError("DEFINITION_IN_USE", evaluation);
        }

        archiveDefinitionSql.run({
          definitionId,
          archivedAt: now,
          updatedAt: now,
        });
        appendEvent({
          createdAt: now,
          eventCode: "DEFINITION_ARCHIVED",
          definitionId,
          definitionRevision: currentRevision,
          details: {
            definitionId,
            revision: currentRevision,
            status: "archived",
          },
        });
        database.exec("COMMIT");
        return {
          definitionId,
          revision: currentRevision,
          status: "archived",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "DEFINITION_STATE_MUTATION_FAILED",
          "Could not archive Definition.",
          { definitionId },
          error,
        );
      }
    },
    restoreDefinition(definitionId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const definition = definitionRow(database, definitionId);
        const currentRevision = definition.current_revision;
        const status = parseDefinitionStatus(
          definition.status,
          definition.archived_at,
          "status",
        );

        if (status === "disabled") {
          database.exec("COMMIT");
          return {
            definitionId,
            revision: currentRevision,
            status: "disabled",
            changed: false,
          };
        }
        if (status === "enabled") {
          throw definitionNotArchived(definitionId, currentRevision);
        }

        restoreDefinitionSql.run({ definitionId, updatedAt: now });
        appendEvent({
          createdAt: now,
          eventCode: "DEFINITION_RESTORED",
          definitionId,
          definitionRevision: currentRevision,
          details: {
            definitionId,
            revision: currentRevision,
            status: "disabled",
          },
        });
        database.exec("COMMIT");
        return {
          definitionId,
          revision: currentRevision,
          status: "disabled",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "DEFINITION_STATE_MUTATION_FAILED",
          "Could not restore Definition.",
          { definitionId },
          error,
        );
      }
    },
    applySchedule(document) {
      const parsedDocument = parseScheduleApplyPayload(document);
      const payload = extractSchedulePayload(parsedDocument);
      const snapshotHash = hashScheduleApplyPayload(payload);
      const now = nowIsoString(clock);
      const scheduleId = parsedDocument.scheduleId ?? randomUUID();
      try {
        database.exec("BEGIN IMMEDIATE");
        if (parsedDocument.scheduleId === undefined) {
          validateScheduleReference(payload, false, "schedule apply");
          insertScheduleSql.run({
            scheduleId,
            currentRevision: 1,
            createdAt: now,
            updatedAt: now,
          });
          insertScheduleRevision.run(
            buildScheduleRevisionParameters(
              scheduleId,
              1,
              snapshotHash,
              payload,
              now,
            ),
          );
          appendEvent({
            createdAt: now,
            eventCode: "SCHEDULE_APPLIED",
            scheduleId,
            scheduleRevision: 1,
            details: {
              created: true,
              scheduleId,
              revision: 1,
              status: "disabled",
            },
          });
          database.exec("COMMIT");
          return {
            scheduleId,
            revision: 1,
            status: "disabled",
            changed: true,
            created: true,
          };
        }

        const schedule = scheduleRow(database, scheduleId);
        const status = parseScheduleStatus(
          schedule.status,
          schedule.archived_at,
          "schedule/status",
          schedule.completed_at,
        );
        const currentRevision = schedule.current_revision;
        const current = scheduleRevisionRow(
          database,
          scheduleId,
          currentRevision,
        );
        if (current.schedule_snapshot_hash === snapshotHash) {
          database.exec("COMMIT");
          return {
            scheduleId,
            revision: currentRevision,
            status,
            changed: false,
            created: false,
          };
        }
        if (status === "completed" || schedule.completed_at !== null) {
          throw scheduleCompleted(
            scheduleId,
            currentRevision,
            "schedule apply",
          );
        }
        if (parsedDocument.baseRevision !== currentRevision) {
          throw conflictingScheduleUpdate(
            scheduleId,
            currentRevision,
            parsedDocument.baseRevision ?? 0,
          );
        }
        validateScheduleReference(
          payload,
          status === "enabled",
          "schedule apply",
        );
        const nextRevision = currentRevision + 1;
        insertScheduleRevision.run(
          buildScheduleRevisionParameters(
            scheduleId,
            nextRevision,
            snapshotHash,
            payload,
            now,
          ),
        );
        updateScheduleRevisionSql.run({
          scheduleId,
          currentRevision: nextRevision,
          updatedAt: now,
        });
        appendEvent({
          createdAt: now,
          eventCode: "SCHEDULE_APPLIED",
          scheduleId,
          scheduleRevision: nextRevision,
          details: {
            baseRevision: parsedDocument.baseRevision,
            scheduleId,
            revision: nextRevision,
            status,
          },
        });
        database.exec("COMMIT");
        return {
          scheduleId,
          revision: nextRevision,
          status,
          changed: true,
          created: false,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "SCHEDULE_STATE_MUTATION_FAILED",
          parsedDocument.scheduleId === undefined
            ? "Could not create Schedule revision."
            : "Could not update Schedule revision.",
          { scheduleId, baseRevision: parsedDocument.baseRevision ?? 0 },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry the Schedule apply.",
        );
      }
    },
    enableSchedule(scheduleId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const schedule = scheduleRow(database, scheduleId);
        const currentRevision = schedule.current_revision;
        const status = parseScheduleStatus(
          schedule.status,
          schedule.archived_at,
          "schedule/status",
          schedule.completed_at,
        );
        if (status === "enabled") {
          database.exec("COMMIT");
          return {
            scheduleId,
            revision: currentRevision,
            status: "enabled",
            changed: false,
          };
        }
        if (status === "completed" || schedule.completed_at !== null) {
          throw scheduleCompleted(
            scheduleId,
            currentRevision,
            "schedule enable",
          );
        }
        if (status === "archived") {
          throw scheduleArchived(
            scheduleId,
            currentRevision,
            "schedule enable",
          );
        }
        const current = inspectScheduleRevisionRow(
          scheduleRevisionRow(database, scheduleId, currentRevision),
        );
        validateScheduleReference(
          schedulePayload(current),
          true,
          "schedule enable",
        );
        const enabledMinute = Math.floor(Date.parse(now) / 60_000) * 60_000;
        enableScheduleSql.run({
          scheduleId,
          accountingFrontierAt: new Date(enabledMinute - 60_000).toISOString(),
          updatedAt: now,
        });
        appendEvent({
          createdAt: now,
          eventCode: "SCHEDULE_ENABLED",
          scheduleId,
          scheduleRevision: currentRevision,
          details: {
            scheduleId,
            revision: currentRevision,
            status: "enabled",
          },
        });
        database.exec("COMMIT");
        return {
          scheduleId,
          revision: currentRevision,
          status: "enabled",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "SCHEDULE_STATE_MUTATION_FAILED",
          "Could not enable Schedule.",
          { scheduleId },
          error,
        );
      }
    },
    disableSchedule(scheduleId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const schedule = scheduleRow(database, scheduleId);
        const currentRevision = schedule.current_revision;
        const status = parseScheduleStatus(
          schedule.status,
          schedule.archived_at,
          "schedule/status",
          schedule.completed_at,
        );
        if (status !== "enabled") {
          database.exec("COMMIT");
          return {
            scheduleId,
            revision: currentRevision,
            status,
            changed: false,
          };
        }
        updateScheduleStatusSql.run({
          scheduleId,
          status: "disabled",
          updatedAt: now,
        });
        appendEvent({
          createdAt: now,
          eventCode: "SCHEDULE_DISABLED",
          scheduleId,
          scheduleRevision: currentRevision,
          details: {
            scheduleId,
            revision: currentRevision,
            status: "disabled",
          },
        });
        database.exec("COMMIT");
        return {
          scheduleId,
          revision: currentRevision,
          status: "disabled",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "SCHEDULE_STATE_MUTATION_FAILED",
          "Could not disable Schedule.",
          { scheduleId },
          error,
        );
      }
    },
    archiveSchedule(scheduleId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const schedule = scheduleRow(database, scheduleId);
        const currentRevision = schedule.current_revision;
        const status = parseScheduleStatus(
          schedule.status,
          schedule.archived_at,
          "schedule/status",
          schedule.completed_at,
        );
        if (status === "archived") {
          database.exec("COMMIT");
          return {
            scheduleId,
            revision: currentRevision,
            status: "archived",
            changed: false,
          };
        }
        if (status === "completed") {
          throw scheduleCompleted(
            scheduleId,
            currentRevision,
            "schedule archive",
          );
        }
        archiveScheduleSql.run({ scheduleId, archivedAt: now, updatedAt: now });
        appendEvent({
          createdAt: now,
          eventCode: "SCHEDULE_ARCHIVED",
          scheduleId,
          scheduleRevision: currentRevision,
          details: {
            scheduleId,
            revision: currentRevision,
            status: "archived",
          },
        });
        database.exec("COMMIT");
        return {
          scheduleId,
          revision: currentRevision,
          status: "archived",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "SCHEDULE_STATE_MUTATION_FAILED",
          "Could not archive Schedule.",
          { scheduleId },
          error,
        );
      }
    },
    restoreSchedule(scheduleId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const schedule = scheduleRow(database, scheduleId);
        const currentRevision = schedule.current_revision;
        const status = parseScheduleStatus(
          schedule.status,
          schedule.archived_at,
          "schedule/status",
          schedule.completed_at,
        );
        if (status === "disabled") {
          database.exec("COMMIT");
          return {
            scheduleId,
            revision: currentRevision,
            status: "disabled",
            changed: false,
          };
        }
        if (status === "enabled" || status === "completed") {
          throw scheduleNotArchived(scheduleId, currentRevision, status);
        }
        restoreScheduleSql.run({ scheduleId, updatedAt: now });
        appendEvent({
          createdAt: now,
          eventCode: "SCHEDULE_RESTORED",
          scheduleId,
          scheduleRevision: currentRevision,
          details: {
            scheduleId,
            revision: currentRevision,
            status: "disabled",
          },
        });
        database.exec("COMMIT");
        return {
          scheduleId,
          revision: currentRevision,
          status: "disabled",
          changed: true,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "SCHEDULE_STATE_MUTATION_FAILED",
          "Could not restore Schedule.",
          { scheduleId },
          error,
        );
      }
    },
    inspectSchedule(scheduleId, revision) {
      if (
        revision !== undefined &&
        (!Number.isSafeInteger(revision) || revision <= 0)
      ) {
        throw new QueueDiagnosticError({
          code: "SCHEDULE_REVISION_INVALID",
          message: "Requested Schedule revision is invalid.",
          evidence: { scheduleId, revision },
          nextAction: "Use a positive safe integer Schedule revision.",
        });
      }
      const row =
        revision === undefined
          ? (inspectLatestScheduleSql.get(scheduleId) as
              ScheduleRevisionRow | undefined)
          : scheduleRevisionRow(database, scheduleId, revision);
      if (row === undefined) throw missingSchedule(scheduleId);
      return inspectScheduleRevisionRow(row);
    },
    listSchedules(limit, afterScheduleId, statuses, label) {
      const safeLimit = Math.min(limit, 200);
      if (!Number.isSafeInteger(safeLimit) || safeLimit < 1) {
        throw new QueueDiagnosticError({
          code: "SCHEDULE_LIST_INVALID_CURSOR",
          message: "Invalid Schedule list limit.",
          evidence: { limit },
          nextAction: "Use a positive integer limit between 1 and 200.",
        });
      }
      if (statuses !== undefined && statuses.length === 0) {
        throw new QueueDiagnosticError({
          code: "SCHEDULE_LIST_INVALID_FILTER",
          message: "Invalid Schedule status filter.",
          evidence: { statusCount: 0 },
          nextAction:
            "Use at least one normally discoverable Schedule status, or omit the filter.",
        });
      }
      const requestedStatuses = new Set(statuses);
      if (
        statuses?.some(
          (status) =>
            !(PUBLIC_SCHEDULE_LIST_STATUSES as readonly string[]).includes(
              status,
            ),
        ) === true
      ) {
        throw new QueueDiagnosticError({
          code: "SCHEDULE_LIST_INVALID_FILTER",
          message: "Invalid Schedule status filter.",
          evidence: { statusesValid: false },
          nextAction: `Use only these normally discoverable Schedule statuses: ${PUBLIC_SCHEDULE_LIST_STATUSES.join(",")}.`,
        });
      }
      const normalizedStatuses = PUBLIC_SCHEDULE_LIST_STATUSES.filter(
        (status) => requestedStatuses.has(status),
      );
      const labelFailure =
        label === undefined ? undefined : labelValidationFailure(label);
      if (labelFailure !== undefined) {
        throw new QueueDiagnosticError({
          code: "SCHEDULE_LIST_INVALID_FILTER",
          message: "Invalid Schedule Label filter.",
          evidence: { path: "/label", reason: labelFailure.reason },
          nextAction:
            "Use one nonblank well-formed Unicode Label without null bytes and at most 256 UTF-8 bytes, or omit the filter.",
        });
      }
      const rows = listSchedulesSql.all({
        afterScheduleId: afterScheduleId ?? null,
        label: label ?? null,
        status0: normalizedStatuses[0] ?? null,
        status1: normalizedStatuses[1] ?? null,
        status2: normalizedStatuses[2] ?? null,
        limit: safeLimit + 1,
      }) as unknown as ScheduleListRow[];
      const hasMore = rows.length > safeLimit;
      if (hasMore) rows.pop();
      return {
        schedules: rows.map(toScheduleSummary),
        hasMore,
        nextAfterScheduleId: rows.at(-1)?.schedule_id,
      };
    },
    listScheduleRevisions(scheduleId, limit, afterRevision) {
      if (!scheduleExists(database, scheduleId))
        throw missingSchedule(scheduleId);
      const safeLimit = Math.min(limit, 200);
      if (!Number.isSafeInteger(safeLimit) || safeLimit < 1) {
        throw new QueueDiagnosticError({
          code: "SCHEDULE_LIST_INVALID_CURSOR",
          message: "Invalid Schedule revision list limit.",
          evidence: { scheduleId, limit },
          nextAction: "Use a positive integer limit between 1 and 200.",
        });
      }
      const rows = listScheduleRevisionsSql.all(
        scheduleId,
        afterRevision ?? null,
        afterRevision ?? null,
        safeLimit + 1,
      ) as unknown as ScheduleRevisionSummaryRow[];
      const hasMore = rows.length > safeLimit;
      if (hasMore) rows.pop();
      return {
        scheduleId,
        revisions: rows.map((row) => ({
          revision: row.revision,
          createdAt: row.created_at,
        })),
        hasMore,
        nextAfterRevision: rows.at(-1)?.revision,
      };
    },
    exportSchedule(scheduleId, revision) {
      const schedule = this.inspectSchedule(scheduleId, revision);
      return {
        scheduleId,
        revision: schedule.revision,
        schedule: schedulePayload(schedule),
      };
    },
    accountDueSchedules() {
      const accountedAt = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const oneTimeSchedules =
          dueOneTimeSchedulesSql.all() as unknown as DueOneTimeScheduleRow[];
        const recurringSchedules =
          dueRecurringSchedulesSql.all() as unknown as DueRecurringScheduleRow[];
        const accountedMinuteInstant =
          Math.floor(Date.parse(accountedAt) / 60_000) * 60_000;
        const initialFrontier = accountedMinuteInstant - 60_000;
        const dueSchedules: DueScheduleDecisionRow[] = [];

        for (const due of oneTimeSchedules) {
          const scheduledAt = parseExactUtcInstant(
            due.at_utc,
            "schedule/occurrence/scheduledAt",
          );
          const scheduledInstant = Date.parse(scheduledAt);
          const frontier =
            due.accounting_frontier_at === null
              ? Math.min(initialFrontier, scheduledInstant - 60_000)
              : Date.parse(
                  parseExactUtcInstant(
                    due.accounting_frontier_at,
                    "schedule/accountingFrontierAt",
                  ),
                );
          if (
            scheduledInstant > frontier &&
            scheduledInstant <= accountedMinuteInstant
          ) {
            dueSchedules.push({
              scheduleId: due.schedule_id,
              scheduleRevision: due.schedule_revision,
              label: due.label,
              definitionId: due.definition_id,
              triggerInputJson: due.trigger_input_json,
              timeZone: due.time_zone,
              scheduledAt,
              localMinute: scheduleCalendarMinuteAt(
                Date.parse(scheduledAt),
                due.time_zone,
              ).localMinute,
              latePolicy: due.late_policy,
              oneTime: true,
              coalescedByFireOnce: false,
            });
          }
          if (accountedMinuteInstant > frontier) {
            advanceScheduleFrontierSql.run({
              scheduleId: due.schedule_id,
              accountingFrontierAt: new Date(
                accountedMinuteInstant,
              ).toISOString(),
            });
          }
        }

        for (const due of recurringSchedules) {
          const frontier =
            due.accounting_frontier_at === null
              ? initialFrontier
              : Date.parse(
                  parseExactUtcInstant(
                    due.accounting_frontier_at,
                    "schedule/accountingFrontierAt",
                  ),
                );
          const scheduleDecisions: DueScheduleDecisionRow[] = [];
          const candidates = enumerateRecurringScheduleCandidates(
            due.cron,
            due.time_zone,
            frontier,
            accountedMinuteInstant,
          );
          for (const { scheduledAt, localMinute } of candidates) {
            if (
              occurrenceExistsSql.get(
                due.schedule_id,
                scheduledAt,
                localMinute,
                due.time_zone,
              ) !== undefined
            ) {
              continue;
            }
            scheduleDecisions.push({
              scheduleId: due.schedule_id,
              scheduleRevision: due.schedule_revision,
              label: due.label,
              definitionId: due.definition_id,
              triggerInputJson: due.trigger_input_json,
              timeZone: due.time_zone,
              scheduledAt,
              localMinute,
              latePolicy: due.late_policy,
              oneTime: false,
              coalescedByFireOnce: false,
            });
          }
          if (due.late_policy === "fire_once" && scheduleDecisions.length > 1) {
            for (const decision of scheduleDecisions.slice(0, -1)) {
              decision.coalescedByFireOnce = true;
            }
          }
          dueSchedules.push(...scheduleDecisions);
          if (accountedMinuteInstant > frontier) {
            advanceScheduleFrontierSql.run({
              scheduleId: due.schedule_id,
              accountingFrontierAt: new Date(
                accountedMinuteInstant,
              ).toISOString(),
            });
          }
        }
        dueSchedules.sort(
          (left, right) =>
            left.scheduledAt.localeCompare(right.scheduledAt) ||
            left.scheduleId.localeCompare(right.scheduleId),
        );
        const results: ScheduleAccountingResult[] = [];

        for (const due of dueSchedules) {
          const {
            scheduledAt,
            localMinute,
            scheduleId,
            scheduleRevision,
            label,
            definitionId,
            triggerInputJson,
            timeZone,
            latePolicy,
            oneTime,
            coalescedByFireOnce,
          } = due;
          const scheduledMinute = Math.floor(Date.parse(scheduledAt) / 60_000);
          const accountedMinute = Math.floor(Date.parse(accountedAt) / 60_000);
          const late = accountedMinute > scheduledMinute;
          const latenessMs = late
            ? Math.max(0, Date.parse(accountedAt) - Date.parse(scheduledAt))
            : 0;
          const occurrenceId = randomUUID();
          const definition = definitionRow(database, definitionId);
          const definitionStatus = parseDefinitionStatus(
            definition.status,
            definition.archived_at,
            "status",
          );
          let missReason: ScheduleOccurrenceMissReason | null = null;
          let overlapBlocker: ScheduleOverlapBlocker | null = null;
          let selectedDefinition: DefinitionInspectResult | undefined;
          let definitionSnapshotJson: string | undefined;
          let triggerInput: unknown;

          if (definitionStatus !== "enabled") {
            missReason = "definition_disabled";
          } else if (late && (latePolicy === "skip" || coalescedByFireOnce)) {
            missReason = coalescedByFireOnce
              ? "late_policy_coalesced"
              : "late_policy_skip";
          } else {
            const blocker = findScheduleOverlapBlockerSql.get({
              scheduleId,
              excludedJobId: null,
            }) as ScheduleOverlapBlockerRow | undefined;
            if (blocker !== undefined) {
              overlapBlocker = durableScheduleOverlapBlocker(blocker);
            } else {
              selectedDefinition = inspectRevisionRow(
                revisionRow(
                  database,
                  definitionId,
                  definition.current_revision,
                ),
              );
              const payload = definitionPayload(selectedDefinition);
              triggerInput = parseJsonText(
                triggerInputJson,
                "schedule/triggerInput",
              );
              if (canonicalJson(triggerInput) !== triggerInputJson) {
                throw malformedDefinitionState(
                  "schedule/triggerInput",
                  "expected canonical OMQueue JSON",
                );
              }
              const effectiveInputByteLimit = Math.min(
                payload.resourceLimits.triggerInputBytes,
                readinessContext.hostConfiguration.resources.triggerInputBytes,
              );
              if (
                Buffer.byteLength(triggerInputJson, "utf8") >
                effectiveInputByteLimit
              ) {
                missReason = "trigger_input_too_large";
              } else {
                const evaluation = evaluateTriggerInput(
                  definitionId,
                  selectedDefinition.revision,
                  payload.triggerInputSchema,
                  triggerInput,
                  triggerInputJson,
                  effectiveInputByteLimit,
                );
                if (evaluation.findings.length > 0) {
                  missReason = "trigger_input_invalid";
                } else {
                  definitionSnapshotJson =
                    canonicalDefinitionApplyPayload(payload);
                }
              }
            }
          }

          const jobId =
            missReason === null && overlapBlocker === null
              ? randomUUID()
              : null;
          const occurrenceStatus =
            overlapBlocker !== null
              ? "overlap_skipped"
              : missReason === null
                ? "fired"
                : "missed";
          insertOccurrenceSql.run({
            occurrenceId,
            scheduleId,
            scheduleRevision,
            scheduledAt,
            localMinute,
            accountedAt,
            timeZone,
            status: occurrenceStatus,
            storedMissReason:
              missReason === "late_policy_coalesced"
                ? "late_policy_skip"
                : missReason,
            latenessMs,
            jobId,
            coalescedByFireOnce: missReason === "late_policy_coalesced" ? 1 : 0,
            overlapBlockingJobId: overlapBlocker?.jobId ?? null,
            overlapBlockingJobState: overlapBlocker?.state ?? null,
            overlapBlockingExecutionHoldAttemptId:
              overlapBlocker?.executionHold?.attemptId ?? null,
          });

          let job: DurableJob | undefined;
          if (
            jobId !== null &&
            selectedDefinition !== undefined &&
            definitionSnapshotJson !== undefined
          ) {
            insertJobSql.run({
              jobId,
              definitionId,
              definitionRevision: selectedDefinition.revision,
              label,
              scheduleId,
              scheduleRevision,
              occurrenceId,
              createdAt: accountedAt,
              queuedAt: accountedAt,
              triggerInputJson,
              definitionSnapshotJson,
            });
            job = durableJob({
              job_id: jobId,
              definition_id: definitionId,
              definition_revision: selectedDefinition.revision,
              label,
              schedule_id: scheduleId,
              schedule_revision: scheduleRevision,
              occurrence_id: occurrenceId,
              occurrence_scheduled_at: scheduledAt,
              occurrence_local_minute: localMinute,
              occurrence_time_zone: timeZone,
              occurrence_lateness_ms: latenessMs,
              state: "queued",
              created_at: accountedAt,
              queued_at: accountedAt,
              trigger_input_json: triggerInputJson,
              definition_snapshot_json: definitionSnapshotJson,
            });
          }

          const occurrence = durableScheduleOccurrence({
            occurrence_id: occurrenceId,
            schedule_id: scheduleId,
            schedule_revision: scheduleRevision,
            scheduled_at: scheduledAt,
            local_minute: localMinute,
            accounted_at: accountedAt,
            time_zone: timeZone,
            status: occurrenceStatus,
            miss_reason: missReason,
            lateness_ms: latenessMs,
            job_id: jobId,
            overlap_blocking_job_id: overlapBlocker?.jobId ?? null,
            overlap_blocking_job_state: overlapBlocker?.state ?? null,
            overlap_blocking_execution_hold_attempt_id:
              overlapBlocker?.executionHold?.attemptId ?? null,
          });
          appendEvent({
            createdAt: accountedAt,
            eventCode:
              overlapBlocker !== null
                ? "SCHEDULE_OCCURRENCE_OVERLAP_SKIPPED"
                : missReason === null
                  ? "SCHEDULE_OCCURRENCE_FIRED"
                  : "SCHEDULE_OCCURRENCE_MISSED",
            scheduleId,
            scheduleRevision,
            occurrenceId,
            ...(jobId === null ? {} : { jobId }),
            details: {
              occurrenceId,
              scheduleId,
              scheduleRevision,
              scheduledAt,
              localMinute,
              timeZone,
              accountedAt,
              latenessMs,
              status: occurrence.status,
              ...(missReason === null ? {} : { missReason }),
              ...(missReason === "late_policy_coalesced"
                ? { coalescedByFireOnce: true }
                : {}),
              ...(overlapBlocker === null ? {} : { overlapBlocker }),
              ...(jobId === null ? {} : { jobId }),
            },
          });
          if (job !== undefined) {
            appendEvent({
              createdAt: accountedAt,
              eventCode: "JOB_QUEUED",
              definitionId: job.definitionId,
              definitionRevision: job.definitionRevision,
              scheduleId,
              scheduleRevision,
              occurrenceId,
              jobId: job.jobId,
              details: {
                definitionId: job.definitionId,
                definitionRevision: job.definitionRevision,
                scheduleId,
                scheduleRevision,
                occurrenceId,
                scheduledAt,
                localMinute,
                timeZone,
                jobId: job.jobId,
                state: "queued",
                trigger: "schedule",
              },
            });
          }
          if (oneTime) {
            const completed = completeScheduleSql.run({
              scheduleId,
              completedAt: accountedAt,
              occurrenceId,
            }).changes;
            if (completed !== 1) {
              throw malformedDefinitionState(
                "schedule/completion",
                "one-time Schedule completion lost its durable ownership",
              );
            }
          }
          results.push({ occurrence, ...(job === undefined ? {} : { job }) });
        }

        database.exec("COMMIT");
        return results;
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "SCHEDULE_ACCOUNTING_FAILED",
          "Could not account for due Schedules.",
          { accountedAt },
          error,
          "Stop external SQLite writers, verify Queue storage health, then let the daemon retry the Scheduler tick.",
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
        definitions: rows.map((entry) =>
          toSummary(
            entry,
            this.readDefinitionReadiness(
              entry.definition_id,
              entry.current_revision,
            ),
          ),
        ),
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
    readDefinitionScheduleReferences(definitionId, revision) {
      const definition = this.inspectDefinition(definitionId, revision);
      const payload = definitionPayload(definition);
      const rows = definitionScheduleReferencesSql.all(
        definitionId,
      ) as unknown as readonly ScheduleRevisionRow[];
      const schedules = rows.map((row) => ({
        ...inspectScheduleRevisionRow(row),
        snapshotHash: row.schedule_snapshot_hash,
      }));
      const references: DefinitionScheduleReference[] = [];

      for (const schedule of schedules) {
        const canonicalInput = canonicalJson(schedule.triggerInput);
        const inputBytes = Buffer.byteLength(canonicalInput, "utf8");
        const definitionLimit = payload.resourceLimits.triggerInputBytes;
        const hostLimit =
          readinessContext.hostConfiguration.resources.triggerInputBytes;
        const effectiveLimit = Math.min(definitionLimit, hostLimit);
        const findings: DiagnosticFinding[] = [];
        if (inputBytes > effectiveLimit) {
          findings.push({
            code: "SCHEDULE_TRIGGER_INPUT_TOO_LARGE",
            severity: "error",
            message:
              "Schedule Trigger input exceeds the selected Definition byte ceiling.",
            evidence: {
              path: "/triggerInput",
              scheduleId: schedule.scheduleId,
              scheduleRevision: schedule.revision,
              definitionId,
              definitionRevision: definition.revision,
              inputBytes,
              definitionLimitBytes: definitionLimit,
              hostLimitBytes: hostLimit,
              effectiveLimitBytes: effectiveLimit,
            },
            nextAction: `Reduce the Trigger input in Schedule ${JSON.stringify(schedule.scheduleId)}, keep that Schedule disabled or archived, or select a compatible Definition revision.`,
          });
        }
        const validation = evaluateTriggerInput(
          definitionId,
          definition.revision,
          payload.triggerInputSchema,
          schedule.triggerInput,
          canonicalInput,
          effectiveLimit,
        );
        for (const finding of validation.findings) {
          findings.push({
            code: "SCHEDULE_TRIGGER_INPUT_SCHEMA_VIOLATION",
            severity: "error",
            message:
              "Schedule Trigger input violates the selected Definition schema.",
            evidence: {
              ...finding.evidence,
              scheduleId: schedule.scheduleId,
              scheduleRevision: schedule.revision,
              definitionId,
              definitionRevision: definition.revision,
            },
            nextAction: `Correct the reported Trigger input path in Schedule ${JSON.stringify(schedule.scheduleId)}, keep that Schedule disabled or archived, or select a compatible Definition revision.`,
          });
        }
        findings.sort((left, right) => {
          for (const field of ["path", "schemaPath", "code"] as const) {
            const leftValue =
              field === "code" ? left.code : String(left.evidence[field] ?? "");
            const rightValue =
              field === "code"
                ? right.code
                : String(right.evidence[field] ?? "");
            if (leftValue < rightValue) return -1;
            if (leftValue > rightValue) return 1;
          }
          return 0;
        });
        const common = {
          scheduleId: schedule.scheduleId,
          scheduleRevision: schedule.revision,
          scheduleStatus: schedule.status,
          protectionActive: schedule.status === "enabled",
          compatible: findings.length === 0,
          findingCount: findings.length,
        } as const;
        if (findings.length === 0) {
          references.push({
            ...common,
            nextAction:
              schedule.status === "enabled"
                ? "No compatibility repair is needed for this enabled Schedule reference."
                : "Enablement will recheck this Schedule against the then-current Definition revision.",
          });
          continue;
        }
        for (const finding of findings) {
          references.push({
            ...common,
            finding,
            nextAction: finding.nextAction,
          });
        }
      }

      return {
        definitionId,
        revision: definition.revision,
        checkedAt: nowIsoString(clock),
        references,
        fingerprint: hashUtf8(
          canonicalJson({
            definitionId,
            revision: definition.revision,
            definition: payload,
            schedules: schedules.map((schedule) => ({
              scheduleId: schedule.scheduleId,
              revision: schedule.revision,
              status: schedule.status,
              snapshotHash: schedule.snapshotHash,
            })),
          }),
        ),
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
    readAllDefinitionReadiness() {
      const rows = listAllDefinitionIdsSql.all() as unknown as readonly {
        readonly definition_id: string;
      }[];
      return rows.map((row) => this.readDefinitionReadiness(row.definition_id));
    },
    triggerJob(definitionId, idempotencyKey, input, label, cursorExpectation) {
      const labelFailure =
        label === undefined ? undefined : labelValidationFailure(label);
      if (labelFailure !== undefined) {
        throw invalidTriggerLabel(labelFailure.reason);
      }
      if (idempotencyKey.length === 0) {
        throw invalidTriggerIdempotencyKey("expected non-empty string");
      }
      if (!isWellFormedUnicode(idempotencyKey)) {
        throw invalidTriggerIdempotencyKey(
          "expected well-formed Unicode without unpaired surrogate code units",
        );
      }
      let canonicalInput: string;
      try {
        canonicalInput = canonicalJson(input);
      } catch (error) {
        throw invalidCanonicalTriggerInput(error);
      }
      const inputBytes = Buffer.byteLength(canonicalInput, "utf8");

      try {
        database.exec("BEGIN IMMEDIATE");
        const binding = findTriggerBindingSql.get(idempotencyKey) as
          TriggerIdempotencyRow | undefined;
        if (binding !== undefined) {
          if (cursorExpectation !== undefined) {
            throw staleTriggerValidationCursor(definitionId);
          }
          if (
            binding.definition_id !== definitionId ||
            binding.canonical_trigger_input_json !== canonicalInput ||
            binding.label !== (label ?? null)
          ) {
            throw triggerIdempotencyConflict(
              definitionId,
              canonicalInput,
              label,
              binding,
            );
          }
          const job = durableJob(binding);
          database.exec("COMMIT");
          return { kind: "accepted", job };
        }

        const definition = definitionRow(database, definitionId);
        const currentRevision = definition.current_revision;
        const status = parseDefinitionStatus(
          definition.status,
          definition.archived_at,
          "status",
        );
        if (
          cursorExpectation !== undefined &&
          cursorExpectation.definitionRevision !== currentRevision
        ) {
          throw staleTriggerValidationCursor(definitionId);
        }
        if (status !== "enabled") {
          if (cursorExpectation !== undefined) {
            throw staleTriggerValidationCursor(definitionId);
          }
          if (status === "archived") {
            throw definitionArchived(definitionId, currentRevision, "trigger");
          }
          throw definitionDisabledForTrigger(definitionId, currentRevision);
        }

        const selectedDefinition = inspectRevisionRow(
          revisionRow(database, definitionId, currentRevision),
        );
        const payload = definitionPayload(selectedDefinition);
        const definitionLimitBytes = payload.resourceLimits.triggerInputBytes;
        const hostLimitBytes =
          readinessContext.hostConfiguration.resources.triggerInputBytes;
        const effectiveInputByteLimit = Math.min(
          definitionLimitBytes,
          hostLimitBytes,
        );
        if (inputBytes > effectiveInputByteLimit) {
          if (cursorExpectation !== undefined) {
            throw staleTriggerValidationCursor(definitionId);
          }
          throw triggerInputTooLarge(
            definitionId,
            currentRevision,
            inputBytes,
            definitionLimitBytes,
            hostLimitBytes,
          );
        }

        const evaluation = evaluateTriggerInput(
          definitionId,
          currentRevision,
          payload.triggerInputSchema,
          input,
          canonicalInput,
          effectiveInputByteLimit,
        );
        if (evaluation.findings.length > 0) {
          if (
            cursorExpectation !== undefined &&
            cursorExpectation.fingerprint !== evaluation.fingerprint
          ) {
            throw staleTriggerValidationCursor(definitionId);
          }
          database.exec("ROLLBACK");
          return { kind: "invalid", evaluation };
        }
        if (cursorExpectation !== undefined) {
          throw staleTriggerValidationCursor(definitionId);
        }

        const now = nowIsoString(clock);
        const jobId = randomUUID();
        const definitionSnapshotJson = canonicalDefinitionApplyPayload(payload);
        insertJobSql.run({
          jobId,
          definitionId,
          definitionRevision: currentRevision,
          label: label ?? null,
          scheduleId: null,
          scheduleRevision: null,
          occurrenceId: null,
          createdAt: now,
          queuedAt: now,
          triggerInputJson: canonicalInput,
          definitionSnapshotJson,
        });
        insertTriggerBindingSql.run({
          idempotencyKey,
          definitionId,
          jobId,
          createdAt: now,
        });
        appendEvent({
          createdAt: now,
          eventCode: "JOB_QUEUED",
          definitionId,
          definitionRevision: currentRevision,
          jobId,
          details: {
            definitionId,
            definitionRevision: currentRevision,
            jobId,
            state: "queued",
            trigger: "manual",
          },
        });
        const job = durableJob({
          job_id: jobId,
          definition_id: definitionId,
          definition_revision: currentRevision,
          label: label ?? null,
          schedule_id: null,
          schedule_revision: null,
          occurrence_id: null,
          occurrence_scheduled_at: null,
          occurrence_local_minute: null,
          occurrence_time_zone: null,
          occurrence_lateness_ms: null,
          state: "queued",
          created_at: now,
          queued_at: now,
          trigger_input_json: canonicalInput,
          definition_snapshot_json: definitionSnapshotJson,
        });
        database.exec("COMMIT");
        return { kind: "accepted", job };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "TRIGGER_STATE_MUTATION_FAILED",
          "Could not create the durable queued Job.",
          {
            definitionId,
            idempotencyKeySha256: hashUtf8(idempotencyKey),
          },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry the same Trigger with the same Idempotency key.",
        );
      }
    },
    listJobs(limit, cursor, states, concurrencyKey, label) {
      const safeLimit = Math.min(limit, 200);
      if (!Number.isSafeInteger(safeLimit) || safeLimit < 1) {
        throw new QueueDiagnosticError({
          code: "JOB_LIST_INVALID_CURSOR",
          message: "Invalid Job list limit or cursor.",
          evidence: { limit },
          nextAction: "Use a positive integer limit between 1 and 200.",
        });
      }
      if (
        cursor !== undefined &&
        (typeof cursor.jobId !== "string" ||
          cursor.jobId.length === 0 ||
          parseExactUtcInstant(cursor.createdAt, "jobList/cursor/createdAt") !==
            cursor.createdAt)
      ) {
        throw new QueueDiagnosticError({
          code: "JOB_LIST_INVALID_CURSOR",
          message: "Invalid Job list cursor anchor.",
          evidence: { limit },
          nextAction: "Restart Job list without the invalid cursor.",
        });
      }
      if (states !== undefined && states.length === 0) {
        throw new QueueDiagnosticError({
          code: "JOB_LIST_INVALID_FILTER",
          message: "Invalid Job state filter.",
          evidence: { stateCount: 0 },
          nextAction: "Use at least one public Job state, or omit the filter.",
        });
      }
      const normalizedStates = [
        ...new Set(states?.map((state) => parseJobState(state)) ?? []),
      ];
      if (
        concurrencyKey !== undefined &&
        (concurrencyKey.length === 0 ||
          concurrencyKey.includes("\0") ||
          !isWellFormedUnicode(concurrencyKey))
      ) {
        throw new QueueDiagnosticError({
          code: "JOB_LIST_INVALID_FILTER",
          message: "Invalid Concurrency-key filter.",
          evidence: { concurrencyKeyValid: false },
          nextAction:
            "Use a non-empty, well-formed Unicode Concurrency key without null bytes, or omit the filter.",
        });
      }
      const labelFailure =
        label === undefined ? undefined : labelValidationFailure(label);
      if (labelFailure !== undefined) {
        throw new QueueDiagnosticError({
          code: "JOB_LIST_INVALID_FILTER",
          message: "Invalid Job Label filter.",
          evidence: { path: "/label", reason: labelFailure.reason },
          nextAction:
            "Use one nonblank well-formed Unicode Label without null bytes and at most 256 UTF-8 bytes, or omit the filter.",
        });
      }
      const rows = listJobsSql.all({
        createdAt: cursor?.createdAt ?? null,
        jobId: cursor?.jobId ?? null,
        concurrencyKey: concurrencyKey ?? null,
        label: label ?? null,
        state0: normalizedStates[0] ?? null,
        state1: normalizedStates[1] ?? null,
        state2: normalizedStates[2] ?? null,
        state3: normalizedStates[3] ?? null,
        state4: normalizedStates[4] ?? null,
        state5: normalizedStates[5] ?? null,
        state6: normalizedStates[6] ?? null,
        state7: normalizedStates[7] ?? null,
        limit: safeLimit + 1,
      }) as unknown as JobListRow[];
      const hasMore = rows.length > safeLimit;
      if (hasMore) rows.pop();
      const jobs = rows.map((row): JobListItem => {
        if (
          row.label !== null &&
          labelValidationFailure(row.label) !== undefined
        ) {
          throw malformedDefinitionState(
            "jobList/label",
            "invalid persisted Job Label",
          );
        }
        const snapshot = parseDefinitionApplyPayload(
          parseJsonText(row.definition_snapshot_json, "job/definitionSnapshot"),
        );
        return {
          jobId: row.job_id,
          state: parseJobState(row.state),
          createdAt: parseExactUtcInstant(row.created_at, "job/createdAt"),
          queuedAt: parseExactUtcInstant(row.queued_at, "job/queuedAt"),
          definitionId: row.definition_id,
          definitionRevision: row.definition_revision,
          ...(row.label === null ? {} : { label: row.label }),
          concurrencyKey: snapshot.concurrencyKey ?? null,
          origin: { kind: row.schedule_id === null ? "manual" : "schedule" },
          latestAttempt: durableJobListLatestAttempt(row),
        };
      });
      const last = jobs.at(-1);
      return {
        jobs,
        hasMore,
        nextCursor:
          hasMore && last !== undefined
            ? { createdAt: last.createdAt, jobId: last.jobId }
            : undefined,
      };
    },
    inspectJob(jobId) {
      if (typeof jobId !== "string" || jobId.length === 0) {
        throw missingJob(jobId);
      }
      const job = inspectJobSql.get(jobId) as JobRow | undefined;
      if (job === undefined) throw missingJob(jobId);
      const attempts = inspectJobAttemptsSql.all(
        jobId,
      ) as unknown as AttemptRow[];
      const unknownOutcomes = new Map(
        (
          inspectUnknownOutcomesSql.all(jobId) as unknown as UnknownOutcomeRow[]
        ).map((row) => [row.attempt_id, row]),
      );
      const lateEvidence = new Map(
        (inspectLateEvidenceSql.all(jobId) as unknown as LateEvidenceRow[]).map(
          (row) => [row.attempt_id, row],
        ),
      );
      const artifacts = new Map(
        (artifactsForJobSql.all(jobId) as unknown as ArtifactRow[]).map(
          (row) => [row.artifact_id, parseArtifactRow(row)],
        ),
      );
      const automaticRetries = (
        inspectAutomaticRetriesSql.all(jobId) as unknown as AutomaticRetryRow[]
      ).map(durableAutomaticRetry);
      const manualRetries = (
        inspectManualRetriesSql.all(jobId) as unknown as ManualRetryRow[]
      ).map(durableManualRetry);
      const hold = inspectExecutionHoldSql.get(jobId) as
        ExecutionHoldRow | undefined;
      const cancellation = inspectCancellationSql.get(jobId) as
        CancellationRow | undefined;
      const waitingCancellation = inspectWaitingCancellationSql.get(jobId) as
        WaitingCancellationRow | undefined;
      const executionTimeout = inspectExecutionTimeoutSql.get(jobId) as
        ExecutionTimeoutRow | undefined;
      const executionTimeouts = new Map(
        (
          inspectExecutionTimeoutsSql.all(
            jobId,
          ) as unknown as ExecutionTimeoutRow[]
        ).map((row) => [row.attempt_id, row]),
      );
      return {
        job: durableJob(job),
        snapshot: {
          definition: jobPayload(job),
          triggerInput: jobTriggerInput(job),
        },
        attempts: attempts.map((attempt) =>
          durableAttempt(
            attempt,
            stateRoot,
            artifacts,
            unknownOutcomes.get(attempt.attempt_id),
            lateEvidence.get(attempt.attempt_id),
            cancellation?.attempt_id === attempt.attempt_id
              ? cancellation
              : undefined,
            executionTimeouts.get(attempt.attempt_id),
          ),
        ),
        automaticRetries,
        manualRetries,
        deadLetter: job.state === "failed",
        executionHold: hold === undefined ? null : durableExecutionHold(hold),
        cancellation:
          cancellation !== undefined
            ? durableCancellation(cancellation)
            : waitingCancellation === undefined
              ? null
              : durableWaitingCancellation(waitingCancellation),
        executionTimeout:
          executionTimeout === undefined
            ? null
            : durableExecutionTimeout(executionTimeout),
      };
    },
    retryJob(jobId, recoveryKey, acknowledgeDuplicateEffects) {
      if (recoveryKey.length === 0) {
        throw invalidRecoveryKey("expected non-empty string");
      }
      if (!isWellFormedUnicode(recoveryKey)) {
        throw invalidRecoveryKey(
          "expected well-formed Unicode without unpaired surrogate code units",
        );
      }
      const requestedAt = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const existing = findManualRetryByKeySql.get(recoveryKey) as
          ManualRetryRow | undefined;
        if (existing !== undefined) {
          if (existing.job_id !== jobId) {
            throw new QueueDiagnosticError({
              code: "RECOVERY_IDEMPOTENCY_CONFLICT",
              message: "Recovery key is already bound to another Manual Retry.",
              evidence: {
                requestedJobId: jobId,
                originalJobId: existing.job_id,
                originalAttemptId: existing.attempt_id,
                recoveryKeySha256: hashUtf8(recoveryKey),
              },
              nextAction:
                "Retry the original Job to retrieve its Manual Retry Attempt, or use a new Recovery key for this intentional recovery.",
            });
          }
          const replayJob = inspectJobSql.get(jobId) as JobRow | undefined;
          if (replayJob === undefined) throw missingJob(jobId);
          database.exec("COMMIT");
          return {
            changed: false,
            job: durableJob(replayJob),
            manualRetry: durableManualRetry(existing),
          };
        }

        const job = inspectJobSql.get(jobId) as JobRow | undefined;
        if (job === undefined) throw missingJob(jobId);
        if (job.state === "succeeded" || job.state === "cancelled") {
          throw new QueueDiagnosticError({
            code: "MANUAL_RETRY_NEW_TRIGGER_REQUIRED",
            message: "Terminal Job outcome is not eligible for Manual Retry.",
            evidence: {
              jobId,
              state: job.state,
              definitionId: job.definition_id,
            },
            nextAction:
              "Create a new Trigger from the current enabled Definition with a new Trigger Idempotency key.",
          });
        }
        if (
          job.state === "queued" ||
          job.state === "running" ||
          job.state === "retry_wait" ||
          job.state === "cancel_requested"
        ) {
          throw new QueueDiagnosticError({
            code: "MANUAL_RETRY_BLOCKED",
            message: "Job has nonterminal progress that blocks Manual Retry.",
            evidence: { jobId, state: job.state },
            nextAction:
              "Wait for the Job to become terminal, or inspect and Cancel active work before choosing a recovery action.",
          });
        }
        if (job.state !== "failed" && job.state !== "unknown") {
          throw malformedDefinitionState(
            "job/state",
            "Manual Retry encountered an unsupported terminal state",
          );
        }
        if (
          job.state === "failed" &&
          pendingAutomaticRetryForJobSql.get(jobId) !== undefined
        ) {
          throw new QueueDiagnosticError({
            code: "MANUAL_RETRY_BLOCKED",
            message: "Job still has automatic Retry progress remaining.",
            evidence: { jobId, state: job.state, automaticProgress: true },
            nextAction:
              "Inspect the Job's automatic Retry evidence and wait for that progress to finish before requesting Manual Retry.",
          });
        }
        if (job.state === "unknown" && !acknowledgeDuplicateEffects) {
          throw new QueueDiagnosticError({
            code: "DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED",
            message:
              "Retrying an unknown Job requires duplicate-effect acknowledgement.",
            evidence: {
              path: "/acknowledgeDuplicateEffects",
              jobId,
              state: "unknown",
            },
            nextAction:
              "Set '/acknowledgeDuplicateEffects' to literal true only after accepting that the original execution may still produce effects, then retry with the same Recovery key.",
          });
        }
        if (job.schedule_id !== null) {
          const blockerRow = findScheduleOverlapBlockerSql.get({
            scheduleId: job.schedule_id,
            excludedJobId: jobId,
          }) as ScheduleOverlapBlockerRow | undefined;
          if (blockerRow !== undefined) {
            const blocker = durableScheduleOverlapBlocker(blockerRow);
            throw new QueueDiagnosticError({
              code: "MANUAL_RETRY_BLOCKED",
              message:
                "Another Job from the Schedule blocks this Manual Retry.",
              evidence: {
                jobId,
                scheduleId: job.schedule_id,
                blockingJobId: blocker.jobId,
                blockingState: blocker.state,
                ...(blocker.executionHold === null
                  ? {}
                  : {
                      blockingExecutionHoldAttemptId:
                        blocker.executionHold.attemptId,
                    }),
              },
              nextAction: `Inspect blocking Job ${JSON.stringify(blocker.jobId)} and wait for terminal completion or explicitly resolve its Execution hold before retrying this Job with the same Recovery key.`,
            });
          }
        }

        const latestAttempt = latestAttemptNumberSql.get(jobId) as
          | {
              readonly attempt_id: string;
              readonly attempt_number: number;
            }
          | undefined;
        if (
          latestAttempt?.attempt_number === null ||
          latestAttempt?.attempt_number === undefined
        ) {
          throw malformedDefinitionState(
            "manualRetry/attemptNumber",
            "eligible Job has no prior Attempt",
          );
        }
        const attemptNumber =
          parsePositiveSafeInteger(
            latestAttempt.attempt_number,
            "manualRetry/priorAttemptNumber",
          ) + 1;
        if (!Number.isSafeInteger(attemptNumber)) {
          throw malformedDefinitionState(
            "manualRetry/attemptNumber",
            "next Attempt number exceeds safe integer range",
          );
        }
        const attemptId = randomUUID();
        const hold = findExecutionHoldByAttemptSql.get(
          latestAttempt.attempt_id,
        ) as ExecutionHoldRow | undefined;
        const unknownOutcome =
          job.state === "unknown"
            ? (findUnknownOutcomeSql.get(latestAttempt.attempt_id) as
                UnknownOutcomeRow | undefined)
            : undefined;
        if (
          job.state === "unknown" &&
          (unknownOutcome === undefined ||
            (hold === undefined) !==
              (unknownOutcome.termination_evidence === "host_reboot"))
        ) {
          throw malformedDefinitionState(
            "executionHold",
            "unknown Job hold history contradicts termination evidence",
          );
        }
        if (job.state === "unknown" && hold?.released_at === null) {
          releaseExecutionHoldSql.run({
            attemptId: hold.attempt_id,
            releasedAt: requestedAt,
            releaseReason: "duplicate_effects_acknowledged",
            acknowledged: 1,
          });
          setAttemptArtifactExpirySql.run({
            attemptId: hold.attempt_id,
            artifactsExpireAt: artifactExpiry(
              requestedAt,
              readinessContext.hostConfiguration.retention.artifactMs,
            ),
          });
          appendEvent({
            createdAt: requestedAt,
            eventCode: "EXECUTION_HOLD_RELEASED",
            definitionId: hold.definition_id,
            definitionRevision: hold.definition_revision,
            jobId,
            details: {
              attemptId: hold.attempt_id,
              jobId,
              releaseReason: "duplicate_effects_acknowledged",
            },
          });
        }
        insertManualRetrySql.run({
          recoveryKey,
          jobId,
          attemptId,
          attemptNumber,
          requestedAt,
          duplicateEffectsAcknowledged: acknowledgeDuplicateEffects ? 1 : 0,
        });
        if (
          queueManualRetryJobSql.run({
            jobId,
            expectedState: job.state,
          }).changes !== 1
        ) {
          throw new Error("Manual Retry Job eligibility changed");
        }
        appendEvent({
          createdAt: requestedAt,
          eventCode: "JOB_MANUAL_RETRY_QUEUED",
          definitionId: job.definition_id,
          definitionRevision: job.definition_revision,
          ...(job.schedule_id === null
            ? {}
            : {
                scheduleId: job.schedule_id,
                scheduleRevision: job.schedule_revision as number,
                occurrenceId: job.occurrence_id as string,
              }),
          jobId,
          details: {
            jobId,
            attemptId,
            attemptNumber,
            previousState: job.state,
            state: "queued",
            duplicateEffectsAcknowledged: acknowledgeDuplicateEffects,
          },
        });
        const resultingJob = inspectJobSql.get(jobId) as unknown as JobRow;
        const manualRetry = findManualRetryByKeySql.get(
          recoveryKey,
        ) as unknown as ManualRetryRow;
        database.exec("COMMIT");
        return {
          changed: true,
          job: durableJob(resultingJob),
          manualRetry: durableManualRetry(manualRetry),
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "MANUAL_RETRY_REQUEST_FAILED",
          "Could not atomically create the Manual Retry Attempt.",
          { jobId, recoveryKeySha256: hashUtf8(recoveryKey) },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry the same recovery with the same Recovery key.",
        );
      }
    },
    requestCancellation(jobId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const job = inspectJobSql.get(jobId) as JobRow | undefined;
        if (job === undefined) throw missingJob(jobId);
        const waitingCancellation = inspectWaitingCancellationSql.get(jobId) as
          WaitingCancellationRow | undefined;
        if (waitingCancellation !== undefined) {
          database.exec("COMMIT");
          return {
            changed: false,
            job: durableJob(job),
            cancellation: durableWaitingCancellation(waitingCancellation),
          };
        }
        const activeCancellation = inspectCancellationSql.get(jobId) as
          CancellationRow | undefined;
        if (activeCancellation !== undefined) {
          database.exec("COMMIT");
          return {
            changed: false,
            job: durableJob(job),
            cancellation: durableCancellation(activeCancellation),
          };
        }

        if (job.state === "queued" || job.state === "retry_wait") {
          const requestId = randomUUID();
          insertWaitingCancellationSql.run({
            requestId,
            jobId,
            requestedAt: now,
          });
          if (
            cancelWaitingJobSql.run({
              jobId,
              expectedState: job.state,
            }).changes !== 1
          ) {
            throw new Error("waiting Job Cancellation state changed");
          }
          appendEvent({
            createdAt: now,
            eventCode: "JOB_CANCELLED",
            definitionId: job.definition_id,
            definitionRevision: job.definition_revision,
            jobId,
            details: {
              cancellationRequestId: requestId,
              jobId,
              previousState: job.state,
              state: "cancelled",
            },
          });
          const resultingJob = inspectJobSql.get(jobId) as unknown as JobRow;
          const cancellation = inspectWaitingCancellationSql.get(
            jobId,
          ) as unknown as WaitingCancellationRow;
          database.exec("COMMIT");
          automaticRetryDeadlines.delete(jobId);
          return {
            changed: true,
            job: durableJob(resultingJob),
            cancellation: durableWaitingCancellation(cancellation),
          };
        }

        const attempts = inspectJobAttemptsSql.all(
          jobId,
        ) as unknown as AttemptRow[];
        const activeAttempt = attempts.find(
          (attempt) => attempt.state === "running",
        );
        if (job.state !== "running" || activeAttempt === undefined) {
          throw new QueueDiagnosticError({
            code: "JOB_CANCELLATION_NOT_ACTIVE",
            message:
              "Job is terminal and cannot accept another Cancellation transition.",
            evidence: { jobId, state: job.state },
            nextAction:
              "Inspect the immutable terminal Job outcome; use a new Trigger for another intended execution.",
          });
        }
        const requestId = randomUUID();
        insertCancellationSql.run({
          requestId,
          attemptId: activeAttempt.attempt_id,
          jobId,
          ownershipFence: activeAttempt.ownership_fence,
          requestedAt: now,
        });
        if (requestCancellationSql.run({ jobId }).changes !== 1) {
          throw new Error("active Job Cancellation state changed");
        }
        appendEvent({
          createdAt: now,
          eventCode: "JOB_CANCELLATION_REQUESTED",
          definitionId: job.definition_id,
          definitionRevision: job.definition_revision,
          jobId,
          details: {
            requestId,
            attemptId: activeAttempt.attempt_id,
            jobId,
            state: "cancel_requested",
          },
        });
        const resultingJob = inspectJobSql.get(jobId) as unknown as JobRow;
        const cancellation = inspectCancellationSql.get(
          jobId,
        ) as unknown as CancellationRow;
        database.exec("COMMIT");
        return {
          changed: true,
          job: durableJob(resultingJob),
          cancellation: durableCancellation(cancellation),
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "JOB_CANCELLATION_REQUEST_FAILED",
          "Could not durably request Cancellation.",
          { jobId },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry the same Job Cancellation request.",
        );
      }
    },
    releaseExecutionHold(jobId) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const job = inspectJobSql.get(jobId) as JobRow | undefined;
        if (job === undefined) throw missingJob(jobId);
        const hold = inspectExecutionHoldSql.get(jobId) as
          ExecutionHoldRow | undefined;
        if (hold === undefined) {
          throw new QueueDiagnosticError({
            code: "EXECUTION_HOLD_NOT_FOUND",
            message: "Job has no Execution hold.",
            evidence: { jobId },
            nextAction:
              "Inspect the Job and release only an active unknown-execution hold.",
          });
        }
        if (hold.released_at === null) {
          releaseExecutionHoldSql.run({
            attemptId: hold.attempt_id,
            releasedAt: now,
            releaseReason: "duplicate_effects_acknowledged",
            acknowledged: 1,
          });
          setAttemptArtifactExpirySql.run({
            attemptId: hold.attempt_id,
            artifactsExpireAt: artifactExpiry(
              now,
              readinessContext.hostConfiguration.retention.artifactMs,
            ),
          });
          appendEvent({
            createdAt: now,
            eventCode: "EXECUTION_HOLD_RELEASED",
            definitionId: hold.definition_id,
            definitionRevision: hold.definition_revision,
            jobId,
            details: {
              attemptId: hold.attempt_id,
              jobId,
              releaseReason: "duplicate_effects_acknowledged",
            },
          });
        }
        const resultingHold = inspectExecutionHoldSql.get(
          jobId,
        ) as unknown as ExecutionHoldRow;
        database.exec("COMMIT");
        return {
          changed: hold.released_at === null,
          job: durableJob(job),
          executionHold: durableExecutionHold(resultingHold),
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "EXECUTION_HOLD_RELEASE_FAILED",
          "Could not atomically release the Execution hold.",
          { jobId },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry the acknowledged hold release.",
        );
      }
    },
    readOutput(artifactId, cursor) {
      if (
        typeof artifactId !== "string" ||
        artifactId.length === 0 ||
        Buffer.byteLength(artifactId, "utf8") > 256
      ) {
        throw missingOutputArtifact("invalid or oversized artifact identity");
      }
      if (!Number.isSafeInteger(cursor) || cursor < 0) {
        throw new QueueDiagnosticError({
          code: "OUTPUT_CURSOR_INVALID",
          message: "Output byte cursor is invalid.",
          evidence: { artifactId, cursor },
          nextAction:
            "Use a non-negative safe-integer zero-based byte cursor, then retry 'omqueue output read'.",
        });
      }
      const row = findOutputArtifactSql.get(artifactId, artifactId) as
        OutputArtifactRow | undefined;
      if (row === undefined) throw missingOutputArtifact(artifactId);
      const state = parseAttemptState(row.state);
      const outputCapture = parseOutputCapture(row.output_capture);
      const artifact = findArtifactSql.get(artifactId) as
        ArtifactRow | undefined;
      if (artifact !== undefined) parseArtifactRow(artifact);
      const stdoutArtifactId = parseOutputArtifactId(
        row.stdout_artifact_id,
        "attempt/output/stdout/artifactId",
      );
      const stderrArtifactId = parseOutputArtifactId(
        row.stderr_artifact_id,
        "attempt/output/stderr/artifactId",
      );
      if (
        stdoutArtifactId === stderrArtifactId ||
        (artifactId !== stdoutArtifactId && artifactId !== stderrArtifactId)
      ) {
        throw malformedDefinitionState(
          "attempt/output",
          "Output artifact association is inconsistent",
        );
      }
      if (artifact?.expired_at !== null && artifact?.expired_at !== undefined) {
        throw new QueueDiagnosticError({
          code: "OUTPUT_ARTIFACT_EXPIRED",
          message:
            "Output artifact bytes expired under the configured retention policy.",
          evidence: {
            artifactId,
            totalBytes: artifact.total_bytes,
            sha256: artifact.sha256,
            expiresAt: artifact.expires_at,
            expiredAt: artifact.expired_at,
          },
          nextAction:
            "Inspect the owning Job for preserved structured outcome and artifact metadata; rerun the work with a new Trigger only if fresh Output is required.",
        });
      }
      const terminalBytes =
        artifact !== undefined
          ? artifact.total_bytes
          : state === "running"
            ? null
            : artifactId === stdoutArtifactId
              ? parseOutputBytes(
                  row.stdout_bytes,
                  "attempt/output/stdout/totalBytes",
                )
              : parseOutputBytes(
                  row.stderr_bytes,
                  "attempt/output/stderr/totalBytes",
                );
      let digest = artifact?.sha256 ?? null;
      if (
        digest === null &&
        terminalBytes !== null &&
        row.artifacts_expire_at !== null
      ) {
        digest = inspectOutputArtifact(
          stateRoot,
          artifactId,
          terminalBytes,
          outputCapture === 0,
        ).sha256;
      }
      return readOutputChunk(
        stateRoot,
        artifactId,
        cursor,
        terminalBytes,
        outputCapture === 0,
        retentionView(artifact, digest, row.artifacts_expire_at),
      );
    },
    readStatusSummary() {
      const read = <T>(operation: () => T): QueueStatusRead<T> => {
        try {
          return { available: true, value: operation() };
        } catch (error) {
          return {
            available: false,
            errorCode:
              error instanceof Error &&
              "code" in error &&
              typeof error.code === "string"
                ? error.code
                : "UNKNOWN",
          };
        }
      };
      const durableRecords = read(
        () =>
          durableRecordCountsSql.get() as unknown as QueueDurableRecordCounts,
      );
      const queueDepth = read(() => {
        const depth: QueueDepthByState = {
          queued: 0,
          running: 0,
          retry_wait: 0,
          succeeded: 0,
          failed: 0,
          cancel_requested: 0,
          cancelled: 0,
          unknown: 0,
        };
        const rows = queueDepthSql.all() as unknown as readonly {
          readonly state: string;
          readonly count: number;
        }[];
        for (const row of rows) {
          const state = parseJobState(row.state);
          (depth as Record<JobState, number>)[state] = row.count;
        }
        return depth;
      });
      const deadLetters = read(
        () =>
          (
            deadLetterCountSql.get() as unknown as {
              readonly count: number;
            }
          ).count,
      );
      const capacityUsage = read(() => {
        const counts = capacityUsageSql.get() as unknown as {
          readonly activeAttempts: number;
          readonly executionHolds: number;
        };
        const rows =
          capacityUsageReferencesSql.all() as unknown as Array<QueueCapacityUsageReference>;
        const referencesTruncated = rows.length > 50;
        if (referencesTruncated) rows.pop();
        return {
          activeAttempts: counts.activeAttempts,
          executionHolds: counts.executionHolds,
          references: rows,
          referencesTruncated,
        };
      });
      return { durableRecords, queueDepth, deadLetters, capacityUsage };
    },
    claimNextQueuedJob() {
      refreshAutomaticRetryEligibility();
      const claimParameters = {
        capacity: readinessContext.hostConfiguration.dispatcher.capacity,
      };
      if (
        (nextQueuedJobSql.get(claimParameters) as JobRow | undefined) ===
        undefined
      ) {
        return undefined;
      }
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const job = nextQueuedJobSql.get(claimParameters) as JobRow | undefined;
        if (job === undefined) {
          database.exec("COMMIT");
          return undefined;
        }
        const retry =
          job.state === "retry_wait"
            ? (pendingAutomaticRetrySql.get(job.job_id) as
                AutomaticRetryRow | undefined)
            : undefined;
        const manualRetry =
          job.state === "queued"
            ? (pendingManualRetrySql.get(job.job_id) as
                ManualRetryRow | undefined)
            : undefined;
        if (job.state === "retry_wait" && retry === undefined) {
          throw malformedDefinitionState(
            "automaticRetry",
            "retry_wait Job is missing pending Retry evidence",
          );
        }
        const parsedRetry =
          retry === undefined ? undefined : durableAutomaticRetry(retry);
        const parsedManualRetry =
          manualRetry === undefined
            ? undefined
            : durableManualRetry(manualRetry);
        const attemptNumber =
          parsedManualRetry?.attemptNumber ??
          parsedRetry?.nextAttemptNumber ??
          1;
        const attemptId = parsedManualRetry?.attemptId ?? randomUUID();
        const ownershipFence = randomUUID();
        const stdoutArtifactId = randomUUID();
        const stderrArtifactId = randomUUID();
        const resultArtifactId = randomUUID();
        const payload = jobPayload(job);
        if (
          parsedManualRetry === undefined &&
          payload.retryPolicy.maxAttempts < attemptNumber
        ) {
          throw malformedDefinitionState(
            "automaticRetry",
            "pending Retry exceeds the immutable Job policy budget",
          );
        }
        const attemptOutputByteLimit = Math.min(
          payload.resourceLimits.attemptOutputBytes,
          readinessContext.hostConfiguration.resources.attemptOutputBytes,
        );
        const resultArtifactByteLimit = Math.min(
          payload.resourceLimits.resultArtifactBytes,
          readinessContext.hostConfiguration.resources.resultArtifactBytes,
        );
        if (
          claimJobSql.run({ jobId: job.job_id, expectedState: job.state })
            .changes !== 1
        ) {
          throw new Error("eligible Job claim state changed");
        }
        if (
          parsedRetry !== undefined &&
          claimAutomaticRetrySql.run({
            jobId: job.job_id,
            nextAttemptNumber: attemptNumber,
            claimedAt: now,
          }).changes !== 1
        ) {
          throw new Error("pending automatic Retry claim state changed");
        }
        insertAttemptSql.run({
          attemptId,
          jobId: job.job_id,
          attemptNumber,
          ownershipFence,
          claimedAt: now,
          stdoutArtifactId,
          stderrArtifactId,
          resultArtifactId,
          leaseHeartbeatAt: now,
          attemptOutputByteLimit,
          resultArtifactByteLimit,
        });
        if (
          parsedManualRetry !== undefined &&
          claimManualRetrySql.run({ attemptId, claimedAt: now }).changes !== 1
        ) {
          throw new Error("pending Manual Retry claim state changed");
        }
        if (payload.executionTimeoutMs !== undefined) {
          insertExecutionTimeoutSql.run({
            requestId: randomUUID(),
            attemptId,
            jobId: job.job_id,
            ownershipFence,
            timeoutMs: payload.executionTimeoutMs,
            startedAt: now,
          });
        }
        if (parsedRetry !== undefined) {
          clearAutomaticRetryEligibilitySql.run(job.job_id);
        }
        database.exec("COMMIT");
        if (parsedRetry !== undefined) {
          automaticRetryDeadlines.delete(job.job_id);
        }
        return {
          attemptId,
          jobId: job.job_id,
          definitionId: job.definition_id,
          definitionRevision: parsePositiveSafeInteger(
            job.definition_revision,
            "job/definitionRevision",
          ),
          ownershipFence,
          command: payload.command,
          canonicalTriggerInput: job.trigger_input_json,
          attemptOutputByteLimit,
          resultArtifactByteLimit,
          cancellationGraceMs:
            readinessContext.hostConfiguration.supervision.cancellationGraceMs,
          leaseHeartbeatMs:
            readinessContext.hostConfiguration.supervision.leaseHeartbeatMs,
          executionTimeoutMs: payload.executionTimeoutMs ?? null,
          outputArtifacts: {
            stdout: stdoutArtifactId,
            stderr: stderrArtifactId,
          },
          resultArtifact: resultArtifactId,
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "DISPATCH_CLAIM_FAILED",
          "Could not atomically claim the next eligible Job.",
          { databasePath },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry dispatch.",
        );
      }
    },
    listActiveAttemptLeases() {
      return activeAttemptLeasesSql.all() as unknown as readonly ActiveAttemptLease[];
    },
    listActiveCancellations() {
      return activeCancellationsSql.all() as unknown as readonly ActiveCancellation[];
    },
    listActiveExecutionTimeouts() {
      return activeExecutionTimeoutsSql.all() as unknown as readonly ActiveExecutionTimeout[];
    },
    requestExecutionTimeout(attemptId, ownershipFence) {
      const requestedAt = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const timeout = findExecutionTimeoutByAttemptSql.get(attemptId) as
          ExecutionTimeoutRow | undefined;
        if (
          timeout === undefined ||
          timeout.ownership_fence !== ownershipFence
        ) {
          database.exec("COMMIT");
          return false;
        }
        if (timeout.disposition !== "pending") {
          database.exec("COMMIT");
          return timeout.disposition === "requested";
        }
        const attempt = findAttemptSql.get(attemptId) as
          AttemptFinalizationRow | undefined;
        const cancellation = findCancellationByAttemptSql.get(attemptId) as
          CancellationRow | undefined;
        if (
          attempt === undefined ||
          attempt.state !== "running" ||
          attempt.job_state !== "running" ||
          cancellation?.disposition === "requested"
        ) {
          database.exec("COMMIT");
          return false;
        }
        if (
          requestExecutionTimeoutSql.run({
            attemptId,
            ownershipFence,
            requestedAt,
          }).changes !== 1
        ) {
          throw new Error("active Execution timeout state changed");
        }
        appendEvent({
          createdAt: requestedAt,
          eventCode: "JOB_EXECUTION_TIMEOUT_REQUESTED",
          definitionId: attempt.definition_id,
          definitionRevision: attempt.definition_revision,
          jobId: attempt.job_id,
          details: {
            requestId: timeout.request_id,
            attemptId,
            attemptNumber: attempt.attempt_number,
            timeoutMs: timeout.timeout_ms,
            startedAt: timeout.started_at,
            state: "running",
          },
        });
        database.exec("COMMIT");
        return true;
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "EXECUTION_TIMEOUT_REQUEST_FAILED",
          "Could not durably request elapsed Execution-timeout control.",
          { attemptId },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry timeout control without launching the Job.",
        );
      }
    },
    listActiveExecutionHolds() {
      return (
        activeExecutionHoldsSql.all() as unknown as ExecutionHoldRow[]
      ).map(durableExecutionHold);
    },
    heartbeatAttemptLease(attemptId, ownershipFence) {
      return (
        heartbeatAttemptLeaseSql.run({
          attemptId,
          ownershipFence,
          heartbeatAt: nowIsoString(clock),
        }).changes === 1
      );
    },
    reconcileAttemptUnknown(attemptId, ownershipFence, terminationEvidence) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const attempt = findAttemptSql.get(attemptId) as
          AttemptFinalizationRow | undefined;
        if (
          attempt === undefined ||
          attempt.ownership_fence !== ownershipFence ||
          attempt.state !== "running" ||
          (attempt.job_state !== "running" &&
            attempt.job_state !== "cancel_requested")
        ) {
          database.exec("COMMIT");
          return false;
        }
        const payload = jobSnapshotPayload(attempt.definition_snapshot_json);
        const cancellation = findCancellationByAttemptSql.get(attemptId) as
          CancellationRow | undefined;
        const executionTimeout = findExecutionTimeoutByAttemptSql.get(
          attemptId,
        ) as ExecutionTimeoutRow | undefined;
        if (cancellation?.disposition === "requested") {
          resolveCancellationSql.run({
            requestId: cancellation.request_id,
            attemptId,
            ownershipFence,
            signalDeliveredAt: null,
            resolvedAt: now,
            disposition: "unknown",
          });
        }
        if (executionTimeout?.disposition === "requested") {
          resolveExecutionTimeoutSql.run({
            requestId: executionTimeout.request_id,
            attemptId,
            ownershipFence,
            signalDeliveredAt: null,
            resolvedAt: now,
            disposition: "unknown",
            automaticRetryEligible: 0,
          });
        } else if (executionTimeout?.disposition === "pending") {
          resolveUnelapsedExecutionTimeoutSql.run({
            attemptId,
            ownershipFence,
            resolvedAt: now,
          });
        }
        insertUnknownOutcomeSql.run({
          attemptId,
          jobId: attempt.job_id,
          unknownAt: now,
          diagnostic:
            terminationEvidence === "host_reboot"
              ? "Attempt outcome is unknown, but a changed host-boot identity confirms that its local process tree ended."
              : "Attempt reconciliation closed without trustworthy terminal or matching live-supervisor evidence.",
          terminationEvidence: terminationEvidence ?? null,
        });
        if (terminationEvidence === "host_reboot") {
          setAttemptArtifactExpirySql.run({
            attemptId,
            artifactsExpireAt: artifactExpiry(
              now,
              readinessContext.hostConfiguration.retention.artifactMs,
            ),
          });
        } else {
          insertExecutionHoldSql.run({
            attemptId,
            jobId: attempt.job_id,
            definitionId: attempt.definition_id,
            definitionRevision: attempt.definition_revision,
            concurrencyKey: payload.concurrencyKey ?? null,
            createdAt: now,
          });
        }
        finalizeJobSql.run({ jobId: attempt.job_id, state: "unknown" });
        appendEvent({
          createdAt: now,
          eventCode: "JOB_EXECUTION_UNKNOWN",
          definitionId: attempt.definition_id,
          definitionRevision: attempt.definition_revision,
          jobId: attempt.job_id,
          details: {
            attemptId,
            attemptNumber: attempt.attempt_number,
            outcomeCode: "EXECUTION_OUTCOME_UNKNOWN",
            state: "unknown",
            ...(terminationEvidence === undefined
              ? {}
              : { terminationEvidence }),
            ...(cancellation === undefined
              ? {}
              : { cancellationRequestId: cancellation.request_id }),
            ...(executionTimeout?.disposition !== "requested"
              ? {}
              : { executionTimeoutRequestId: executionTimeout.request_id }),
          },
        });
        database.exec("COMMIT");
        return true;
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "ATTEMPT_RECONCILIATION_FAILED",
          "Could not durably reconcile the uncertain Attempt.",
          { attemptId },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry reconciliation without launching the Job.",
        );
      }
    },
    reconcileCancellationUnknown(acknowledgement) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const attempt = findAttemptSql.get(acknowledgement.attemptId) as
          AttemptFinalizationRow | undefined;
        const cancellation = findCancellationByAttemptSql.get(
          acknowledgement.attemptId,
        ) as CancellationRow | undefined;
        if (
          attempt === undefined ||
          cancellation === undefined ||
          acknowledgement.requestId !== cancellation.request_id ||
          acknowledgement.jobId !== attempt.job_id ||
          acknowledgement.ownershipFence !== attempt.ownership_fence ||
          acknowledgement.requestedAt !== cancellation.requested_at ||
          cancellation.disposition !== "requested" ||
          attempt.state !== "running" ||
          attempt.job_state !== "cancel_requested"
        ) {
          database.exec("COMMIT");
          return false;
        }
        const payload = jobSnapshotPayload(attempt.definition_snapshot_json);
        const executionTimeout = findExecutionTimeoutByAttemptSql.get(
          attempt.attempt_id,
        ) as ExecutionTimeoutRow | undefined;
        resolveCancellationSql.run({
          requestId: cancellation.request_id,
          attemptId: attempt.attempt_id,
          ownershipFence: attempt.ownership_fence,
          signalDeliveredAt: acknowledgement.signalDeliveredAt,
          resolvedAt: now,
          disposition: "unknown",
        });
        if (executionTimeout?.disposition === "pending") {
          resolveUnelapsedExecutionTimeoutSql.run({
            attemptId: attempt.attempt_id,
            ownershipFence: attempt.ownership_fence,
            resolvedAt: now,
          });
        }
        insertUnknownOutcomeSql.run({
          attemptId: attempt.attempt_id,
          jobId: attempt.job_id,
          unknownAt: now,
          diagnostic:
            "Cancellation could not confirm termination of the owned Attempt process group.",
          terminationEvidence: null,
        });
        insertExecutionHoldSql.run({
          attemptId: attempt.attempt_id,
          jobId: attempt.job_id,
          definitionId: attempt.definition_id,
          definitionRevision: attempt.definition_revision,
          concurrencyKey: payload.concurrencyKey ?? null,
          createdAt: now,
        });
        finalizeJobSql.run({ jobId: attempt.job_id, state: "unknown" });
        appendEvent({
          createdAt: now,
          eventCode: "JOB_EXECUTION_UNKNOWN",
          definitionId: attempt.definition_id,
          definitionRevision: attempt.definition_revision,
          jobId: attempt.job_id,
          details: {
            attemptId: attempt.attempt_id,
            attemptNumber: attempt.attempt_number,
            cancellationRequestId: cancellation.request_id,
            outcomeCode: "EXECUTION_OUTCOME_UNKNOWN",
            state: "unknown",
          },
        });
        database.exec("COMMIT");
        return true;
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "ATTEMPT_CANCELLATION_RECONCILIATION_FAILED",
          "Could not durably finalize uncertain Cancellation.",
          {
            attemptId: acknowledgement.attemptId,
            requestId: acknowledgement.requestId,
          },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry Cancellation evidence collection without launching the Job.",
        );
      }
    },
    reconcileExecutionTimeoutUnknown(acknowledgement) {
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        const attempt = findAttemptSql.get(acknowledgement.attemptId) as
          AttemptFinalizationRow | undefined;
        const executionTimeout = findExecutionTimeoutByAttemptSql.get(
          acknowledgement.attemptId,
        ) as ExecutionTimeoutRow | undefined;
        if (
          attempt === undefined ||
          executionTimeout === undefined ||
          acknowledgement.requestId !== executionTimeout.request_id ||
          acknowledgement.jobId !== attempt.job_id ||
          acknowledgement.ownershipFence !== attempt.ownership_fence ||
          acknowledgement.timeoutMs !== executionTimeout.timeout_ms ||
          acknowledgement.requestedAt !== executionTimeout.requested_at ||
          executionTimeout.disposition !== "requested" ||
          attempt.state !== "running" ||
          attempt.job_state !== "running"
        ) {
          database.exec("COMMIT");
          return false;
        }
        const payload = jobSnapshotPayload(attempt.definition_snapshot_json);
        resolveExecutionTimeoutSql.run({
          requestId: executionTimeout.request_id,
          attemptId: attempt.attempt_id,
          ownershipFence: attempt.ownership_fence,
          signalDeliveredAt: acknowledgement.signalDeliveredAt,
          resolvedAt: now,
          disposition: "unknown",
          automaticRetryEligible: 0,
        });
        insertUnknownOutcomeSql.run({
          attemptId: attempt.attempt_id,
          jobId: attempt.job_id,
          unknownAt: now,
          diagnostic:
            "Execution-timeout control could not confirm termination of the owned Attempt process group.",
          terminationEvidence: null,
        });
        insertExecutionHoldSql.run({
          attemptId: attempt.attempt_id,
          jobId: attempt.job_id,
          definitionId: attempt.definition_id,
          definitionRevision: attempt.definition_revision,
          concurrencyKey: payload.concurrencyKey ?? null,
          createdAt: now,
        });
        finalizeJobSql.run({ jobId: attempt.job_id, state: "unknown" });
        appendEvent({
          createdAt: now,
          eventCode: "JOB_EXECUTION_UNKNOWN",
          definitionId: attempt.definition_id,
          definitionRevision: attempt.definition_revision,
          jobId: attempt.job_id,
          details: {
            attemptId: attempt.attempt_id,
            attemptNumber: attempt.attempt_number,
            executionTimeoutRequestId: executionTimeout.request_id,
            outcomeCode: "EXECUTION_OUTCOME_UNKNOWN",
            state: "unknown",
          },
        });
        database.exec("COMMIT");
        return true;
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "ATTEMPT_TIMEOUT_RECONCILIATION_FAILED",
          "Could not durably finalize uncertain Execution-timeout control.",
          {
            attemptId: acknowledgement.attemptId,
            requestId: acknowledgement.requestId,
          },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry timeout evidence collection without launching the Job.",
        );
      }
    },
    finalizeAttempt(packet) {
      try {
        database.exec("BEGIN IMMEDIATE");
        const attempt = findAttemptSql.get(packet.attemptId) as
          AttemptFinalizationRow | undefined;
        if (
          attempt === undefined ||
          attempt.job_id !== packet.jobId ||
          attempt.ownership_fence !== packet.ownershipFence
        ) {
          database.exec("COMMIT");
          return "ignored";
        }
        const cancellation = findCancellationByAttemptSql.get(
          packet.attemptId,
        ) as CancellationRow | undefined;
        const executionTimeout = findExecutionTimeoutByAttemptSql.get(
          packet.attemptId,
        ) as ExecutionTimeoutRow | undefined;
        const manualRetry = findManualRetryByAttemptSql.get(
          packet.attemptId,
        ) as ManualRetryRow | undefined;
        const unknown = findUnknownOutcomeSql.get(packet.attemptId) as
          UnknownOutcomeRow | undefined;
        if (unknown !== undefined && unknown.attempt_id === packet.attemptId) {
          const packetJson = canonicalJson(packet);
          const existingLate = findLateEvidenceSql.get(packet.attemptId) as
            LateEvidenceRow | undefined;
          if (existingLate !== undefined) {
            database.exec("COMMIT");
            return existingLate.packet_json === packetJson
              ? "already-finalized"
              : "ignored";
          }
          if (!terminalPacketArtifactClaimsArePossible(attempt, packet)) {
            database.exec("COMMIT");
            return "ignored";
          }
          const retainedArtifacts = new Map<string, ArtifactRow>();
          for (const reference of [
            packet.output?.stdout,
            packet.output?.stderr,
            packet.result ?? undefined,
          ]) {
            if (reference === undefined) continue;
            const retained = findArtifactSql.get(reference.artifactId) as
              ArtifactRow | undefined;
            if (retained !== undefined) {
              retainedArtifacts.set(
                retained.artifact_id,
                parseArtifactRow(retained),
              );
            }
          }
          if (
            !terminalPacketMatchesRetainedArtifacts(packet, retainedArtifacts)
          ) {
            database.exec("COMMIT");
            return "ignored";
          }
          const outputInspection = terminalPacketOutputMetadata(
            attempt,
            packet,
            stateRoot,
            retainedArtifacts,
          );
          const resultInspection = terminalPacketResult(
            attempt,
            packet,
            stateRoot,
            packet.result === undefined || packet.result === null
              ? undefined
              : retainedArtifacts.get(packet.result.artifactId),
          );
          if (
            outputInspection.status === "permanently-invalid" ||
            resultInspection.status === "permanently-invalid"
          ) {
            database.exec("COMMIT");
            return "ignored";
          }
          if (
            outputInspection.status === "retryable" ||
            resultInspection.status === "retryable"
          ) {
            database.exec("COMMIT");
            return "retryable";
          }
          const output = outputInspection.value;
          const result = resultInspection.value;
          if (
            !terminalPacketRespectsResourceLimits(
              attempt,
              packet,
              output,
              result,
            )
          ) {
            database.exec("COMMIT");
            return "ignored";
          }
          const attachedAt = nowIsoString(clock);
          const artifactsExpireAt =
            attempt.artifacts_expire_at ??
            artifactExpiry(
              attachedAt,
              readinessContext.hostConfiguration.retention.artifactMs,
            );
          setAttemptArtifactExpirySql.run({
            attemptId: packet.attemptId,
            artifactsExpireAt,
          });
          insertArtifactSql.run({
            artifactId: attempt.stdout_artifact_id,
            attemptId: packet.attemptId,
            artifactKind: "stdout",
            totalBytes: output.stdoutBytes,
            sha256: output.stdoutSha256,
            expiresAt: artifactsExpireAt,
          });
          insertArtifactSql.run({
            artifactId: attempt.stderr_artifact_id,
            attemptId: packet.attemptId,
            artifactKind: "stderr",
            totalBytes: output.stderrBytes,
            sha256: output.stderrSha256,
            expiresAt: artifactsExpireAt,
          });
          if (packet.result !== undefined && packet.result !== null) {
            insertArtifactSql.run({
              artifactId: packet.result.artifactId,
              attemptId: packet.attemptId,
              artifactKind: "result",
              totalBytes: packet.result.totalBytes,
              sha256: packet.result.sha256,
              expiresAt: artifactsExpireAt,
            });
          }
          insertLateEvidenceSql.run({
            attemptId: packet.attemptId,
            attachedAt,
            packetJson,
          });
          const released = releaseExecutionHoldSql.run({
            attemptId: packet.attemptId,
            releasedAt: attachedAt,
            releaseReason: "late_terminal_evidence",
            acknowledged: 0,
          }).changes;
          if (released === 1) {
            appendEvent({
              createdAt: attachedAt,
              eventCode: "EXECUTION_HOLD_RELEASED",
              definitionId: attempt.definition_id,
              definitionRevision: attempt.definition_revision,
              jobId: packet.jobId,
              details: {
                attemptId: packet.attemptId,
                jobId: packet.jobId,
                releaseReason: "late_terminal_evidence",
              },
            });
          }
          database.exec("COMMIT");
          return "late-evidence";
        }
        if (packetMatchesTerminalAttempt(attempt, packet, executionTimeout)) {
          database.exec("COMMIT");
          return "already-finalized";
        }
        if (
          attempt.state !== "running" ||
          (attempt.job_state !== "running" &&
            attempt.job_state !== "cancel_requested")
        ) {
          database.exec("COMMIT");
          return "ignored";
        }
        if (
          packet.cancellation !== undefined &&
          (cancellation === undefined ||
            cancellation.disposition !== "requested" ||
            packet.cancellation.requestId !== cancellation.request_id ||
            ((packet.cancellation.status === "cancelled" ||
              packet.cancellation.status === "superseded") &&
              packet.outcomeCode === "COMMAND_START_FAILED") ||
            (packet.cancellation.status === "cancelled" &&
              (packet.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" ||
                packet.outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
                packet.outcomeCode === "RESULT_PUBLICATION_INVALID")) ||
            (packet.cancellation.status === "superseded" &&
              packet.outcomeCode !== "OUTPUT_LIMIT_EXCEEDED" &&
              packet.outcomeCode !== "RESULT_LIMIT_EXCEEDED" &&
              packet.outcomeCode !== "RESULT_PUBLICATION_INVALID"))
        ) {
          database.exec("COMMIT");
          return "ignored";
        }
        if (
          packet.executionTimeout !== undefined &&
          (executionTimeout === undefined ||
            executionTimeout.disposition !== "requested" ||
            packet.executionTimeout.requestId !== executionTimeout.request_id ||
            ((packet.executionTimeout.status === "timed_out" ||
              packet.executionTimeout.status === "superseded") &&
              packet.outcomeCode === "COMMAND_START_FAILED") ||
            (packet.executionTimeout.status === "timed_out" &&
              (packet.outcomeCode === "OUTPUT_LIMIT_EXCEEDED" ||
                packet.outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
                packet.outcomeCode === "RESULT_PUBLICATION_INVALID")) ||
            (packet.executionTimeout.status === "superseded" &&
              packet.outcomeCode !== "OUTPUT_LIMIT_EXCEEDED" &&
              packet.outcomeCode !== "RESULT_LIMIT_EXCEEDED" &&
              packet.outcomeCode !== "RESULT_PUBLICATION_INVALID"))
        ) {
          database.exec("COMMIT");
          return "ignored";
        }
        if (!terminalPacketArtifactClaimsArePossible(attempt, packet)) {
          database.exec("COMMIT");
          return "ignored";
        }
        const outputInspection = terminalPacketOutputMetadata(
          attempt,
          packet,
          stateRoot,
        );
        const resultInspection = terminalPacketResult(
          attempt,
          packet,
          stateRoot,
        );
        if (
          outputInspection.status === "permanently-invalid" ||
          resultInspection.status === "permanently-invalid"
        ) {
          database.exec("COMMIT");
          return "ignored";
        }
        if (
          outputInspection.status === "retryable" ||
          resultInspection.status === "retryable"
        ) {
          database.exec("COMMIT");
          return "retryable";
        }
        const output = outputInspection.value;
        const result = resultInspection.value;
        if (
          !terminalPacketRespectsResourceLimits(attempt, packet, output, result)
        ) {
          database.exec("COMMIT");
          return "ignored";
        }
        const state =
          packet.outcomeCode === "COMMAND_SUCCEEDED" ? "succeeded" : "failed";
        const pendingCancellation =
          cancellation?.disposition === "requested" ? cancellation : undefined;
        const cancellationDisposition =
          pendingCancellation === undefined
            ? undefined
            : (packet.cancellation?.status ?? "late");
        const cancellationConfirmed = cancellationDisposition === "cancelled";
        const pendingExecutionTimeout =
          executionTimeout?.disposition === "requested"
            ? executionTimeout
            : undefined;
        const executionTimeoutDisposition =
          pendingExecutionTimeout === undefined
            ? undefined
            : (packet.executionTimeout?.status ?? "late");
        const executionTimedOut = executionTimeoutDisposition === "timed_out";
        const payload = jobSnapshotPayload(attempt.definition_snapshot_json);
        const attemptNumber = parsePositiveSafeInteger(
          attempt.attempt_number,
          "attempt/attemptNumber",
        );
        const automaticRetryScheduled =
          pendingCancellation === undefined &&
          manualRetry === undefined &&
          payload.retryPolicy.maxAttempts > attemptNumber &&
          (executionTimedOut ||
            (state === "failed" &&
              isOrdinaryProcessFailure(packet.outcomeCode)));
        const automaticRetry = (() => {
          if (!automaticRetryScheduled) return undefined;
          const delayMs = automaticRetryDelayMs(attemptNumber);
          const eligibleAt = automaticRetryEligibleAt(
            packet.finishedAt,
            delayMs,
          );
          return {
            failedAttemptId: packet.attemptId,
            failedAttemptNumber: attemptNumber,
            nextAttemptNumber: attemptNumber + 1,
            delayMs,
            eligibleAt,
            deadline: retryMonotonicDeadline(clock, eligibleAt, delayMs),
          };
        })();
        const jobState = cancellationConfirmed
          ? "cancelled"
          : automaticRetryScheduled
            ? "retry_wait"
            : executionTimedOut
              ? "failed"
              : state;
        const artifactsExpireAt = artifactExpiry(
          packet.finishedAt,
          readinessContext.hostConfiguration.retention.artifactMs,
        );
        insertArtifactSql.run({
          artifactId: attempt.stdout_artifact_id,
          attemptId: packet.attemptId,
          artifactKind: "stdout",
          totalBytes: output.stdoutBytes,
          sha256: output.stdoutSha256,
          expiresAt: artifactsExpireAt,
        });
        insertArtifactSql.run({
          artifactId: attempt.stderr_artifact_id,
          attemptId: packet.attemptId,
          artifactKind: "stderr",
          totalBytes: output.stderrBytes,
          sha256: output.stderrSha256,
          expiresAt: artifactsExpireAt,
        });
        if (packet.result !== undefined && packet.result !== null) {
          insertArtifactSql.run({
            artifactId: packet.result.artifactId,
            attemptId: packet.attemptId,
            artifactKind: "result",
            totalBytes: packet.result.totalBytes,
            sha256: packet.result.sha256,
            expiresAt: artifactsExpireAt,
          });
        }
        finalizeAttemptSql.run({
          attemptId: packet.attemptId,
          ownershipFence: packet.ownershipFence,
          state,
          finishedAt: packet.finishedAt,
          outcomeCode: packet.outcomeCode,
          exitCode: packet.exitCode,
          exitSignal: packet.exitSignal,
          diagnostic: packet.diagnostic,
          stdoutBytes: output.stdoutBytes,
          stderrBytes: output.stderrBytes,
          resultPresent: result.present,
          resultBytes: result.bytes,
          resultSha256: result.sha256,
          artifactsExpireAt,
        });
        if (pendingCancellation !== undefined) {
          resolveCancellationSql.run({
            requestId: pendingCancellation.request_id,
            attemptId: pendingCancellation.attempt_id,
            ownershipFence: pendingCancellation.ownership_fence,
            signalDeliveredAt: packet.cancellation?.signalDeliveredAt ?? null,
            resolvedAt: packet.finishedAt,
            disposition: packet.cancellation?.status ?? "late",
          });
        }
        if (pendingExecutionTimeout !== undefined) {
          resolveExecutionTimeoutSql.run({
            requestId: pendingExecutionTimeout.request_id,
            attemptId: pendingExecutionTimeout.attempt_id,
            ownershipFence: pendingExecutionTimeout.ownership_fence,
            signalDeliveredAt:
              packet.executionTimeout?.signalDeliveredAt ?? null,
            resolvedAt: packet.finishedAt,
            disposition: packet.executionTimeout?.status ?? "late",
            automaticRetryEligible:
              executionTimedOut && automaticRetryScheduled ? 1 : 0,
          });
        } else if (executionTimeout?.disposition === "pending") {
          resolveUnelapsedExecutionTimeoutSql.run({
            attemptId: executionTimeout.attempt_id,
            ownershipFence: executionTimeout.ownership_fence,
            resolvedAt: packet.finishedAt,
          });
        }
        if (automaticRetry !== undefined) {
          insertAutomaticRetrySql.run({
            jobId: packet.jobId,
            failedAttemptId: automaticRetry.failedAttemptId,
            failedAttemptNumber: automaticRetry.failedAttemptNumber,
            nextAttemptNumber: automaticRetry.nextAttemptNumber,
            eligibleAt: automaticRetry.eligibleAt,
            delayMs: automaticRetry.delayMs,
          });
        }
        finalizeJobSql.run({ jobId: packet.jobId, state: jobState });
        const definitionRevision = parsePositiveSafeInteger(
          attempt.definition_revision,
          "job/definitionRevision",
        );
        if (cancellationConfirmed && pendingCancellation !== undefined) {
          if (pendingExecutionTimeout !== undefined) {
            appendEvent({
              createdAt: packet.finishedAt,
              eventCode: "JOB_EXECUTION_TIMEOUT_LATE",
              definitionId: attempt.definition_id,
              definitionRevision,
              jobId: packet.jobId,
              details: {
                attemptId: packet.attemptId,
                attemptNumber,
                executionTimeoutRequestId: pendingExecutionTimeout.request_id,
                state: "cancelled",
              },
            });
          }
          appendEvent({
            createdAt: packet.finishedAt,
            eventCode: "JOB_CANCELLED",
            definitionId: attempt.definition_id,
            definitionRevision,
            jobId: packet.jobId,
            details: {
              attemptId: packet.attemptId,
              attemptNumber,
              cancellationRequestId: pendingCancellation.request_id,
              outcomeCode: "CANCELLATION_CONFIRMED",
              state: "cancelled",
            },
          });
        } else if (executionTimedOut && pendingExecutionTimeout !== undefined) {
          if (pendingCancellation !== undefined) {
            appendEvent({
              createdAt: packet.finishedAt,
              eventCode: "JOB_CANCELLATION_LATE",
              definitionId: attempt.definition_id,
              definitionRevision,
              jobId: packet.jobId,
              details: {
                attemptId: packet.attemptId,
                attemptNumber,
                cancellationRequestId: pendingCancellation.request_id,
                state: "failed",
              },
            });
          }
          appendEvent({
            createdAt: packet.finishedAt,
            eventCode: "JOB_TIMED_OUT",
            definitionId: attempt.definition_id,
            definitionRevision,
            jobId: packet.jobId,
            details: {
              attemptId: packet.attemptId,
              attemptNumber,
              executionTimeoutRequestId: pendingExecutionTimeout.request_id,
              timeoutMs: pendingExecutionTimeout.timeout_ms,
              outcomeCode: "EXECUTION_TIMED_OUT",
              automaticRetryEligible: automaticRetryScheduled,
              state: jobState,
              ...(automaticRetry === undefined
                ? {}
                : {
                    retryEligibleAt: automaticRetry.eligibleAt,
                    retryDelayMs: automaticRetry.delayMs,
                    nextAttemptNumber: automaticRetry.nextAttemptNumber,
                  }),
            },
          });
        } else {
          if (pendingCancellation !== undefined) {
            appendEvent({
              createdAt: packet.finishedAt,
              eventCode:
                cancellationDisposition === "superseded"
                  ? "JOB_CANCELLATION_SUPERSEDED"
                  : "JOB_CANCELLATION_LATE",
              definitionId: attempt.definition_id,
              definitionRevision,
              jobId: packet.jobId,
              details: {
                attemptId: packet.attemptId,
                attemptNumber,
                cancellationRequestId: pendingCancellation.request_id,
                ...(cancellationDisposition === "superseded"
                  ? {
                      signalDeliveredAt: packet.cancellation?.signalDeliveredAt,
                      outcomeCode: packet.outcomeCode,
                    }
                  : {}),
                state,
              },
            });
          }
          if (pendingExecutionTimeout !== undefined) {
            appendEvent({
              createdAt: packet.finishedAt,
              eventCode:
                executionTimeoutDisposition === "superseded"
                  ? "JOB_EXECUTION_TIMEOUT_SUPERSEDED"
                  : "JOB_EXECUTION_TIMEOUT_LATE",
              definitionId: attempt.definition_id,
              definitionRevision,
              jobId: packet.jobId,
              details: {
                attemptId: packet.attemptId,
                attemptNumber,
                executionTimeoutRequestId: pendingExecutionTimeout.request_id,
                ...(executionTimeoutDisposition === "superseded"
                  ? {
                      signalDeliveredAt:
                        packet.executionTimeout?.signalDeliveredAt,
                      outcomeCode: packet.outcomeCode,
                    }
                  : {}),
                state: jobState,
              },
            });
          }
          appendEvent({
            createdAt: packet.finishedAt,
            eventCode:
              state === "succeeded"
                ? "JOB_SUCCEEDED"
                : automaticRetryScheduled
                  ? "JOB_RETRY_SCHEDULED"
                  : "JOB_FAILED",
            definitionId: attempt.definition_id,
            definitionRevision,
            jobId: packet.jobId,
            details: {
              attemptId: packet.attemptId,
              attemptNumber,
              outcomeCode: packet.outcomeCode,
              state: jobState,
              ...(automaticRetry === undefined
                ? {}
                : {
                    retryEligibleAt: automaticRetry.eligibleAt,
                    retryDelayMs: automaticRetry.delayMs,
                    nextAttemptNumber: automaticRetry.nextAttemptNumber,
                  }),
            },
          });
        }
        database.exec("COMMIT");
        if (automaticRetry !== undefined) {
          automaticRetryDeadlines.set(packet.jobId, automaticRetry.deadline);
        }
        return "finalized";
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "ATTEMPT_FINALIZATION_FAILED",
          "Could not durably finalize the Attempt terminal packet.",
          { attemptId: packet.attemptId, jobId: packet.jobId },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry terminal packet collection.",
        );
      }
    },
    async reconcileInterruptedArtifactCollection() {
      return reconcileInterruptedArtifactCollection();
    },
    async collectExpiredArtifacts() {
      const now = nowIsoString(clock);
      let failed = 0;
      const preparationRows =
        artifactPreparationSql.all() as unknown as AttemptRow[];
      for (const attempt of preparationRows) {
        const expiresAt = attempt.artifacts_expire_at;
        if (expiresAt === null) continue;
        if (attempt.state === "running" && expiresAt > now) {
          // A released unknown Attempt may still have a live supervisor. Avoid
          // freezing its final byte metadata until collection is actually due.
          continue;
        }
        const prepareOutput = (
          artifactId: string,
          kind: "stdout" | "stderr",
          terminalBytes: number | null,
        ): void => {
          if (findArtifactSql.get(artifactId) !== undefined) return;
          try {
            const metadata = inspectOutputArtifact(
              stateRoot,
              artifactId,
              terminalBytes,
              attempt.output_capture === 0,
            );
            insertArtifactSql.run({
              artifactId,
              attemptId: attempt.attempt_id,
              artifactKind: kind,
              totalBytes: metadata.totalBytes,
              sha256: metadata.sha256,
              expiresAt,
            });
          } catch {
            // Unsafe, missing, or changing bytes remain unexpired and retryable.
          }
        };
        // The supervisor and terminal collection remove the Command's private
        // temporary directory when the Attempt ends; this retention-deadline
        // pass is the backstop for anything they missed (a crash, a hold
        // released by acknowledgement). Terminal history is never pruned.
        if (
          expiresAt <= now &&
          !(await removeAttemptTemporaryDirectory(
            stateRoot,
            attempt.attempt_id,
          ))
        ) {
          failed += 1;
        }
        prepareOutput(
          attempt.stdout_artifact_id,
          "stdout",
          attempt.stdout_bytes,
        );
        prepareOutput(
          attempt.stderr_artifact_id,
          "stderr",
          attempt.stderr_bytes,
        );
        if (
          attempt.result_artifact_id !== null &&
          findArtifactSql.get(attempt.result_artifact_id) === undefined
        ) {
          if (
            attempt.result_present === 1 &&
            attempt.result_bytes !== null &&
            attempt.result_sha256 !== null
          ) {
            insertArtifactSql.run({
              artifactId: attempt.result_artifact_id,
              attemptId: attempt.attempt_id,
              artifactKind: "result",
              totalBytes: attempt.result_bytes,
              sha256: attempt.result_sha256,
              expiresAt,
            });
          } else if (
            (attempt.result_present === 0 || attempt.result_present === null) &&
            attempt.result_artifact_byte_limit !== null
          ) {
            const publication = await inspectUnattachedResultPublication(
              stateRoot,
              attempt.result_artifact_id,
              attempt.result_artifact_byte_limit,
            );
            if (publication.valid && publication.result !== null) {
              insertArtifactSql.run({
                artifactId: attempt.result_artifact_id,
                attemptId: attempt.attempt_id,
                artifactKind: "result",
                totalBytes: publication.result.totalBytes,
                sha256: publication.result.sha256,
                expiresAt,
              });
            } else if (
              expiresAt <= now &&
              !(await removeUnattachedResultPublicationIfSafe(
                stateRoot,
                attempt.result_artifact_id,
              ))
            ) {
              failed += 1;
            }
          }
        }
      }

      const eligible = eligibleArtifactsSql.all(
        now,
      ) as unknown as CollectableArtifact[];
      let expired = 0;
      for (const artifact of eligible) {
        if (
          beginArtifactCollectionSql.run({
            artifactId: artifact.artifact_id,
            collectionStartedAt: now,
          }).changes !== 1
        ) {
          continue;
        }
        if (await finishArtifactCollection(artifact, now)) {
          expired += 1;
        } else {
          failed += 1;
        }
      }
      return { eligible: eligible.length, expired, failed };
    },
    catchUpEvents(limit, cursor) {
      const safeLimit = Math.min(limit, 200);
      if (!Number.isSafeInteger(safeLimit) || safeLimit <= 0) {
        throw invalidEventCursor("expected a positive page limit");
      }
      const now = nowIsoString(clock);
      try {
        database.exec("BEGIN IMMEDIATE");
        pruneQueueEvents(now, catchUpCountRetentionRequired);

        const sequenceRow = latestEventSequenceSql.get() as
          { readonly seq: unknown } | undefined;
        const latestSequence = sequenceRow?.seq ?? 0;
        if (
          !Number.isSafeInteger(latestSequence) ||
          (latestSequence as number) < 0
        ) {
          throw malformedDefinitionState(
            "event/sequence",
            "expected non-negative safe integer",
          );
        }

        const oldest = eventBoundsSql.get() as
          Pick<QueueEventRow, "event_id" | "created_at"> | undefined;
        const latestRetained = latestRetainedEventSql.get() as
          Pick<QueueEventRow, "event_id" | "created_at"> | undefined;
        const availableFromSequence =
          oldest?.event_id ?? (latestSequence as number) + 1;
        const availableThroughSequence =
          latestRetained?.event_id ?? (latestSequence as number);

        if (cursor !== undefined) {
          if (
            !Number.isSafeInteger(cursor.afterSequence) ||
            cursor.afterSequence < 0 ||
            Number.isNaN(Date.parse(cursor.positionAt)) ||
            new Date(cursor.positionAt).toISOString() !== cursor.positionAt
          ) {
            throw invalidEventCursor(
              "invalid sequence or UTC position instant",
            );
          }
          if (
            cursor.afterSequence > (latestSequence as number) ||
            (cursor.throughSequence !== undefined &&
              (!Number.isSafeInteger(cursor.throughSequence) ||
                cursor.throughSequence < cursor.afterSequence ||
                cursor.throughSequence > (latestSequence as number)))
          ) {
            throw invalidEventCursor(
              "sequence anchor is outside this Queue history",
            );
          }
          if (cursor.afterSequence < (latestSequence as number)) {
            const nextRetained = nextRetainedEventSql.get(
              cursor.afterSequence,
            ) as Pick<QueueEventRow, "event_id" | "created_at"> | undefined;
            if (
              nextRetained === undefined ||
              nextRetained.event_id !== cursor.afterSequence + 1
            ) {
              throw expiredEventCursor(
                cursor,
                availableFromSequence,
                availableThroughSequence,
                cursor.afterSequence + 1,
                (nextRetained?.event_id ?? (latestSequence as number) + 1) - 1,
                nextRetained?.created_at ?? now,
              );
            }
          }
        }

        const afterSequence =
          cursor?.afterSequence ?? availableFromSequence - 1;
        const throughSequence =
          cursor?.throughSequence ?? availableThroughSequence;
        const rows = catchUpEventsSql.all(
          afterSequence,
          throughSequence,
          safeLimit + 1,
        ) as unknown as QueueEventRow[];
        const hasMore = rows.length > safeLimit;
        if (hasMore) rows.pop();
        const events = rows.map((row) => durableQueueEvent(row));
        const lastEvent = events.at(-1);
        const nextAfterSequence = hasMore
          ? (lastEvent?.sequence ?? afterSequence)
          : throughSequence;
        const nextPositionAt =
          lastEvent?.createdAt ?? cursor?.positionAt ?? now;

        database.exec("COMMIT");
        catchUpCountRetentionRequired = false;
        return {
          events,
          availableFromSequence,
          availableThroughSequence,
          hasMore,
          nextCursor: {
            afterSequence: nextAfterSequence,
            positionAt: nextPositionAt,
            ...(hasMore ? { throughSequence } : {}),
          },
        };
      } catch (error) {
        rollback(database);
        if (isQueueDiagnosticError(error)) throw error;
        throw definitionMutationFailure(
          "QUEUE_EVENT_CATCH_UP_FAILED",
          "Could not read retained Queue events.",
          { databasePath },
          error,
          "Stop external SQLite writers, verify Queue storage health, then retry event catch-up.",
        );
      }
    },
    close() {
      database.close();
    },
  };

  return state;
}
