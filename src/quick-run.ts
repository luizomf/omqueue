import { fileURLToPath } from "node:url";
import { dirname, isAbsolute } from "node:path";
import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import type { DefinitionApplyDocument } from "./definition.js";
import type {
  DefinitionApplyResult,
  DefinitionEnableResult,
  DefinitionInspectResult,
  ScheduleApplyResult,
  ScheduleEnableResult,
} from "./definition-store.js";
import type { DefinitionReadinessPage } from "./definition-readiness.js";
import { DEFAULT_HOST_CONFIGURATION } from "./host-config.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueDefinitionInspect,
  requestQueueDefinitionList,
  requestQueueDefinitionReadiness,
  requestQueueScheduleApply,
  requestQueueScheduleEnable,
  requestQueueTrigger,
} from "./protocol.js";
import {
  QUICK_RUN_PACKAGE_MARKER,
  type QuickRunTriggerInput,
} from "./quick-run-launcher.js";
import {
  resolveWebScheduleTiming,
  type ScheduleTimingIntent,
} from "./web-schedule-editor.js";
import { parseScheduleApplyPayload } from "./schedule.js";
import type { DurableJob } from "./trigger.js";

const DISCOVERY_PAGE_LIMIT = 100;
const READINESS_FINDING_LIMIT = 100;
const QUICK_RUN_SCHEMA = {
  $schema: "https://json-schema.org/draft/2020-12/schema",
  type: "object",
  properties: {
    executable: { type: "string", minLength: 1 },
    argv: { type: "array", items: { type: "string" } },
    cwd: { type: "string", pattern: "^/" },
    stdin: { type: "string" },
  },
  required: ["executable", "argv", "cwd"],
  additionalProperties: false,
} as const;

export interface QuickRunIntent extends QuickRunTriggerInput {
  readonly interactionId: string;
  readonly label?: string;
  readonly concurrencyKey?: string;
  readonly timing?: ScheduleTimingIntent;
  readonly timeZone?: string;
  readonly latePolicy?: "skip" | "fire_once";
  readonly enable?: boolean;
}

interface QuickRunManagedEvidence {
  readonly provisioning: {
    readonly created: boolean;
    readonly reconciled: boolean;
    readonly enabled: boolean;
  };
  readonly definition: DefinitionInspectResult;
  readonly readiness: DefinitionReadinessPage;
}

export interface QuickRunResult extends QuickRunManagedEvidence {
  readonly interactionId: string;
  readonly outcome: "job_accepted";
  readonly job: DurableJob;
}

export interface QuickRunScheduleResult extends QuickRunManagedEvidence {
  readonly interactionId: string;
  readonly outcome:
    "schedule_applied" | "schedule_applied_and_enabled" | "partial_success";
  readonly schedule: ScheduleApplyResult;
  readonly enable?: ScheduleEnableResult;
  readonly enableDiagnostic?: QueueDiagnostic;
  readonly relativeConversion?: {
    readonly delay: string;
    readonly unit: "minutes" | "hours" | "days";
    readonly convertedAt: string;
    readonly rounding: "up_to_whole_minute";
  };
}

export type QuickRunSubmissionResult = QuickRunResult | QuickRunScheduleResult;

export interface QuickRunInteraction {
  readonly requestHash: string;
  readonly resolvedTiming?: ReturnType<typeof resolveWebScheduleTiming>;
  result?: QuickRunSubmissionResult;
  pending?: Promise<QuickRunSubmissionResult>;
  scheduleApply?: ScheduleApplyResult;
  scheduleApplyPending?: Promise<ScheduleApplyResult>;
  scheduleEnable?: ScheduleEnableResult;
  scheduleEnablePending?: Promise<ScheduleEnableResult>;
}

export class QuickRunInteractions {
  readonly #interactions = new Map<string, QuickRunInteraction>();

  constructor(
    private readonly maximum = 1_024,
    private readonly now: () => Date = () => new Date(),
  ) {}

  bind(intent: QuickRunIntent): QuickRunInteraction {
    const requestHash = hashUtf8(canonicalJson(intent));
    const existing = this.#interactions.get(intent.interactionId);
    if (existing !== undefined) {
      if (existing.requestHash !== requestHash) {
        throw new QueueDiagnosticError({
          code: "IDEMPOTENCY_CONFLICT",
          message:
            "Quick Run interaction identity is already bound to different work.",
          evidence: { interactionId: intent.interactionId },
          nextAction:
            "Retry the original unchanged Quick Run, or deliberately start a new interaction for changed or repeated work.",
        });
      }
      return existing;
    }
    if (this.#interactions.size >= this.maximum) {
      throw new QueueDiagnosticError({
        code: "WEB_QUICK_RUN_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Quick Run interaction.",
        evidence: { maximum: this.maximum },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another Quick Run.",
      });
    }
    const interaction: QuickRunInteraction = {
      requestHash,
      ...(intent.timing === undefined
        ? {}
        : {
            resolvedTiming: resolveWebScheduleTiming(intent.timing, this.now()),
          }),
    };
    this.#interactions.set(intent.interactionId, interaction);
    return interaction;
  }
}

function invalid(path: string, reason: string, nextAction: string): never {
  throw new QueueDiagnosticError({
    code: "WEB_QUICK_RUN_INTENT_INVALID",
    message: "Quick Run intent is invalid.",
    evidence: { path, reason },
    nextAction,
  });
}

export function parseQuickRunIntent(value: unknown): QuickRunIntent {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return invalid(
      "/",
      "expected one object",
      "Submit the Quick Run form again.",
    );
  }
  const record = value as Readonly<Record<string, unknown>>;
  const allowed = new Set([
    "interactionId",
    "executable",
    "argv",
    "cwd",
    "stdin",
    "label",
    "concurrencyKey",
    "timing",
    "timeZone",
    "latePolicy",
    "enable",
  ]);
  const unknown = Object.keys(record).find((field) => !allowed.has(field));
  if (unknown !== undefined) {
    return invalid(
      `/${unknown}`,
      "unsupported field",
      `Remove '${unknown}'; Quick Run does not accept environment, Secrets, .env, PTY, interactive input, binary input, or application-specific forwarding.`,
    );
  }
  if (
    typeof record.interactionId !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u.test(
      record.interactionId,
    )
  ) {
    return invalid(
      "/interactionId",
      "expected a browser interaction UUID",
      "Start a new Quick Run interaction and retry.",
    );
  }
  if (
    typeof record.executable !== "string" ||
    record.executable.length === 0 ||
    record.executable.includes("\0")
  ) {
    return invalid(
      "/executable",
      "expected a non-empty executable without null bytes",
      "Enter the target executable as one opaque value.",
    );
  }
  if (!Array.isArray(record.argv)) {
    return invalid(
      "/argv",
      "expected a literal argument vector",
      "Enter each literal argument in its own field.",
    );
  }
  for (const [index, argument] of record.argv.entries()) {
    if (typeof argument !== "string" || argument.includes("\0")) {
      return invalid(
        `/argv/${index}`,
        "expected a string without null bytes",
        "Correct that literal argument and retry.",
      );
    }
  }
  if (
    typeof record.cwd !== "string" ||
    !isAbsolute(record.cwd) ||
    record.cwd.includes("\0")
  ) {
    return invalid(
      "/cwd",
      "expected an absolute working directory",
      "Enter an absolute working directory path.",
    );
  }
  for (const field of ["stdin", "label", "concurrencyKey"] as const) {
    const item = record[field];
    if (item !== undefined && typeof item !== "string") {
      return invalid(
        `/${field}`,
        "expected a UTF-8 string when present",
        `Correct or omit '${field}'.`,
      );
    }
  }
  if (record.concurrencyKey === "") {
    return invalid(
      "/concurrencyKey",
      "Concurrency key must be non-empty when present",
      "Enter a fixed Concurrency key or omit it.",
    );
  }
  let timing: ScheduleTimingIntent | undefined;
  if (record.timing !== undefined) {
    if (
      typeof record.timing !== "object" ||
      record.timing === null ||
      Array.isArray(record.timing)
    ) {
      return invalid(
        "/timing",
        "expected one scheduling mode",
        "Choose exact, relative, or cron timing.",
      );
    }
    const parsed = record.timing as Readonly<Record<string, unknown>>;
    const mode = parsed.mode;
    const allowedTiming =
      mode === "at"
        ? ["mode", "at"]
        : mode === "relative"
          ? ["mode", "delay", "unit"]
          : mode === "cron"
            ? ["mode", "cron"]
            : [];
    const unknownTiming = Object.keys(parsed).find(
      (field) => !allowedTiming.includes(field),
    );
    if (
      allowedTiming.length === 0 ||
      unknownTiming !== undefined ||
      (mode === "at" && typeof parsed.at !== "string") ||
      (mode === "cron" && typeof parsed.cron !== "string") ||
      (mode === "relative" &&
        (typeof parsed.delay !== "string" ||
          !/^\d+(?:\.\d+)?$/u.test(parsed.delay) ||
          Number(parsed.delay) <= 0 ||
          !["minutes", "hours", "days"].includes(String(parsed.unit))))
    ) {
      return invalid(
        "/timing",
        "expected exact ISO, strict positive relative delay, or numeric five-field cron timing",
        "Correct the selected timing fields; finite repetition, natural language, seconds, names, and aliases are unavailable.",
      );
    }
    timing = parsed as unknown as ScheduleTimingIntent;
    if (
      typeof record.timeZone !== "string" ||
      (record.latePolicy !== "skip" && record.latePolicy !== "fire_once") ||
      typeof record.enable !== "boolean"
    ) {
      return invalid(
        "/timeZone",
        "scheduled Quick Run requires an explicit time zone, Late policy, and enable choice",
        "Choose an IANA time zone, Late policy, and whether to enable after durable apply.",
      );
    }
    parseScheduleApplyPayload({
      ...(record.label === undefined ? {} : { label: record.label }),
      definitionId: "quick-run-validation",
      triggerInput: {},
      timeZone: record.timeZone,
      latePolicy: record.latePolicy,
      ...(timing.mode === "at" ? { at: timing.at } : {}),
      ...(timing.mode === "cron" ? { cron: timing.cron } : {}),
      ...(timing.mode === "relative" ? { at: "2030-01-01T00:00:00.000Z" } : {}),
    });
  } else if (
    record.timeZone !== undefined ||
    record.latePolicy !== undefined ||
    record.enable !== undefined
  ) {
    return invalid(
      "/timing",
      "scheduling fields require a timing mode",
      "Choose Run now, exact, relative, or cron timing.",
    );
  }
  return {
    interactionId: record.interactionId,
    executable: record.executable,
    argv: record.argv as readonly string[],
    cwd: record.cwd,
    ...(record.stdin === undefined ? {} : { stdin: record.stdin as string }),
    ...(record.label === undefined ? {} : { label: record.label as string }),
    ...(record.concurrencyKey === undefined
      ? {}
      : { concurrencyKey: record.concurrencyKey as string }),
    ...(timing === undefined ? {} : { timing }),
    ...(record.timeZone === undefined
      ? {}
      : { timeZone: record.timeZone as string }),
    ...(record.latePolicy === undefined
      ? {}
      : { latePolicy: record.latePolicy as "skip" | "fire_once" }),
    ...(record.enable === undefined
      ? {}
      : { enable: record.enable as boolean }),
  };
}

export function quickRunDefinitionDocument(
  launcherUrl: URL = new URL("./quick-run-launcher.js", import.meta.url),
  concurrencyKey?: string,
): DefinitionApplyDocument {
  const launcherPath = fileURLToPath(launcherUrl);
  return {
    command: {
      executable: process.execPath,
      arguments: [launcherPath, QUICK_RUN_PACKAGE_MARKER],
      workingDirectory: dirname(launcherPath),
    },
    triggerInputSchema: QUICK_RUN_SCHEMA,
    resourceLimits: { ...DEFAULT_HOST_CONFIGURATION.resources },
    retryPolicy: { maxAttempts: 1 },
    ...(concurrencyKey === undefined ? {} : { concurrencyKey }),
  };
}

function isManaged(
  inspection: DefinitionInspectResult,
  concurrencyKey: string | undefined,
): boolean {
  return (
    inspection.status !== "archived" &&
    inspection.command.arguments.length === 2 &&
    inspection.command.arguments[1] === QUICK_RUN_PACKAGE_MARKER &&
    inspection.concurrencyKey === (concurrencyKey ?? null)
  );
}

async function discoverManaged(
  env: NodeJS.ProcessEnv,
  concurrencyKey: string | undefined,
): Promise<DefinitionInspectResult[]> {
  const matches: DefinitionInspectResult[] = [];
  let cursor: string | undefined;
  do {
    const page = await requestQueueDefinitionList(
      env,
      DISCOVERY_PAGE_LIMIT,
      cursor,
    );
    const inspections = await Promise.all(
      page.definitions.map(({ definitionId }) =>
        requestQueueDefinitionInspect(env, definitionId),
      ),
    );
    matches.push(
      ...inspections.filter((inspection) =>
        isManaged(inspection, concurrencyKey),
      ),
    );
    cursor = page.nextCursor;
  } while (cursor !== undefined);
  return matches;
}

function soleManaged(
  matches: readonly DefinitionInspectResult[],
): DefinitionInspectResult {
  if (matches.length === 1) return matches[0] as DefinitionInspectResult;
  const identities = matches.map(({ definitionId }) => definitionId).join(", ");
  throw new QueueDiagnosticError({
    code: "QUICK_RUN_MANAGED_DEFINITION_AMBIGUOUS",
    message:
      "Quick Run found multiple active managed Definitions for the same Concurrency key.",
    evidence: {
      candidateCount: matches.length,
      candidateDefinitionIds: identities,
    },
    nextAction: `Inspect candidates ${identities}; archive all but one, or revise all but one to remove the reserved '${QUICK_RUN_PACKAGE_MARKER}' marker, then retry. OMQueue will not merge or delete them automatically.`,
  });
}

function currentPayload(
  inspection: DefinitionInspectResult,
): DefinitionApplyDocument {
  return {
    command: inspection.command,
    triggerInputSchema: inspection.triggerInputSchema,
    resourceLimits: inspection.resourceLimits,
    retryPolicy: inspection.retryPolicy,
    ...(inspection.executionTimeoutMs === null
      ? {}
      : { executionTimeoutMs: inspection.executionTimeoutMs }),
    ...(inspection.concurrencyKey === null
      ? {}
      : { concurrencyKey: inspection.concurrencyKey }),
  };
}

export interface QuickRunSubmissionOptions {
  /** Narrow deterministic seam for concurrent first-provisioning tests. */
  readonly afterDiscovery?: (
    matches: readonly DefinitionInspectResult[],
  ) => Promise<void>;
  /** Narrow deterministic seam for a late competitor after identity selection. */
  readonly afterSelection?: (
    definition: DefinitionInspectResult,
  ) => Promise<void>;
  /** Narrow deterministic seam for apply-success/enable-failure tests. */
  readonly afterScheduleApply?: (
    schedule: ScheduleApplyResult,
  ) => Promise<void>;
}

interface QuickRunProgress {
  phase: string;
  readonly interactionId: string;
  definitionId?: string;
  definitionRevision?: number;
  scheduleId?: string;
  scheduleRevision?: number;
}

async function prepareQuickRunDefinition(
  env: NodeJS.ProcessEnv,
  intent: QuickRunIntent,
  progress: QuickRunProgress,
  launcherUrl?: URL,
  options: QuickRunSubmissionOptions = {},
): Promise<QuickRunManagedEvidence> {
  const desired = quickRunDefinitionDocument(
    launcherUrl,
    intent.concurrencyKey,
  );
  let matches = await discoverManaged(env, intent.concurrencyKey);
  await options.afterDiscovery?.(matches);
  let created = false;
  if (matches.length === 0) {
    progress.phase = "definition_apply";
    const creation: DefinitionApplyResult = await requestQueueDefinitionApply(
      env,
      desired,
    );
    created = creation.created;
    progress.definitionId = creation.definitionId;
    progress.definitionRevision = creation.revision;
    progress.phase = "definition_discovery";
    matches = await discoverManaged(env, intent.concurrencyKey);
  }
  let definition = soleManaged(matches);
  progress.definitionId = definition.definitionId;
  progress.definitionRevision = definition.currentRevision;
  await options.afterSelection?.(definition);
  let reconciled = false;
  if (canonicalJson(currentPayload(definition)) !== canonicalJson(desired)) {
    progress.phase = "definition_reconcile";
    const applied = await requestQueueDefinitionApply(env, {
      ...desired,
      definitionId: definition.definitionId,
      baseRevision: definition.currentRevision,
    });
    reconciled = true;
    progress.definitionRevision = applied.revision;
    progress.phase = "definition_inspect";
    definition = await requestQueueDefinitionInspect(
      env,
      definition.definitionId,
    );
  }
  progress.phase = "definition_readiness";
  const readiness = await requestQueueDefinitionReadiness(
    env,
    definition.definitionId,
    definition.currentRevision,
    READINESS_FINDING_LIMIT,
  );
  if (!readiness.ready) {
    throw new QueueDiagnosticError({
      code: "DEFINITION_NOT_READY",
      message: "Managed Quick Run Definition is not ready on this host.",
      evidence: {
        operation: "quick run",
        definitionId: readiness.definitionId,
        revision: readiness.revision,
        currentRevision: readiness.currentRevision,
        status: readiness.status,
        findingCount: readiness.summary.reduce(
          (count, finding) => count + finding.count,
          0,
        ),
      },
      nextAction:
        "Correct the reported readiness findings, then retry the same unchanged Quick Run interaction.",
      readiness,
    });
  }
  let enable: DefinitionEnableResult | undefined;
  if (definition.status === "disabled") {
    progress.phase = "definition_enable";
    enable = await requestQueueDefinitionEnable(env, definition.definitionId);
    progress.phase = "definition_inspect";
    definition = await requestQueueDefinitionInspect(
      env,
      definition.definitionId,
    );
  }
  return {
    provisioning: {
      created,
      reconciled,
      enabled: enable?.changed ?? false,
    },
    definition,
    readiness,
  };
}

export function quickRunInput(intent: QuickRunIntent): QuickRunTriggerInput {
  return {
    executable: intent.executable,
    argv: intent.argv,
    cwd: intent.cwd,
    ...(intent.stdin === undefined ? {} : { stdin: intent.stdin }),
  };
}

const DETERMINISTIC_SCHEDULE_ENABLE_REJECTIONS = new Set([
  "SCHEDULE_NOT_FOUND",
  "SCHEDULE_COMPLETED",
  "SCHEDULE_ARCHIVED",
  "SCHEDULE_DEFINITION_NOT_FOUND",
  "SCHEDULE_DEFINITION_NOT_ENABLED",
  "SCHEDULE_TRIGGER_INPUT_TOO_LARGE",
  "SCHEDULE_TRIGGER_INPUT_INVALID",
  "SCHEDULE_STATE_MUTATION_FAILED",
]);

export async function submitQuickRunSubmission(
  env: NodeJS.ProcessEnv,
  intent: QuickRunIntent,
  launcherUrl?: URL,
  options: QuickRunSubmissionOptions = {},
  interaction?: QuickRunInteraction,
): Promise<QuickRunSubmissionResult> {
  const progress: QuickRunProgress = {
    phase: "definition_discovery",
    interactionId: intent.interactionId,
  };
  try {
    return await performQuickRunSubmission(
      env,
      intent,
      progress,
      launcherUrl,
      options,
      interaction,
    );
  } catch (error) {
    if (!isQueueDiagnosticError(error)) throw error;
    // Add bounded progress without replacing authoritative Queue evidence.
    // Never include command input or environment in this context.
    throw new QueueDiagnosticError(
      {
        ...error.diagnostic,
        evidence: { ...progress, ...error.diagnostic.evidence },
      },
      { cause: error },
    );
  }
}

async function performQuickRunSubmission(
  env: NodeJS.ProcessEnv,
  intent: QuickRunIntent,
  progress: QuickRunProgress,
  launcherUrl?: URL,
  options: QuickRunSubmissionOptions = {},
  interaction?: QuickRunInteraction,
): Promise<QuickRunSubmissionResult> {
  const managed = await prepareQuickRunDefinition(
    env,
    intent,
    progress,
    launcherUrl,
    options,
  );
  if (intent.timing !== undefined) {
    const resolvedTiming =
      interaction?.resolvedTiming ??
      resolveWebScheduleTiming(intent.timing, new Date());
    const document = parseScheduleApplyPayload({
      ...(intent.label === undefined ? {} : { label: intent.label }),
      definitionId: managed.definition.definitionId,
      triggerInput: quickRunInput(intent),
      timeZone: intent.timeZone,
      ...(resolvedTiming.at === undefined ? {} : { at: resolvedTiming.at }),
      ...(resolvedTiming.cron === undefined
        ? {}
        : { cron: resolvedTiming.cron }),
      latePolicy: intent.latePolicy,
    });
    let schedule: ScheduleApplyResult;
    progress.phase = "schedule_apply";
    if (interaction?.scheduleApply !== undefined) {
      schedule = interaction.scheduleApply;
    } else {
      const pending = requestQueueScheduleApply(env, document);
      if (interaction !== undefined) interaction.scheduleApplyPending = pending;
      try {
        schedule = await pending;
        if (interaction !== undefined) interaction.scheduleApply = schedule;
      } finally {
        if (interaction !== undefined) delete interaction.scheduleApplyPending;
      }
    }
    progress.scheduleId = schedule.scheduleId;
    progress.scheduleRevision = schedule.revision;
    await options.afterScheduleApply?.(schedule);
    if (intent.enable !== true) {
      return {
        interactionId: intent.interactionId,
        outcome: "schedule_applied",
        ...managed,
        schedule,
        ...(resolvedTiming.relativeConversion === undefined
          ? {}
          : { relativeConversion: resolvedTiming.relativeConversion }),
      };
    }
    progress.phase = "schedule_enable";
    try {
      let enable = interaction?.scheduleEnable;
      if (enable === undefined) {
        const pending = requestQueueScheduleEnable(env, schedule.scheduleId);
        if (interaction !== undefined)
          interaction.scheduleEnablePending = pending;
        try {
          enable = await pending;
          if (interaction !== undefined) interaction.scheduleEnable = enable;
        } finally {
          if (interaction !== undefined)
            delete interaction.scheduleEnablePending;
        }
      }
      return {
        interactionId: intent.interactionId,
        outcome: "schedule_applied_and_enabled",
        ...managed,
        schedule,
        enable,
        ...(resolvedTiming.relativeConversion === undefined
          ? {}
          : { relativeConversion: resolvedTiming.relativeConversion }),
      };
    } catch (error) {
      if (
        !isQueueDiagnosticError(error) ||
        !DETERMINISTIC_SCHEDULE_ENABLE_REJECTIONS.has(error.diagnostic.code)
      ) {
        throw error;
      }
      return {
        interactionId: intent.interactionId,
        outcome: "partial_success",
        ...managed,
        schedule,
        enableDiagnostic: error.diagnostic,
        ...(resolvedTiming.relativeConversion === undefined
          ? {}
          : { relativeConversion: resolvedTiming.relativeConversion }),
      };
    }
  }
  progress.phase = "trigger";
  const job = await requestQueueTrigger(
    env,
    managed.definition.definitionId,
    intent.interactionId,
    quickRunInput(intent),
    undefined,
    undefined,
    intent.label,
  );
  return {
    interactionId: intent.interactionId,
    outcome: "job_accepted",
    ...managed,
    job,
  };
}

export async function submitQuickRun(
  env: NodeJS.ProcessEnv,
  intent: QuickRunIntent,
  launcherUrl?: URL,
  options: QuickRunSubmissionOptions = {},
): Promise<QuickRunResult> {
  const {
    timing: _timing,
    timeZone: _timeZone,
    latePolicy: _latePolicy,
    enable: _enable,
    ...immediateIntent
  } = intent;
  const result = await submitQuickRunSubmission(
    env,
    immediateIntent,
    launcherUrl,
    options,
  );
  if (result.outcome !== "job_accepted") {
    throw new Error("Immediate Quick Run unexpectedly produced a Schedule.");
  }
  return result;
}
