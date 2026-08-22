import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import { QueueDiagnosticError } from "./diagnostic.js";
import type {
  ScheduleApplyResult,
  ScheduleEnableResult,
} from "./definition-store.js";
import {
  parseScheduleApplyPayload,
  type ParsedScheduleApplyDocument,
} from "./schedule.js";
import { parseTriggerInputDocument } from "./trigger.js";

const INTERACTION_ID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u;
const DELAY_PATTERN = /^\d+(?:\.\d+)?$/u;
const DELAY_UNIT_MILLISECONDS = {
  minutes: 60_000,
  hours: 3_600_000,
  days: 86_400_000,
} as const;

export type ScheduleTimingIntent =
  | { readonly mode: "at"; readonly at: string }
  | {
      readonly mode: "relative";
      readonly delay: string;
      readonly unit: keyof typeof DELAY_UNIT_MILLISECONDS;
    }
  | { readonly mode: "cron"; readonly cron: string };

export interface WebScheduleApplyIntent {
  readonly interactionId: string;
  readonly enable: boolean;
  readonly schedule: {
    readonly scheduleId?: string;
    readonly baseRevision?: number;
    readonly label?: string;
    readonly definitionId: string;
    readonly inputDocument: string;
    readonly timeZone: string;
    readonly latePolicy: "skip" | "fire_once";
    readonly timing: ScheduleTimingIntent;
  };
}

export interface WebScheduleInteraction {
  readonly requestHash: string;
  readonly document: ParsedScheduleApplyDocument;
  readonly enable: boolean;
  readonly relativeConversion?: {
    readonly delay: string;
    readonly unit: keyof typeof DELAY_UNIT_MILLISECONDS;
    readonly convertedAt: string;
    readonly rounding: "up_to_whole_minute";
  };
  apply?: ScheduleApplyResult;
  applyPending?: Promise<ScheduleApplyResult>;
  enableResult?: ScheduleEnableResult;
  enablePending?: Promise<ScheduleEnableResult>;
}

function invalid(path: string, reason: string, nextAction: string): never {
  throw new QueueDiagnosticError({
    code: "WEB_SCHEDULE_APPLY_INTENT_INVALID",
    message: "Schedule editor intent is invalid.",
    evidence: { path, reason },
    nextAction,
  });
}

function record(
  value: unknown,
  path: string,
): Readonly<Record<string, unknown>> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return invalid(
      path,
      "expected an object",
      "Submit the guided Schedule editor fields again.",
    );
  }
  return value as Readonly<Record<string, unknown>>;
}

function closedShape(
  value: Readonly<Record<string, unknown>>,
  allowed: readonly string[],
  path: string,
): void {
  const unknown = Object.keys(value).find((field) => !allowed.includes(field));
  if (unknown !== undefined) {
    invalid(
      `${path}/${unknown}`,
      "unknown field",
      `Remove '${unknown}' and submit the guided Schedule editor again.`,
    );
  }
}

export function parseWebScheduleApplyIntent(
  value: unknown,
): WebScheduleApplyIntent {
  const outer = record(value, "/");
  closedShape(outer, ["interactionId", "enable", "schedule"], "");
  if (
    typeof outer.interactionId !== "string" ||
    !INTERACTION_ID_PATTERN.test(outer.interactionId)
  ) {
    invalid(
      "/interactionId",
      "expected a browser interaction UUID",
      "Start a new Schedule editor interaction and retry.",
    );
  }
  if (typeof outer.enable !== "boolean") {
    invalid(
      "/enable",
      "expected a boolean",
      "Choose explicitly whether to enable only after apply succeeds.",
    );
  }
  const schedule = record(outer.schedule, "/schedule");
  closedShape(
    schedule,
    [
      "scheduleId",
      "baseRevision",
      "label",
      "definitionId",
      "inputDocument",
      "timeZone",
      "latePolicy",
      "timing",
    ],
    "/schedule",
  );
  if (
    (schedule.scheduleId !== undefined &&
      (typeof schedule.scheduleId !== "string" ||
        schedule.scheduleId.length === 0)) ||
    (schedule.baseRevision !== undefined &&
      (!Number.isSafeInteger(schedule.baseRevision) ||
        (schedule.baseRevision as number) < 1)) ||
    (schedule.label !== undefined && typeof schedule.label !== "string") ||
    typeof schedule.definitionId !== "string" ||
    schedule.definitionId.length === 0 ||
    typeof schedule.inputDocument !== "string" ||
    typeof schedule.timeZone !== "string" ||
    (schedule.latePolicy !== "skip" && schedule.latePolicy !== "fire_once")
  ) {
    invalid(
      "/schedule",
      "one or more fields have invalid types",
      "Correct the highlighted Schedule fields and retry without changing the interaction identity.",
    );
  }
  const timing = record(schedule.timing, "/schedule/timing");
  if (timing.mode === "at") {
    closedShape(timing, ["mode", "at"], "/schedule/timing");
    if (typeof timing.at !== "string")
      invalid(
        "/schedule/timing/at",
        "expected an exact instant",
        "Enter an ISO 8601 instant with an explicit offset.",
      );
  } else if (timing.mode === "cron") {
    closedShape(timing, ["mode", "cron"], "/schedule/timing");
    if (typeof timing.cron !== "string")
      invalid(
        "/schedule/timing/cron",
        "expected a cron rule",
        "Enter five numeric cron fields.",
      );
  } else if (timing.mode === "relative") {
    closedShape(timing, ["mode", "delay", "unit"], "/schedule/timing");
    if (
      typeof timing.delay !== "string" ||
      !DELAY_PATTERN.test(timing.delay) ||
      Number(timing.delay) <= 0 ||
      !(
        typeof timing.unit === "string" &&
        Object.hasOwn(DELAY_UNIT_MILLISECONDS, timing.unit)
      )
    ) {
      invalid(
        "/schedule/timing/delay",
        "expected a positive decimal delay and supported unit",
        "Enter a positive number and choose minutes, hours, or days; natural-language dates are not accepted.",
      );
    }
  } else {
    invalid(
      "/schedule/timing/mode",
      "unsupported timing mode",
      "Choose exact one-time, relative delay, or numeric cron timing.",
    );
  }
  return {
    interactionId: outer.interactionId,
    enable: outer.enable,
    schedule: {
      ...(schedule.scheduleId === undefined
        ? {}
        : { scheduleId: schedule.scheduleId as string }),
      ...(schedule.baseRevision === undefined
        ? {}
        : { baseRevision: schedule.baseRevision as number }),
      ...(schedule.label === undefined
        ? {}
        : { label: schedule.label as string }),
      definitionId: schedule.definitionId,
      inputDocument: schedule.inputDocument,
      timeZone: schedule.timeZone,
      latePolicy: schedule.latePolicy,
      timing: timing as unknown as ScheduleTimingIntent,
    },
  };
}

export function resolveWebScheduleTiming(
  timing: ScheduleTimingIntent,
  now: Date,
): {
  readonly at?: string;
  readonly cron?: string;
  readonly relativeConversion?: NonNullable<
    WebScheduleInteraction["relativeConversion"]
  >;
} {
  let at: string | undefined;
  let relativeConversion: WebScheduleInteraction["relativeConversion"];
  if (timing.mode === "at") at = timing.at;
  if (timing.mode === "relative") {
    const milliseconds =
      Number(timing.delay) * DELAY_UNIT_MILLISECONDS[timing.unit];
    const target = now.getTime() + milliseconds;
    if (!Number.isFinite(target) || target > 8_640_000_000_000_000) {
      invalid(
        "/schedule/timing/delay",
        "delay is outside the supported date range",
        "Use a smaller positive relative delay.",
      );
    }
    const nextWholeMinute =
      Math.floor(now.getTime() / 60_000) * 60_000 + 60_000;
    at = new Date(
      Math.max(Math.ceil(target / 60_000) * 60_000, nextWholeMinute),
    ).toISOString();
    relativeConversion = {
      delay: timing.delay,
      unit: timing.unit,
      convertedAt: at,
      rounding: "up_to_whole_minute",
    };
  }
  return {
    ...(at === undefined ? {} : { at }),
    ...(timing.mode === "cron" ? { cron: timing.cron } : {}),
    ...(relativeConversion === undefined ? {} : { relativeConversion }),
  };
}

function resolveIntent(
  intent: WebScheduleApplyIntent,
  now: Date,
): Pick<WebScheduleInteraction, "document" | "relativeConversion"> {
  const resolvedTiming = resolveWebScheduleTiming(intent.schedule.timing, now);
  const triggerInput = parseTriggerInputDocument(intent.schedule.inputDocument);
  const document = parseScheduleApplyPayload({
    ...(intent.schedule.scheduleId === undefined
      ? {}
      : { scheduleId: intent.schedule.scheduleId }),
    ...(intent.schedule.baseRevision === undefined
      ? {}
      : { baseRevision: intent.schedule.baseRevision }),
    ...(intent.schedule.label === undefined
      ? {}
      : { label: intent.schedule.label }),
    definitionId: intent.schedule.definitionId,
    triggerInput,
    timeZone: intent.schedule.timeZone,
    ...(resolvedTiming.at === undefined ? {} : { at: resolvedTiming.at }),
    ...(resolvedTiming.cron === undefined ? {} : { cron: resolvedTiming.cron }),
    latePolicy: intent.schedule.latePolicy,
  });
  return {
    document,
    ...(resolvedTiming.relativeConversion === undefined
      ? {}
      : { relativeConversion: resolvedTiming.relativeConversion }),
  };
}

export class WebScheduleInteractions {
  readonly #interactions = new Map<string, WebScheduleInteraction>();

  constructor(
    private readonly maximum: number,
    private readonly now: () => Date = () => new Date(),
  ) {}

  bind(intent: WebScheduleApplyIntent): WebScheduleInteraction {
    const requestHash = hashUtf8(canonicalJson(intent));
    const existing = this.#interactions.get(intent.interactionId);
    if (existing !== undefined) {
      if (existing.requestHash !== requestHash) {
        throw new QueueDiagnosticError({
          code: "WEB_SCHEDULE_APPLY_INTENT_CONFLICT",
          message:
            "Schedule editor interaction is already bound to different content or enablement intent.",
          evidence: { interactionId: intent.interactionId },
          nextAction:
            "Retry the original unchanged Schedule request, or deliberately start a new editor interaction for changed content.",
        });
      }
      return existing;
    }
    if (this.#interactions.size >= this.maximum) {
      throw new QueueDiagnosticError({
        code: "WEB_SCHEDULE_APPLY_INTENT_LIMIT_REACHED",
        message:
          "This attached console cannot retain another Schedule editor interaction.",
        evidence: { maximum: this.maximum },
        nextAction:
          "Finish current work, then restart 'omqueue web' before starting another Schedule edit.",
      });
    }
    const resolved = resolveIntent(intent, this.now());
    const interaction: WebScheduleInteraction = {
      requestHash,
      document: resolved.document,
      enable: intent.enable,
      ...(resolved.relativeConversion === undefined
        ? {}
        : { relativeConversion: resolved.relativeConversion }),
    };
    this.#interactions.set(intent.interactionId, interaction);
    return interaction;
  }
}
