import { createHash } from "node:crypto";
import { TextDecoder } from "node:util";
import { canonicalJson } from "./canonical-json.js";
import { QueueDiagnosticError } from "./diagnostic.js";

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const OFFSET_DATE_TIME =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:\d{2})$/u;

export type LatePolicy = "skip" | "fire_once";

export interface ScheduleApplyDocument {
  readonly scheduleId?: string;
  readonly baseRevision?: number;
  readonly label?: string;
  readonly definitionId: string;
  readonly triggerInput: unknown;
  readonly timeZone: string;
  readonly at?: string;
  readonly cron?: string;
  readonly latePolicy?: LatePolicy;
}

export interface ScheduleApplyPayload {
  readonly label?: string;
  readonly definitionId: string;
  readonly triggerInput: unknown;
  readonly timeZone: string;
  readonly at?: string;
  readonly cron?: string;
  readonly latePolicy: LatePolicy;
}

export interface ParsedScheduleApplyDocument extends ScheduleApplyPayload {
  readonly scheduleId?: string;
  readonly baseRevision?: number;
}

function invalid(
  path: string,
  reason: string,
  nextAction: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "SCHEDULE_APPLY_INVALID",
    message: "Schedule apply document is invalid.",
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
  try {
    text = typeof input === "string" ? input : utf8Decoder.decode(input);
    const parsed = JSON.parse(text) as unknown;
    assertUniqueObjectFields(text);
    return parsed;
  } catch (error) {
    if (error instanceof QueueDiagnosticError) throw error;
    throw invalid(
      "/",
      "document is not valid UTF-8 JSON",
      "Send one UTF-8 JSON Schedule apply document.",
    );
  }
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

function scheduleLabel(value: unknown): string {
  if (typeof value !== "string") {
    throw invalid(
      "/label",
      "expected a string when present",
      "Set '/label' to a nonblank Unicode string, or omit it.",
    );
  }
  if (!value.isWellFormed()) {
    throw invalid(
      "/label",
      "string contains an unpaired surrogate code unit",
      "Replace malformed Unicode in '/label', then apply the document again.",
    );
  }
  if (value.includes("\0")) {
    throw invalid(
      "/label",
      "string contains a null byte",
      "Remove the null byte from '/label', then apply the document again.",
    );
  }
  if (/^[\p{White_Space}\uFEFF]*$/u.test(value)) {
    throw invalid(
      "/label",
      "expected a nonblank string",
      "Set '/label' to text containing a non-whitespace character, or omit it.",
    );
  }
  const utf8Bytes = Buffer.byteLength(value, "utf8");
  if (utf8Bytes > 256) {
    throw invalid(
      "/label",
      `UTF-8 representation is ${utf8Bytes} bytes; maximum is 256`,
      "Shorten '/label' to at most 256 UTF-8 bytes, then apply the document again.",
    );
  }
  return value;
}

function positiveSafeInteger(value: unknown, path: string): number {
  if (!Number.isSafeInteger(value) || (value as number) <= 0) {
    throw invalid(
      path,
      "expected a positive safe integer",
      `Set '${path}' to a positive safe integer.`,
    );
  }
  return value as number;
}

export function canonicalizeTimeZone(value: unknown): string {
  const timeZone = nonEmptyString(value, "/timeZone");
  try {
    const canonical = new Intl.DateTimeFormat("en-US", {
      timeZone,
    }).resolvedOptions().timeZone;
    if (/^[+-]/u.test(canonical)) throw new RangeError("offset time zone");
    return canonical;
  } catch {
    throw invalid(
      "/timeZone",
      "time zone is not recognized by the runtime IANA data",
      "Set '/timeZone' to a recognized IANA time-zone identity, such as 'America/Sao_Paulo' or 'UTC'.",
    );
  }
}

export function canonicalizeScheduleInstant(value: unknown): string {
  const at = nonEmptyString(value, "/at");
  if (!OFFSET_DATE_TIME.test(at)) {
    throw invalid(
      "/at",
      "expected an ISO 8601 date-time with an explicit UTC offset",
      "Set '/at' to an ISO 8601 date-time ending in 'Z' or an explicit '+HH:MM' or '-HH:MM' offset.",
    );
  }
  const components =
    /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.\d{1,9})?)?(Z|[+-](\d{2}):(\d{2}))$/u.exec(
      at,
    );
  const year = Number(components?.[1]);
  const month = Number(components?.[2]);
  const day = Number(components?.[3]);
  const hour = Number(components?.[4]);
  const minute = Number(components?.[5]);
  const second = components?.[6] === undefined ? 0 : Number(components[6]);
  const offsetHour = components?.[8] === undefined ? 0 : Number(components[8]);
  const offsetMinute =
    components?.[9] === undefined ? 0 : Number(components[9]);
  const leapYear = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const daysInMonth = [
    31,
    leapYear ? 29 : 28,
    31,
    30,
    31,
    30,
    31,
    31,
    30,
    31,
    30,
    31,
  ][month - 1];
  const componentsValid =
    components !== null &&
    month >= 1 &&
    month <= 12 &&
    day >= 1 &&
    daysInMonth !== undefined &&
    day <= daysInMonth &&
    hour <= 23 &&
    minute <= 59 &&
    second <= 59 &&
    offsetHour <= 23 &&
    offsetMinute <= 59;
  const milliseconds = componentsValid ? Date.parse(at) : Number.NaN;
  if (!Number.isFinite(milliseconds)) {
    throw invalid(
      "/at",
      "date-time is not a valid instant",
      "Correct '/at' to a real ISO 8601 date-time with an explicit UTC offset.",
    );
  }
  const fraction = /\.(\d+)(?:Z|[+-]\d{2}:\d{2})$/u.exec(at)?.[1];
  if (second !== 0 || (fraction !== undefined && !/^0+$/u.test(fraction))) {
    throw invalid(
      "/at",
      "one-time Schedule instant is not aligned to a whole minute",
      "Set '/at' seconds and fractional seconds to zero, then apply the Schedule again.",
    );
  }
  return new Date(milliseconds).toISOString();
}

interface CronField {
  readonly name: string;
  readonly minimum: number;
  readonly maximum: number;
  readonly sunday: boolean;
  readonly calendarDay: boolean;
}

const CRON_FIELDS: readonly CronField[] = [
  {
    name: "minute",
    minimum: 0,
    maximum: 59,
    sunday: false,
    calendarDay: false,
  },
  {
    name: "hour",
    minimum: 0,
    maximum: 23,
    sunday: false,
    calendarDay: false,
  },
  {
    name: "day of month",
    minimum: 1,
    maximum: 31,
    sunday: false,
    calendarDay: true,
  },
  {
    name: "month",
    minimum: 1,
    maximum: 12,
    sunday: false,
    calendarDay: false,
  },
  {
    name: "day of week",
    minimum: 0,
    maximum: 7,
    sunday: true,
    calendarDay: true,
  },
];

function cronNumber(text: string, field: CronField, path: string): number {
  if (!/^\d+$/u.test(text)) {
    throw invalid(
      path,
      `${field.name} contains a non-numeric value`,
      `Use only numeric values from ${field.minimum} through ${field.maximum} in the ${field.name} field.`,
    );
  }
  const value = Number(text);
  if (
    !Number.isSafeInteger(value) ||
    value < field.minimum ||
    value > field.maximum
  ) {
    throw invalid(
      path,
      `${field.name} value is outside ${field.minimum}..${field.maximum}`,
      `Keep every ${field.name} value between ${field.minimum} and ${field.maximum}.`,
    );
  }
  return value;
}

function canonicalizeCronField(
  source: string,
  field: CronField,
  fieldIndex: number,
): string {
  const path = `/cron/${fieldIndex}`;
  if (source.length === 0) {
    throw invalid(
      path,
      `${field.name} field is empty`,
      "Use exactly five non-empty cron fields separated by whitespace.",
    );
  }

  const selected = new Set<number>();
  let leadingWildcardStep: number | undefined;
  for (const [itemIndex, item] of source.split(",").entries()) {
    if (item.length === 0) {
      throw invalid(
        path,
        `${field.name} list contains an empty item`,
        `Remove the empty item from the ${field.name} list.`,
      );
    }
    const stepParts = item.split("/");
    if (stepParts.length > 2) {
      throw invalid(
        path,
        `${field.name} item contains more than one step separator`,
        `Use one optional '/step' suffix in each ${field.name} item.`,
      );
    }
    const base = stepParts[0] as string;
    const step =
      stepParts.length === 1
        ? 1
        : cronNumber(stepParts[1] as string, { ...field, minimum: 1 }, path);
    if (itemIndex === 0 && base === "*") leadingWildcardStep = step;
    if (stepParts.length === 2 && base !== "*" && !base.includes("-")) {
      throw invalid(
        path,
        `${field.name} step requires a wildcard or range`,
        `Apply the step to '*' or a numeric range in the ${field.name} field.`,
      );
    }

    let start: number;
    let end: number;
    if (base === "*") {
      start = field.minimum;
      end = field.maximum;
    } else {
      const rangeParts = base.split("-");
      if (rangeParts.length === 1) {
        start = cronNumber(rangeParts[0] as string, field, path);
        end = start;
      } else if (rangeParts.length === 2) {
        start = cronNumber(rangeParts[0] as string, field, path);
        end = cronNumber(rangeParts[1] as string, field, path);
        if (start > end) {
          throw invalid(
            path,
            `${field.name} range descends from ${start} to ${end}`,
            `Set the ${field.name} range start no greater than its end.`,
          );
        }
      } else {
        throw invalid(
          path,
          `${field.name} item contains more than one range separator`,
          `Use one optional numeric range in each ${field.name} item.`,
        );
      }
    }

    for (let value = start; value <= end; value += step) {
      selected.add(field.sunday && value === 7 ? 0 : value);
    }
  }

  const canonicalMaximum = field.sunday ? 6 : field.maximum;
  const sorted = [...selected].sort((left, right) => left - right);
  const allValues = canonicalMaximum - field.minimum + 1;
  if (!field.calendarDay && selected.size === allValues) return "*";

  // Traditional cron OR semantics distinguish a calendar-day field that
  // starts with '*' from one that merely selects the same numeric values.
  // Keep that marker while still canonicalizing equivalent selected sets.
  if (field.calendarDay && leadingWildcardStep !== undefined) {
    const wildcardValues = new Set<number>();
    for (
      let value = field.minimum;
      value <= field.maximum;
      value += leadingWildcardStep
    ) {
      wildcardValues.add(field.sunday && value === 7 ? 0 : value);
    }
    const prefix = leadingWildcardStep === 1 ? "*" : `*/${leadingWildcardStep}`;
    const extras = sorted.filter((value) => !wildcardValues.has(value));
    return extras.length === 0 ? prefix : `${prefix},${extras.join(",")}`;
  }

  return sorted.join(",");
}

export function canonicalizeCron(value: unknown): string {
  const cron = nonEmptyString(value, "/cron");
  const fields = cron.trim().split(/\s+/u);
  if (fields.length !== CRON_FIELDS.length) {
    throw invalid(
      "/cron",
      `expected exactly five fields but received ${fields.length}`,
      "Use five numeric minute-resolution fields: minute hour day-of-month month day-of-week.",
    );
  }
  return fields
    .map((field, index) =>
      canonicalizeCronField(field, CRON_FIELDS[index] as CronField, index),
    )
    .join(" ");
}

export interface ScheduleCalendarMinute {
  readonly localMinute: string;
  readonly year: number;
  readonly month: number;
  readonly dayOfMonth: number;
  readonly hour: number;
  readonly minute: number;
  readonly dayOfWeek: number;
}

const calendarMinuteFormatters = new Map<string, Intl.DateTimeFormat>();

function calendarMinuteFormatter(timeZone: string): Intl.DateTimeFormat {
  const existing = calendarMinuteFormatters.get(timeZone);
  if (existing !== undefined) return existing;
  const formatter = new Intl.DateTimeFormat("en-CA-u-ca-iso8601-nu-latn", {
    timeZone,
    calendar: "iso8601",
    numberingSystem: "latn",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  });
  calendarMinuteFormatters.set(timeZone, formatter);
  return formatter;
}

export function scheduleCalendarMinuteAt(
  instant: Date | number,
  timeZone: string,
): ScheduleCalendarMinute {
  const parts = new Map(
    calendarMinuteFormatter(timeZone)
      .formatToParts(instant)
      .map((part) => [part.type, part.value]),
  );
  const year = Number(parts.get("year"));
  const month = Number(parts.get("month"));
  const dayOfMonth = Number(parts.get("day"));
  const hour = Number(parts.get("hour"));
  const minute = Number(parts.get("minute"));
  if (
    !Number.isSafeInteger(year) ||
    !Number.isSafeInteger(month) ||
    !Number.isSafeInteger(dayOfMonth) ||
    !Number.isSafeInteger(hour) ||
    !Number.isSafeInteger(minute)
  ) {
    throw new Error(`Could not evaluate calendar minute in ${timeZone}`);
  }
  const localMinute = `${String(year).padStart(4, "0")}-${String(month).padStart(2, "0")}-${String(dayOfMonth).padStart(2, "0")}T${String(hour).padStart(2, "0")}:${String(minute).padStart(2, "0")}`;
  const dayOfWeek = new Date(Date.UTC(year, month - 1, dayOfMonth)).getUTCDay();
  return {
    localMinute,
    year,
    month,
    dayOfMonth,
    hour,
    minute,
    dayOfWeek,
  };
}

function selectedCronValues(
  canonicalField: string,
  minimum: number,
  maximum: number,
): ReadonlySet<number> {
  const selected = new Set<number>();
  for (const item of canonicalField.split(",")) {
    if (item === "*") {
      for (let value = minimum; value <= maximum; value += 1) {
        selected.add(value);
      }
      continue;
    }
    if (item.startsWith("*/")) {
      const step = Number(item.slice(2));
      for (let value = minimum; value <= maximum; value += step) {
        selected.add(value);
      }
      continue;
    }
    selected.add(Number(item));
  }
  return selected;
}

export function cronMatchesCalendarMinute(
  canonicalCron: string,
  calendar: ScheduleCalendarMinute,
): boolean {
  const fields = canonicalCron.split(" ");
  if (fields.length !== CRON_FIELDS.length) {
    throw new Error("Stored cron rule does not have five canonical fields");
  }
  const selected = fields.map((field, index) => {
    const bounds = CRON_FIELDS[index] as CronField;
    return selectedCronValues(
      field as string,
      bounds.minimum,
      bounds.sunday ? 6 : bounds.maximum,
    );
  });
  if (
    !(selected[0] as ReadonlySet<number>).has(calendar.minute) ||
    !(selected[1] as ReadonlySet<number>).has(calendar.hour) ||
    !(selected[3] as ReadonlySet<number>).has(calendar.month)
  ) {
    return false;
  }

  const dayOfMonthMatches = (selected[2] as ReadonlySet<number>).has(
    calendar.dayOfMonth,
  );
  const dayOfWeekMatches = (selected[4] as ReadonlySet<number>).has(
    calendar.dayOfWeek,
  );
  const dayOfMonthStartsWithWildcard = (fields[2] as string).startsWith("*");
  const dayOfWeekStartsWithWildcard = (fields[4] as string).startsWith("*");
  return dayOfMonthStartsWithWildcard || dayOfWeekStartsWithWildcard
    ? dayOfMonthMatches && dayOfWeekMatches
    : dayOfMonthMatches || dayOfWeekMatches;
}

export interface RecurringScheduleCandidate {
  readonly scheduledAt: string;
  readonly localMinute: string;
}

const CALENDAR_RESOLUTION_WINDOW_HOURS = 36;
const CALENDAR_RESOLUTION_WINDOW_MS =
  CALENDAR_RESOLUTION_WINDOW_HOURS * 60 * 60 * 1_000;

function calendarMinuteAsUtc(
  calendar: Pick<
    ScheduleCalendarMinute,
    "year" | "month" | "dayOfMonth" | "hour" | "minute"
  >,
): number {
  return Date.UTC(
    calendar.year,
    calendar.month - 1,
    calendar.dayOfMonth,
    calendar.hour,
    calendar.minute,
  );
}

function candidateCalendarMinute(
  year: number,
  month: number,
  dayOfMonth: number,
  hour: number,
  minute: number,
): ScheduleCalendarMinute | undefined {
  const instant = Date.UTC(year, month - 1, dayOfMonth, hour, minute);
  const date = new Date(instant);
  if (
    !Number.isFinite(instant) ||
    date.getUTCFullYear() !== year ||
    date.getUTCMonth() !== month - 1 ||
    date.getUTCDate() !== dayOfMonth
  ) {
    return undefined;
  }
  return {
    localMinute: `${String(year).padStart(4, "0")}-${String(month).padStart(2, "0")}-${String(dayOfMonth).padStart(2, "0")}T${String(hour).padStart(2, "0")}:${String(minute).padStart(2, "0")}`,
    year,
    month,
    dayOfMonth,
    hour,
    minute,
    dayOfWeek: date.getUTCDay(),
  };
}

function recurringCandidateLocalBounds(
  timeZone: string,
  firstEligibleInstant: number,
  throughInstant: number,
): readonly [number, number] {
  if (timeZone === "UTC") return [firstEligibleInstant, throughInstant];

  const elapsed = throughInstant - firstEligibleInstant;
  if (elapsed >= CALENDAR_RESOLUTION_WINDOW_MS) {
    return [
      firstEligibleInstant - CALENDAR_RESOLUTION_WINDOW_MS,
      throughInstant + CALENDAR_RESOLUTION_WINDOW_MS,
    ];
  }

  const firstLocal = calendarMinuteAsUtc(
    scheduleCalendarMinuteAt(firstEligibleInstant, timeZone),
  );
  const throughLocal = calendarMinuteAsUtc(
    scheduleCalendarMinuteAt(throughInstant, timeZone),
  );
  const discontinuity = Math.abs(throughLocal - firstLocal - elapsed);
  return [
    Math.min(firstLocal, throughLocal) - discontinuity,
    Math.max(firstLocal, throughLocal) + discontinuity,
  ];
}

export function enumerateRecurringScheduleCandidates(
  canonicalCron: string,
  timeZone: string,
  afterExclusiveInstant: number,
  throughInclusiveInstant: number,
): readonly RecurringScheduleCandidate[] {
  const firstEligibleInstant = afterExclusiveInstant + 60_000;
  if (firstEligibleInstant > throughInclusiveInstant) return [];

  const fields = canonicalCron.split(" ");
  if (fields.length !== CRON_FIELDS.length) {
    throw new Error("Stored cron rule does not have five canonical fields");
  }
  const selected = fields.map((field, index) => {
    const bounds = CRON_FIELDS[index] as CronField;
    return selectedCronValues(
      field as string,
      bounds.minimum,
      bounds.sunday ? 6 : bounds.maximum,
    );
  });
  const [localLowerBound, localUpperBound] = recurringCandidateLocalBounds(
    timeZone,
    firstEligibleInstant,
    throughInclusiveInstant,
  );
  const firstYear = new Date(localLowerBound).getUTCFullYear();
  const lastYear = new Date(localUpperBound).getUTCFullYear();
  const candidates: RecurringScheduleCandidate[] = [];

  for (let year = firstYear; year <= lastYear; year += 1) {
    for (const month of selected[3] as ReadonlySet<number>) {
      for (let dayOfMonth = 1; dayOfMonth <= 31; dayOfMonth += 1) {
        const day = candidateCalendarMinute(year, month, dayOfMonth, 0, 0);
        if (day === undefined) continue;
        const dayOfMonthMatches = (selected[2] as ReadonlySet<number>).has(
          dayOfMonth,
        );
        const dayOfWeekMatches = (selected[4] as ReadonlySet<number>).has(
          day.dayOfWeek,
        );
        const dayMatches =
          (fields[2] as string).startsWith("*") ||
          (fields[4] as string).startsWith("*")
            ? dayOfMonthMatches && dayOfWeekMatches
            : dayOfMonthMatches || dayOfWeekMatches;
        if (!dayMatches) continue;

        for (const hour of selected[1] as ReadonlySet<number>) {
          for (const minute of selected[0] as ReadonlySet<number>) {
            const calendar = candidateCalendarMinute(
              year,
              month,
              dayOfMonth,
              hour,
              minute,
            );
            if (calendar === undefined) continue;
            const localInstant = calendarMinuteAsUtc(calendar);
            if (
              localInstant < localLowerBound ||
              localInstant > localUpperBound
            ) {
              continue;
            }
            const scheduledAt =
              timeZone === "UTC"
                ? new Date(localInstant).toISOString()
                : resolveScheduleCalendarMinute(calendar, timeZone);
            if (scheduledAt === undefined) continue;
            const scheduledInstant = Date.parse(scheduledAt);
            if (
              scheduledInstant <= afterExclusiveInstant ||
              scheduledInstant > throughInclusiveInstant
            ) {
              continue;
            }
            candidates.push({
              scheduledAt,
              localMinute: calendar.localMinute,
            });
          }
        }
      }
    }
  }

  return candidates.sort(
    (left, right) =>
      left.scheduledAt.localeCompare(right.scheduledAt) ||
      left.localMinute.localeCompare(right.localMinute),
  );
}

export function resolveScheduleCalendarMinute(
  calendar: ScheduleCalendarMinute,
  timeZone: string,
): string | undefined {
  const naiveUtc = Date.UTC(
    calendar.year,
    calendar.month - 1,
    calendar.dayOfMonth,
    calendar.hour,
    calendar.minute,
  );
  const offsets = new Set<number>();
  for (
    let hours = -CALENDAR_RESOLUTION_WINDOW_HOURS;
    hours <= CALENDAR_RESOLUTION_WINDOW_HOURS;
    hours += 1
  ) {
    const sample = naiveUtc + hours * 60 * 60 * 1_000;
    const observed = scheduleCalendarMinuteAt(sample, timeZone);
    const observedAsUtc = Date.UTC(
      observed.year,
      observed.month - 1,
      observed.dayOfMonth,
      observed.hour,
      observed.minute,
    );
    offsets.add(observedAsUtc - sample);
  }

  const candidates = [...offsets]
    .map((offset) => naiveUtc - offset)
    .filter(
      (candidate) =>
        scheduleCalendarMinuteAt(candidate, timeZone).localMinute ===
        calendar.localMinute,
    )
    .sort((left, right) => left - right);
  return candidates[0] === undefined
    ? undefined
    : new Date(candidates[0]).toISOString();
}

export function parseScheduleApplyDocument(
  input: Uint8Array | string,
): ParsedScheduleApplyDocument {
  return parseScheduleApplyPayload(parseJsonText(input));
}

export function parseScheduleApplyPayload(
  value: unknown,
): ParsedScheduleApplyDocument {
  if (!isRecord(value)) {
    throw invalid("/", "expected an object", "Send one Schedule apply object.");
  }
  const allowed = [
    "scheduleId",
    "baseRevision",
    "label",
    "definitionId",
    "triggerInput",
    "timeZone",
    "at",
    "cron",
    "latePolicy",
  ] as const;
  for (const field of Object.keys(value)) {
    if (!(allowed as readonly string[]).includes(field)) {
      throw invalid(
        `/${field}`,
        "unknown field",
        `Remove unknown field '/${field}', then apply the document again.`,
      );
    }
  }

  const scheduleId = value.scheduleId;
  const baseRevision =
    value.baseRevision === undefined
      ? undefined
      : positiveSafeInteger(value.baseRevision, "/baseRevision");
  if (
    scheduleId !== undefined &&
    (typeof scheduleId !== "string" || scheduleId.length === 0)
  ) {
    throw invalid(
      "/scheduleId",
      "expected a non-empty string when present",
      "Set '/scheduleId' to a stable Schedule identity.",
    );
  }
  if (baseRevision !== undefined && scheduleId === undefined) {
    throw invalid(
      "/baseRevision",
      "baseRevision requires scheduleId",
      "Set '/scheduleId' when updating an existing Schedule, or omit both identity fields for creation.",
    );
  }
  if (scheduleId !== undefined && baseRevision === undefined) {
    throw invalid(
      "/baseRevision",
      "baseRevision is required when scheduleId is present",
      "Set '/baseRevision' to the expected current Schedule revision.",
    );
  }

  const label = Object.hasOwn(value, "label")
    ? scheduleLabel(value.label)
    : undefined;
  const definitionId = nonEmptyString(value.definitionId, "/definitionId");
  if (!Object.hasOwn(value, "triggerInput")) {
    throw invalid(
      "/triggerInput",
      "required field is missing",
      "Add '/triggerInput' with one JSON value, including null when intended.",
    );
  }
  try {
    canonicalJson(value.triggerInput);
  } catch {
    throw invalid(
      "/triggerInput",
      "value is not representable as canonical JSON",
      "Set '/triggerInput' to one finite JSON value.",
    );
  }
  const timeZone = canonicalizeTimeZone(value.timeZone);
  const hasAt = Object.hasOwn(value, "at");
  const hasCron = Object.hasOwn(value, "cron");
  if (hasAt === hasCron) {
    throw invalid(
      "/",
      "expected exactly one of 'at' or 'cron'",
      "Set exactly one one-time '/at' instant or recurring '/cron' rule.",
    );
  }
  const latePolicy = value.latePolicy ?? "skip";
  if (latePolicy !== "skip" && latePolicy !== "fire_once") {
    throw invalid(
      "/latePolicy",
      "expected 'skip' or 'fire_once'",
      "Set '/latePolicy' to 'skip' or 'fire_once', or omit it to use 'skip'.",
    );
  }

  return {
    ...(label === undefined ? {} : { label }),
    definitionId,
    triggerInput: value.triggerInput,
    timeZone,
    ...(hasAt ? { at: canonicalizeScheduleInstant(value.at) } : {}),
    ...(hasCron ? { cron: canonicalizeCron(value.cron) } : {}),
    latePolicy,
    ...(scheduleId === undefined ? {} : { scheduleId }),
    ...(baseRevision === undefined ? {} : { baseRevision }),
  };
}

export function extractSchedulePayload(
  document: ParsedScheduleApplyDocument,
): ScheduleApplyPayload {
  return {
    ...(document.label === undefined ? {} : { label: document.label }),
    definitionId: document.definitionId,
    triggerInput: document.triggerInput,
    timeZone: document.timeZone,
    ...(document.at === undefined ? {} : { at: document.at }),
    ...(document.cron === undefined ? {} : { cron: document.cron }),
    latePolicy: document.latePolicy,
  };
}

export function canonicalScheduleApplyPayload(
  payload: ScheduleApplyPayload,
): string {
  return canonicalJson(payload);
}

export function hashScheduleApplyPayload(
  payload: ScheduleApplyPayload,
): string {
  return createHash("sha256")
    .update(canonicalScheduleApplyPayload(payload))
    .digest("hex");
}
