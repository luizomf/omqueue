import { constants } from "node:fs";
import { access, stat } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { delimiter, resolve } from "node:path";
import { canonicalJsonByteLength } from "./canonical-json.js";
import { DEFAULT_HOST_CONFIGURATION } from "./host-config.js";
import { parseDefinitionApplyPayload } from "./definition.js";
import { labelValidationFailure } from "./label.js";
import { parseScheduleApplyPayload } from "./schedule.js";
import type { ScheduleTimingIntent } from "./web-schedule-editor.js";
import {
  QueueDiagnosticError,
  isQueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import {
  parseQuickRunIntent,
  quickRunDefinitionDocument,
  quickRunInput,
  QuickRunInteractions,
  submitQuickRunSubmission,
  type QuickRunIntent,
  type QuickRunInteraction,
  type QuickRunSubmissionResult,
} from "./quick-run.js";

const MAX_INPUT_BYTES = DEFAULT_HOST_CONFIGURATION.resources.triggerInputBytes;
const VALUE_OPTIONS = new Set([
  "--cwd",
  "--label",
  "--concurrency-key",
  "--in",
  "--at",
  "--cron",
  "--tz",
  "--late-policy",
]);

export type CliRunOutcome =
  | { readonly kind: "help" }
  | {
      readonly kind: "rejected";
      readonly json: boolean;
      readonly diagnostic: QueueDiagnostic;
    }
  | {
      readonly kind: "submitted";
      readonly json: boolean;
      readonly result: QuickRunSubmissionResult & {
        readonly timing?: {
          readonly at?: string;
          readonly cron?: string;
          readonly timeZone: string;
          readonly latePolicy: "skip" | "fire_once";
        };
      };
      readonly human: string;
    };

function invalid(path: string, reason: string): never {
  throw new QueueDiagnosticError({
    code: "CLI_RUN_INVALID",
    message: "Run preparation was rejected before submission.",
    evidence: { path, reason },
    nextAction:
      "Run 'omqueue run --help', correct the indicated input, then submit deliberately.",
  });
}

function parseArguments(argv: readonly string[]) {
  const values = new Map<string, string>();
  const flags = new Set<string>();
  let command: readonly string[] = [];
  let optionError: string | undefined;
  for (let index = 0; index < argv.length; index += 1) {
    const option = argv[index] as string;
    if (option === "--") {
      command = argv.slice(index + 1);
      break;
    }
    if (values.has(option) || flags.has(option))
      optionError ??= "duplicate option";
    if (VALUE_OPTIONS.has(option)) {
      const value = argv[++index];
      if (value === undefined) {
        optionError ??= "missing option value";
        break;
      }
      values.set(option, value);
    } else if (
      option === "--json" ||
      option === "--stdin" ||
      option === "--help"
    )
      flags.add(option);
    else optionError ??= "unsupported option before executable delimiter";
  }
  // Complete the token scan so a later --json still selects diagnostic format.
  return {
    values,
    command,
    optionError,
    json: flags.has("--json"),
    help: flags.has("--help"),
    stdin: flags.has("--stdin"),
  };
}

async function executableFile(path: string): Promise<boolean> {
  try {
    if (!(await stat(path)).isFile()) return false;
    await access(path, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

async function resolveExecutable(
  executable: string,
  cwd: string,
  invocationDirectory: string,
  env: NodeJS.ProcessEnv,
): Promise<string> {
  const candidates = executable.includes("/")
    ? [resolve(cwd, executable)]
    : (env.PATH === undefined ? [] : env.PATH.split(delimiter)).map(
        (directory) => resolve(invocationDirectory, directory, executable),
      );
  for (const path of candidates) if (await executableFile(path)) return path;
  return invalid(
    "/executable",
    "no executable file found at the selected path or caller PATH",
  );
}

function scheduling(
  values: ReadonlyMap<string, string>,
): Pick<QuickRunIntent, "timing" | "timeZone" | "latePolicy" | "enable"> {
  const modes = ["--in", "--at", "--cron"].filter((option) =>
    values.has(option),
  );
  if (modes.length > 1)
    invalid("/timing", "choose exactly one of --in, --at, or --cron");
  if (modes.length === 0) {
    if (values.has("--tz") || values.has("--late-policy"))
      invalid("/timing", "zone and Late policy require scheduled work");
    return {};
  }
  const mode = modes[0];
  if (mode === "--cron" ? !values.has("--tz") : values.has("--tz"))
    invalid(
      "/timeZone",
      "cron requires explicit --tz; one-time timing uses UTC without --tz",
    );
  const latePolicy = values.get("--late-policy") ?? "skip";
  if (latePolicy !== "skip" && latePolicy !== "fire_once")
    invalid("/latePolicy", "expected skip or fire_once");
  let timing: ScheduleTimingIntent;
  if (mode === "--in") {
    const duration = /^(\d+)([mhd])$/u.exec(values.get("--in") ?? "");
    if (
      duration === null ||
      !Number.isSafeInteger(Number(duration[1])) ||
      Number(duration[1]) <= 0
    )
      invalid(
        "/timing",
        "expected a strict positive integer followed by m, h, or d",
      );
    timing = {
      mode: "relative",
      delay: duration[1] as string,
      unit:
        duration[2] === "m"
          ? "minutes"
          : duration[2] === "h"
            ? "hours"
            : "days",
    };
  } else if (mode === "--at")
    timing = { mode: "at", at: values.get("--at") as string };
  else timing = { mode: "cron", cron: values.get("--cron") as string };
  return {
    timing,
    timeZone: values.get("--tz") ?? "UTC",
    latePolicy,
    enable: true,
  };
}

async function readStdin(): Promise<string> {
  if (process.stdin.isTTY)
    invalid(
      "/stdin",
      "redirect or pipe UTF-8 input through EOF; terminal input is unsupported",
    );
  const chunks: Buffer[] = [];
  let bytes = 0;
  try {
    for await (const chunk of process.stdin) {
      const buffer = Buffer.from(chunk);
      bytes += buffer.length;
      if (bytes > MAX_INPUT_BYTES)
        invalid("/stdin", "input exceeds the 1 MiB reading bound");
      chunks.push(buffer);
    }
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    invalid("/stdin", "could not read redirected input through EOF");
  }
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
      Buffer.concat(chunks),
    );
  } catch {
    return invalid("/stdin", "expected well-formed UTF-8");
  }
}

async function prepareIntent(
  parsed: ReturnType<typeof parseArguments>,
  env: NodeJS.ProcessEnv,
): Promise<QuickRunIntent> {
  if (parsed.optionError !== undefined) invalid("/options", parsed.optionError);
  const executable = parsed.command[0];
  if (executable === undefined || executable.length === 0)
    invalid("/executable", "require '-- EXECUTABLE [ARGS...]'");
  const schedule = scheduling(parsed.values);
  const invocationDirectory = process.cwd();
  const cwd = resolve(invocationDirectory, parsed.values.get("--cwd") ?? ".");
  try {
    if (!(await stat(cwd)).isDirectory())
      invalid("/cwd", "expected an existing directory");
    await access(cwd, constants.X_OK);
  } catch {
    invalid("/cwd", "expected an accessible existing directory");
  }
  const selectedExecutable = await resolveExecutable(
    executable,
    cwd,
    invocationDirectory,
    env,
  );
  const stdin = parsed.stdin ? await readStdin() : undefined;
  let intent = parseQuickRunIntent({
    interactionId: randomUUID(),
    executable: selectedExecutable,
    argv: parsed.command.slice(1),
    cwd,
    ...schedule,
    ...(stdin === undefined ? {} : { stdin }),
    ...(parsed.values.has("--label")
      ? { label: parsed.values.get("--label") }
      : {}),
    ...(parsed.values.has("--concurrency-key")
      ? { concurrencyKey: parsed.values.get("--concurrency-key") }
      : {}),
  });
  if (intent.timing !== undefined && intent.timing.mode !== "relative") {
    const canonical = parseScheduleApplyPayload({
      definitionId: "quick-run-preflight",
      triggerInput: quickRunInput(intent),
      timeZone: intent.timeZone,
      latePolicy: intent.latePolicy,
      ...(intent.timing.mode === "at"
        ? { at: intent.timing.at }
        : { cron: intent.timing.cron }),
    });
    intent = {
      ...intent,
      timeZone: canonical.timeZone,
      timing:
        canonical.at === undefined
          ? { mode: "cron", cron: canonical.cron as string }
          : { mode: "at", at: canonical.at },
    };
  }
  if (intent.label !== undefined) {
    const failure = labelValidationFailure(intent.label);
    if (failure !== undefined) invalid("/label", failure.reason);
  }
  parseDefinitionApplyPayload(
    quickRunDefinitionDocument(undefined, intent.concurrencyKey),
  );
  if (canonicalJsonByteLength(quickRunInput(intent)) > MAX_INPUT_BYTES)
    invalid(
      "/input",
      "complete canonical Quick Run input exceeds 1 MiB, including JSON escaping and command fields",
    );
  return intent;
}

function receipt(
  result: QuickRunSubmissionResult,
  intent: QuickRunIntent,
  interaction: QuickRunInteraction,
  json: boolean,
): CliRunOutcome {
  if (result.outcome === "job_accepted") {
    return {
      kind: "submitted",
      json,
      result,
      human: `Accepted Job ${result.job.jobId}: ${result.job.state}\nAcceptance is not completion.\nNext: omqueue logs ${result.job.jobId}\nFind active or uncertain work: omqueue jobs\n`,
    };
  }
  const resolved = interaction.resolvedTiming;
  const timing = {
    ...(resolved?.at === undefined
      ? {}
      : { at: new Date(resolved.at).toISOString() }),
    ...(resolved?.cron === undefined ? {} : { cron: resolved.cron }),
    timeZone: intent.timeZone as string,
    latePolicy: intent.latePolicy as "skip" | "fire_once",
  };
  return {
    kind: "submitted",
    json,
    result: { ...result, timing },
    human: `Saved Schedule ${result.schedule.scheduleId}: ${result.enable?.status ?? "disabled (enable rejected)"}\nSaved revision: ${result.schedule.revision}\nTiming: ${timing.at ?? JSON.stringify(timing.cron)} zone=${timing.timeZone} latePolicy=${timing.latePolicy}\n${result.relativeConversion === undefined ? "" : "Relative delay rounded upward once to the reported UTC instant.\n"}Saved scheduled work is not a completed execution.\nNext: omqueue schedule inspect ${result.schedule.scheduleId}\nEdit: omqueue schedule edit ${result.schedule.scheduleId} ${timing.cron === undefined ? "--at <ISO-minute>" : "--cron '<five-field-rule>'"}\n`,
  };
}

function runDiagnostic(diagnostic: QueueDiagnostic): QueueDiagnostic {
  if (
    ![
      "QUEUE_DAEMON_UNAVAILABLE",
      "PROTOCOL_RESPONSE_MALFORMED",
      "PROTOCOL_RESPONSE_TOO_LARGE",
    ].includes(diagnostic.code)
  )
    return diagnostic;
  const phase = diagnostic.evidence.phase;
  const scheduleId = diagnostic.evidence.scheduleId;
  const message =
    phase === "schedule_enable"
      ? "Saved Schedule enable outcome is unknown."
      : phase === "trigger" || phase === "schedule_apply"
        ? "Run acceptance is unknown."
        : "Run preparation could not be confirmed; work submission was not attempted.";
  const inspect =
    typeof scheduleId === "string"
      ? `omqueue schedule inspect ${scheduleId}`
      : phase === "trigger"
        ? "omqueue jobs --all"
        : phase === "schedule_apply"
          ? "omqueue schedules --all"
          : "omqueue definition list";
  return {
    ...diagnostic,
    message,
    nextAction: `Do not blindly resubmit: each invocation intentionally creates new work. Restore Queue connectivity, then inspect with '${inspect}' and the known identities before deciding what to do. No rollback or replacement was attempted.`,
  };
}

/** One native invocation owns preparation and one managed Quick Run interaction. */
export async function runNativeRun(
  argv: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CliRunOutcome> {
  const parsed = parseArguments(argv);
  if (parsed.help) return { kind: "help" };
  try {
    const intent = await prepareIntent(parsed, env);
    const now = new Date();
    if (
      intent.timing?.mode === "at" &&
      Date.parse(intent.timing.at) < now.getTime()
    )
      invalid(
        "/timing/at",
        "instant is already past at preflight; choose a future whole-minute instant",
      );
    // Only now, after bounded input and preflight, resolve relative timing once.
    const interaction = new QuickRunInteractions(1, () => now).bind(intent);
    if (intent.timing?.mode === "relative") {
      parseScheduleApplyPayload({
        definitionId: "quick-run-preflight",
        triggerInput: quickRunInput(intent),
        at: interaction.resolvedTiming?.at,
        timeZone: intent.timeZone,
        latePolicy: intent.latePolicy,
      });
    }
    const result = await submitQuickRunSubmission(
      env,
      intent,
      undefined,
      {},
      interaction,
    );
    return receipt(result, intent, interaction, parsed.json);
  } catch (error) {
    if (!isQueueDiagnosticError(error)) throw error;
    return {
      kind: "rejected",
      json: parsed.json,
      diagnostic: runDiagnostic(error.diagnostic),
    };
  }
}
