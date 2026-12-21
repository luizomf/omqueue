import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, stat } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { spawn } from "node:child_process";
import { test } from "node:test";
import { REMOVE_TREE } from "./remove-tree.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

async function runCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv = {},
): Promise<CommandResult> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
      env: {
        ...process.env,
        HOME: "/nonexistent-omqueue-help-home",
        XDG_CONFIG_HOME: "/nonexistent-omqueue-help-config",
        XDG_STATE_HOME: "/nonexistent-omqueue-help-state",
        XDG_RUNTIME_DIR: "/nonexistent-omqueue-help-runtime",
        ...env,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => (stdout += chunk));
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolve({ code, stdout, stderr }));
  });
}

const contextualHelp: Record<string, string> = {
  run: "omqueue run [--cwd DIR]",
  jobs: "omqueue jobs [--all | --state STATES] [options]",
  schedules: "omqueue schedules [--all | --status STATUSES] [options]",
  logs: "omqueue logs JOB_ID [--json | --raw]",
  completion: "omqueue completion <shell>",
  web: "omqueue web [--json]",
  status: "omqueue status [--json]",
  check: "omqueue check [--limit <count>] [--cursor <cursor>] [--json]",
  watch: "omqueue watch [--cursor <cursor>] [--json]",
  event: "omqueue event <command> [options]",
  "event catch-up":
    "omqueue event catch-up [--limit <count>] [--cursor <cursor>] [--json]",
  definition: "omqueue definition <command> [options]",
  schedule: "omqueue schedule <command> [options]",
  "schedule edit": "omqueue schedule edit <schedule-id>",
  trigger:
    "omqueue trigger <definition-id> <input.json> --idempotency-key <key>",
  job: "omqueue job <command> [options]",
  "job list": "omqueue job list [--state <state[,state...]>]",
  "job inspect": "omqueue job inspect <job-id> [--json]",
  "job cancel": "omqueue job cancel <job-id> [--json]",
  "job retry": "omqueue job retry <job-id> --recovery-key <key>",
  "job execution-hold": "omqueue job execution-hold <command> [options]",
  "job execution-hold release": "omqueue job execution-hold release <job-id>",
  output: "omqueue output <command> [options]",
  "output read": "omqueue output read <artifact-id>",
  "output follow": "omqueue output follow <job-id> [--json]",
  daemon: "omqueue daemon <command> [options]",
  "daemon run": "omqueue daemon run [--json]",
  startup: "omqueue startup <command> [options]",
  "startup status": "omqueue startup status [--json]",
  "startup start": "omqueue startup start [--json]",
  "startup restart": "omqueue startup restart [--json]",
  "startup stop": "omqueue startup stop",
  "startup remove": "omqueue startup remove",
  config: "omqueue config <command> [options]",
  "config validate": "omqueue config validate <document.json> [--json]",
  "config apply": "omqueue config apply <document.json> [--json]",
};

for (const operation of [
  "apply",
  "enable",
  "disable",
  "archive",
  "restore",
  "inspect",
  "list",
  "revisions",
  "readiness",
  "export",
]) {
  contextualHelp[`definition ${operation}`] = `omqueue definition ${operation}`;
}
for (const operation of [
  "apply",
  "enable",
  "disable",
  "archive",
  "restore",
  "inspect",
  "list",
  "revisions",
  "export",
]) {
  contextualHelp[`schedule ${operation}`] = `omqueue schedule ${operation}`;
}

test("top-level help presents the command groups without requiring a Queue installation", async () => {
  for (const args of [[], ["--help"]]) {
    const result = await runCommand(args);

    assert.equal(result.code, 0, result.stderr);
    assert.equal(result.stderr, "");
    assert.match(
      result.stdout,
      /^OMQueue — durable local Job queue and Scheduler\n/u,
    );
    assert.match(result.stdout, /Usage:\n  omqueue <command> \[options\]/u);
    assert.match(result.stdout, /Everyday tasks:\n  run/u);
    assert.match(result.stdout, /jobs\s+Find active or uncertain/u);
    assert.match(result.stdout, /schedules\s+Find enabled/u);
    assert.match(result.stdout, /logs\s+Follow a Job/u);
    assert.match(result.stdout, /Observe:\n  status/u);
    assert.match(result.stdout, /Manage work:\n  definition/u);
    assert.match(
      result.stdout,
      /Run 'omqueue <command> --help' for contextual help\./u,
    );
    assert.equal(
      result.stdout.split("\n").every((line) => line.length <= 88),
      true,
    );
  }
});

test("contextual help describes every command without contacting the Queue daemon", async () => {
  for (const [command, expectedUsage] of Object.entries(contextualHelp)) {
    const result = await runCommand([...command.split(" "), "--help"]);

    assert.equal(result.code, 0, `${command}: ${result.stderr}`);
    assert.equal(result.stderr, "", command);
    assert.equal(
      result.stdout.includes(`Usage:\n  ${expectedUsage}`),
      true,
      command,
    );
    assert.equal(
      result.stdout.split("\n").every((line) => line.length <= 88),
      true,
      command,
    );
  }
});

test("web help explains attached local authority and delivered console scope", async () => {
  const result = await runCommand(["web", "--help", "--json"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  const normalized = result.stdout.replace(/\s+/gu, " ");
  assert.match(normalized, /collision-free ephemeral port on IPv4 loopback/u);
  assert.match(normalized, /bounded authorized local URL/u);
  assert.match(normalized, /one-time in-memory bootstrap capability/u);
  assert.match(normalized, /HttpOnly SameSite=Strict browser session/u);
  assert.match(normalized, /Tabs sharing that cookie share the session/u);
  assert.match(
    normalized,
    /task-first Dashboard, Jobs browser, and Advanced Job Definitions workbench/u,
  );
  assert.match(normalized, /production owner-private Queue protocol/u);
  assert.match(normalized, /plain status, freshness, Labels, public state/u);
  assert.match(normalized, /lifecycle-valid next actions/u);
  assert.match(normalized, /complete technical evidence stays inspectable/u);
  assert.match(normalized, /applies inert immutable Definition revisions/u);
  assert.match(normalized, /provides no lifecycle action/u);
  assert.match(normalized, /Queue unavailability remains explicit/u);
  assert.match(normalized, /no remote binding, port option, auto-open/u);
  assert.match(normalized, /persistent startup, or undelivered route/u);
  assert.equal(result.stdout.startsWith("{"), false);
});

test("status help distinguishes its fast bounded observation scope", async () => {
  const result = await runCommand(["status", "--help", "--json"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /No positional inputs\./u);
  assert.match(result.stdout, /fast, bounded Queue health summary/u);
  assert.match(result.stdout, /does not\s+run comprehensive host probes/u);
  assert.match(
    result.stdout,
    /--json\s+Operational output is stable JSON; help stays human text/u,
  );
  assert.equal(result.stdout.startsWith("{"), false);
});

test("check help explains comprehensive Diagnostic-page pagination", async () => {
  const result = await runCommand(["check", "--json", "--help"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /comprehensive read-only host diagnostics/u);
  assert.match(result.stdout, /first of 50 findings or 64 KiB/u);
  assert.match(result.stdout, /capped at 200/u);
  assert.match(result.stdout, /absolute 1 MiB response bound/u);
  assert.match(result.stdout, /opaque continuation cursor/u);
  assert.match(result.stdout, /same\s+evaluation and effective limit/u);
  assert.match(result.stdout, /source state changes,\s+the cursor is stale/u);
  assert.equal(result.stdout.startsWith("{"), false);
});

test("definition help explains the inert immutable administration namespace", async () => {
  const result = await runCommand(["definition", "--json", "--help"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /store configuration without creating Jobs/u);
  assert.match(result.stdout, /immutable numbered revision/u);
  assert.match(result.stdout, /enabled, disabled, or archived/u);
  assert.match(result.stdout, /existing Jobs keep their captured revision/u);
  assert.match(result.stdout, /--json\s+Operational output is stable JSON/u);
  assert.equal(result.stdout.startsWith("{"), false);
});

test("Definition operation help explains inputs, effects, and pagination", async () => {
  const expectations: Readonly<Record<string, readonly RegExp[]>> = {
    apply: [
      /Portable Job Definition apply document/u,
      /new Definitions start disabled/u,
      /Identical content converges/u,
      /every requested Resource limit must remain at or below its loaded Host ceiling/u,
      /enabled Definition requires readiness/u,
      /Schedule-compatibility findings/u,
      /50 findings or 64 KiB/u,
      /cap is 200 findings and the absolute bound is 1 MiB/u,
      /same rejected request and effective limit/u,
      /mismatch; changed source state makes it stale/u,
    ],
    enable: [
      /Stable Definition identity/u,
      /current revision is ready/u,
      /without creating a revision or a Job/u,
      /Later host drift does not disable/u,
    ],
    disable: [
      /future manual Triggers and Schedule firings/u,
      /does not cancel or change existing Jobs/u,
      /No revision is created/u,
    ],
    archive: [
      /enabled Schedule blocker findings/u,
      /50 findings or 64 KiB/u,
      /cap is 200 findings and the absolute bound is 1 MiB/u,
      /same rejected archive request and effective limit/u,
      /preserves its identity, immutable revisions, Jobs, and Queue history/u,
    ],
    restore: [
      /returns it as disabled/u,
      /does not check readiness or enable/u,
      /No revision is created/u,
    ],
    inspect: [
      /positive immutable revision; default is the current revision/u,
      /selected snapshot plus current status and current-revision identity/u,
      /never executes it/u,
    ],
    list: [
      /non-archived Job Definition records/u,
      /Default 50 records; capped at 200/u,
      /cursor traverses stable Definition records/u,
      /Direct operations remain available/u,
    ],
    revisions: [
      /revision-history records in ascending numeric order/u,
      /Default 50 records; capped at 200/u,
      /cursor traverses revision-history records/u,
    ],
    readiness: [
      /host-specific readiness findings/u,
      /positive immutable revision; default is the current revision/u,
      /50 findings or 64 KiB/u,
      /capped at 200 findings/u,
      /absolute bound is 1 MiB/u,
      /Definition revision, effective limit, and evaluated host state/u,
      /source changes make it stale/u,
    ],
    export: [
      /positive immutable revision; default is the current revision/u,
      /portable apply document/u,
      /omits installation-local apply identity fields/u,
      /does not change or execute/u,
    ],
  };

  for (const [operation, patterns] of Object.entries(expectations)) {
    const result = await runCommand([
      "definition",
      operation,
      "--help",
      "--json",
    ]);

    assert.equal(result.code, 0, `${operation}: ${result.stderr}`);
    assert.equal(result.stderr, "", operation);
    const normalized = result.stdout.replace(/\s+/gu, " ");
    for (const pattern of patterns) assert.match(normalized, pattern);
    assert.match(result.stdout, /Inputs:/u);
    assert.match(result.stdout, /Options:/u);
    assert.match(result.stdout, /help stays human text/u);
    assert.equal(result.stdout.startsWith("{"), false);
  }
});

test("Schedule help explains inert revision and lifecycle administration", async () => {
  const result = await runCommand(["schedule", "--json", "--help"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  const normalized = result.stdout.replace(/\s+/gu, " ");
  assert.match(normalized, /stable identity and immutable numbered revisions/u);
  assert.match(normalized, /enabled, disabled, completed, or archived/u);
  assert.match(
    normalized,
    /Configuration and lifecycle operations affect future Occurrences only/u,
  );
  assert.match(normalized, /never cancel or mutate existing Jobs/u);
  assert.match(normalized, /Inputs:/u);
  assert.match(normalized, /Options:/u);
  assert.match(normalized, /Operational output is stable JSON/u);
  assert.equal(result.stdout.startsWith("{"), false);
});

test("Schedule operation help explains safe inputs and effects", async () => {
  const expectations: Readonly<Record<string, readonly RegExp[]>> = {
    edit: [
      /--at <ISO-minute>/u,
      /--cron <five-field-rule>/u,
      /--tz <IANA-zone>/u,
      /--label <text>/u,
      /--clear-label/u,
      /at least one change/u,
      /Enabled stays enabled; disabled stays disabled/u,
      /already accepted Jobs/u,
      /no automatic retry or rebase/u,
      /export is for portability, not editing/u,
    ],
    apply: [
      /One strict UTF-8 JSON portable Schedule apply document/u,
      /creation omit scheduleId and baseRevision/u,
      /updates include both/u,
      /new Schedule starts disabled/u,
      /Identical canonical content converges/u,
      /accepted change appends an immutable revision/u,
      /Exactly one of at or cron is required/u,
      /latePolicy accepts only skip or fire_once and defaults to skip/u,
      /enabled Schedule update atomically requires that Definition to be enabled/u,
      /stored Trigger input to satisfy its schema and lower effective byte ceiling/u,
      /queue-daemon-protocol\.md/u,
    ],
    enable: [
      /Stable Schedule identity/u,
      /current referenced Definition must be enabled/u,
      /lower of its and the loaded Host Trigger-input byte ceilings/u,
      /future Occurrences only/u,
      /creates no revision, Job, or Occurrence itself/u,
      /already enabled Schedule is a no-op/u,
    ],
    disable: [
      /future Occurrences only/u,
      /does not cancel or mutate existing Jobs/u,
      /No revision is created/u,
      /already disabled Schedule is a no-op/u,
    ],
    archive: [
      /future Occurrences only/u,
      /removes the identity from normal list discovery/u,
      /preserves direct access and history/u,
      /does not cancel or mutate existing Jobs/u,
      /No revision is created/u,
      /already archived Schedule is a no-op/u,
    ],
    restore: [
      /returns it as disabled/u,
      /cannot fire work automatically/u,
      /No revision is created/u,
      /already restored disabled Schedule is a no-op/u,
    ],
    inspect: [
      /positive immutable revision; default is the current revision/u,
      /selected snapshot plus current status and current-revision identity/u,
      /single completion Occurrence summary/u,
      /No pagination options/u,
    ],
    list: [
      /non-archived stable Schedule identity records/u,
      /--status <status\[,status\.\.\.\]>/u,
      /--label <label>/u,
      /Exact current statuses: enabled, disabled, or completed/u,
      /Exact case-sensitive current immutable Schedule Label/u,
      /Preserved without trimming/u,
      /no fuzzy or normalized matching/u,
      /Multiple statuses use OR semantics/u,
      /status and Label filters use AND/u,
      /ascending scheduleId order/u,
      /Default 50 records; capped at 200/u,
      /opaque continuation for this query/u,
      /Label digest, normalized complete status set, and effective limit/u,
      /evaluates current revision and status at request time/u,
      /direct operations remain available/u,
    ],
    revisions: [
      /one Schedule's immutable revision-history records/u,
      /ascending numeric order/u,
      /Default 50 records; capped at 200/u,
      /opaque continuation for that revision history/u,
    ],
    export: [
      /positive immutable revision; default is the current revision/u,
      /canonical portable apply document/u,
      /omits installation-local apply identity fields/u,
      /does not mutate the Schedule/u,
      /queue-daemon-protocol\.md/u,
    ],
  };

  for (const [operation, patterns] of Object.entries(expectations)) {
    const result = await runCommand([
      "schedule",
      operation,
      "--help",
      "--json",
    ]);

    assert.equal(result.code, 0, `${operation}: ${result.stderr}`);
    assert.equal(result.stderr, "", operation);
    const normalized = result.stdout.replace(/\s+/gu, " ");
    for (const pattern of patterns) assert.match(normalized, pattern);
    assert.match(result.stdout, /Inputs:/u);
    assert.match(result.stdout, /Options:/u);
    assert.match(result.stdout, /help stays human text/u);
    assert.equal(result.stdout.startsWith("{"), false);
  }
});

test("trigger help explains asynchronous acceptance and safe Idempotency", async () => {
  const result = await runCommand(["trigger", "--json", "--help"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  const normalized = result.stdout.replace(/\s+/gu, " ");
  assert.match(normalized, /Exactly two positional inputs/u);
  assert.match(normalized, /Stable Definition identity/u);
  assert.match(normalized, /One strict UTF-8 JSON Trigger-input document/u);
  assert.match(normalized, /Required caller-chosen Idempotency key/u);
  assert.match(normalized, /Optional immutable Job Label/u);
  assert.match(normalized, /nonblank well-formed Unicode/u);
  assert.match(normalized, /at most 256 UTF-8 bytes/u);
  assert.match(normalized, /validation findings, not Jobs/u);
  assert.match(normalized, /50 findings or 64 KiB/u);
  assert.match(normalized, /capped at 200 findings/u);
  assert.match(normalized, /absolute bound of 1 MiB/u);
  assert.match(
    normalized,
    /durably accepts one queued Job and returns immediately/u,
  );
  assert.match(
    normalized,
    /without waiting for Dispatch, Attempt start, or completion/u,
  );
  assert.match(
    normalized,
    /canonical UTF-8 bytes must fit the lower of the loaded Host ceiling/u,
  );
  assert.match(normalized, /defaults to 1 MiB/u);
  assert.match(normalized, /selected Definition revision's limit/u);
  assert.match(
    normalized,
    /same Definition, canonical input, and exact Label absence or value returns the original/u,
  );
  assert.match(normalized, /different request conflicts/u);
  assert.match(normalized, /new key for each intentional new execution/u);
  assert.equal(result.stdout.startsWith("{"), false);
});

test("Job recovery and Output help explains observation and safety scope", async () => {
  const expectations: Readonly<Record<string, readonly RegExp[]>> = {
    job: [
      /Observe current state and immutable execution evidence/u,
      /All observation and control use the owner-private Queue protocol/u,
    ],
    "job list": [
      /newest first/u,
      /queued, running, retry_wait, succeeded, failed, cancel_requested/u,
      /Exact case-sensitive immutable Job Label/u,
      /Preserved without trimming/u,
      /no fuzzy or normalized matching/u,
      /Multiple states use OR; state, Concurrency-key, and Label filters use AND/u,
      /Default 50 records; capped at 200/u,
      /reevaluates current-state membership/u,
      /job inspect <job-id>/u,
    ],
    "job inspect": [
      /Stable Job identity/u,
      /compact Job summary, exact immutable Label when present/u,
      /captured Definition revision and snapshot hashes/u,
      /unnamed.*JSON omits an absent Label/u,
      /immutable Attempt outcomes/u,
      /first 2 KiB and last 6 KiB/u,
      /does not read SQLite, artifact files, or process state/u,
    ],
    "job cancel": [
      /Waiting queued or retry_wait work becomes terminal cancelled directly/u,
      /active work, the Queue first records a durable request/u,
      /does not wait synchronously for process termination/u,
      /cancelled only after confirmed process-group termination/u,
      /does not roll back completed or external effects/u,
    ],
    "job retry": [
      /Required Recovery idempotency key/u,
      /terminal failed Job with no automatic progress, or a terminal unknown Job/u,
      /possible duplicate external effects/u,
      /immutable snapshot/u,
      /Schedule overlap, capacity, and Concurrency-key safety/u,
      /succeeded or cancelled work, or to intentionally use the current Definition/u,
    ],
    "job execution-hold": [
      /non-expiring uncertainty fence/u,
      /capacity, Concurrency key, Schedule overlap/u,
      /Release requires duplicate-effects acknowledgement, not a Recovery key/u,
      /leaves every prior unknown outcome immutable/u,
    ],
    "job execution-hold release": [
      /Required literal acknowledgement/u,
      /starts no Attempt/u,
      /possible duplicate external effects/u,
      /removes its capacity, Concurrency-key, and Schedule-overlap reservations/u,
      /artifact-retention clock, which defaults to seven days/u,
      /execution from the current Definition, create a new Trigger/u,
    ],
    output: [
      /Find artifact identities with 'omqueue job inspect <job-id>'/u,
      /safe structured UTF-8 or Base64 chunk/u,
      /Follow observes one Job through supported inspection and bounded reads/u,
      /exact bytes only with explicit --raw/u,
    ],
    "output read": [
      /Non-negative safe-integer byte offset; default 0/u,
      /at most 65,536 bytes/u,
      /--raw.*incompatible with --json/u,
      /first response's currently available endpoint/u,
      /no label or added newline/u,
      /does not imply Output completion/u,
    ],
    "output follow": [
      /Stable Job identity/u,
      /latest Attempt visible at invocation/u,
      /skips older Attempts/u,
      /later Attempts created before the Job is observed terminal/u,
      /at most 65,536 bytes/u,
      /independent stdout and stderr cursors and sink backpressure/u,
      /no cross-stream order is claimed/u,
      /UTF-8 or Base64 payload evidence/u,
      /terminal totals drain/u,
      /Unknown Output without terminal evidence/u,
      /OUTPUT_FOLLOW_INCOMPLETE/u,
      /Manual Retry after terminal observation needs a new invocation/u,
      /does not reconnect automatically/u,
    ],
  };

  for (const [command, patterns] of Object.entries(expectations)) {
    const result = await runCommand([
      ...command.split(" "),
      "--json",
      "--help",
    ]);

    assert.equal(result.code, 0, `${command}: ${result.stderr}`);
    assert.equal(result.stderr, "", command);
    const normalized = result.stdout.replace(/\s+/gu, " ");
    for (const pattern of patterns) assert.match(normalized, pattern);
    assert.match(result.stdout, /Inputs:/u);
    assert.match(result.stdout, /Options:/u);
    assert.match(normalized, /help stays human text/iu);
    assert.equal(result.stdout.startsWith("{"), false);
  }
});

test("daemon help explains attached foreground operation", async () => {
  const namespace = await runCommand(["daemon", "--json", "--help"]);

  assert.equal(namespace.code, 0, namespace.stderr);
  assert.equal(namespace.stderr, "");
  assert.match(namespace.stdout, /attached foreground Queue daemon/u);
  assert.match(namespace.stdout, /never self-daemonizes/u);
  assert.match(namespace.stdout, /does not install the Startup adapter/u);
  assert.match(namespace.stdout, /Operational output is stable JSON/u);
  assert.equal(namespace.stdout.startsWith("{"), false);

  const run = await runCommand(["daemon", "run", "--help", "--json"]);
  const normalized = run.stdout.replace(/\s+/gu, " ");

  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.stderr, "");
  assert.match(normalized, /No positional inputs/u);
  assert.match(normalized, /stays attached until SIGINT or SIGTERM/u);
  assert.match(normalized, /never self-daemonizes/u);
  assert.match(normalized, /does not install or use the Startup adapter/u);
  assert.match(normalized, /loads Host configuration once at startup/u);
  assert.match(
    normalized,
    /second daemon for the same Queue installation fails/u,
  );
  assert.match(run.stdout, /help stays human text/u);
  assert.equal(run.stdout.startsWith("{"), false);
});

test("Startup adapter help explains verified control and safe removal", async () => {
  const expectations: Readonly<Record<string, readonly RegExp[]>> = {
    startup: [
      /optional user-level Startup adapter/u,
      /macOS launchd or Linux systemd/u,
      /Other platforms use 'daemon run'/u,
      /durable Queue state/u,
      /Operational output is stable JSON/u,
    ],
    "startup status": [
      /No positional inputs/u,
      /owner-private generated manifest/u,
      /bounded structured/u,
      /without service control, file replacement, or raw manager output/u,
      /Queue availability is observed independently/u,
      /foreground and disagreeing ownership remain explicit/u,
      /Queue is unavailable or recovering/u,
    ],
    "startup start": [
      /No positional inputs/u,
      /Only macOS and Linux support this operation/u,
      /other platforms use attached 'omqueue daemon run'/u,
      /installs or converges/u,
      /never self-daemonizes/u,
      /current user's launchd or systemd service/u,
      /ready Queue protocol to agree/u,
      /up to 60 seconds/u,
      /matching running service is not restarted/u,
      /without cancelling active Attempts or deleting durable Queue state/u,
      /foreground daemon owns the Queue installation/u,
    ],
    "startup restart": [
      /No positional inputs/u,
      /installed adapter-owned Queue daemon/u,
      /Only macOS and Linux support this operation/u,
      /other platforms use attached 'omqueue daemon run'/u,
      /preserves durable Queue state/u,
      /does not cancel active Attempts/u,
      /does not rewrite the manifest or Host configuration/u,
      /missing integration or manifest drift is rejected/iu,
      /foreground daemon is not restarted/u,
    ],
    "startup remove": [
      /No positional inputs/u,
      /Only macOS and Linux support this operation/u,
      /other platforms use attached 'omqueue daemon run'/u,
      /active Attempt blockers on this Diagnostic page/u,
      /Default 50 blockers; capped at 200/u,
      /cursor is bound to the Queue owner, effective limit, and blocker set/u,
      /refuses before effects while any Attempt is active/u,
      /unavailable Queue fails closed/u,
      /does not cancel Attempts/u,
      /Host configuration, SQLite, Jobs, Attempts, artifacts/u,
    ],
  };

  for (const [command, patterns] of Object.entries(expectations)) {
    const result = await runCommand([
      ...command.split(" "),
      "--json",
      "--help",
    ]);

    assert.equal(result.code, 0, `${command}: ${result.stderr}`);
    assert.equal(result.stderr, "", command);
    const normalized = result.stdout.replace(/\s+/gu, " ");
    for (const pattern of patterns) assert.match(normalized, pattern);
    assert.match(result.stdout, /Inputs:/u);
    assert.match(result.stdout, /Options:/u);
    assert.match(result.stdout, /help stays human text/u);
    assert.equal(result.stdout.startsWith("{"), false);
  }
});

test("Host configuration help distinguishes validation and atomic application", async () => {
  const expectations: Readonly<Record<string, readonly RegExp[]>> = {
    config: [
      /strict version 1 JSON/u,
      /config\.json/u,
      /validation never writes/iu,
      /application atomically replaces/iu,
      /does not live-reload or implicitly restart/u,
    ],
    "config validate": [
      /Exactly one positional input/u,
      /Host configuration document to read/u,
      /strict UTF-8 JSON/u,
      /configVersion must be 1/u,
      /all version 1 fields are required/u,
      /positive safe integers/u,
      /does not write Host configuration/u,
      /does not .*contact or start the Queue/u,
    ],
    "config apply": [
      /Exactly one positional input/u,
      /Host configuration document to validate and apply/u,
      /config\.json/u,
      /private temporary file and atomic replacement/u,
      /byte-identical canonical content leaves the file unchanged/iu,
      /neither live-reloads nor implicitly restarts/u,
      /startup restart/u,
      /stop and rerun 'omqueue daemon run'/u,
    ],
  };

  for (const [command, patterns] of Object.entries(expectations)) {
    const result = await runCommand([
      ...command.split(" "),
      "--help",
      "--json",
    ]);

    assert.equal(result.code, 0, `${command}: ${result.stderr}`);
    assert.equal(result.stderr, "", command);
    const normalized = result.stdout.replace(/\s+/gu, " ");
    for (const pattern of patterns) assert.match(normalized, pattern);
    assert.match(result.stdout, /Inputs:/u);
    assert.match(result.stdout, /Options:/u);
    assert.match(result.stdout, /help stays human text/u);
    assert.equal(result.stdout.startsWith("{"), false);
  }
});

test("watch help explains acknowledged replay and live stream semantics", async () => {
  const result = await runCommand(["watch", "--help", "--json"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(
    result.stdout,
    /dedicated acknowledged live Queue-event stream/u,
  );
  assert.match(result.stdout, /No positional inputs\./u);
  assert.match(
    result.stdout,
    /catch-up or\s+a prior watch event or heartbeat frame/u,
  );
  assert.match(result.stdout, /reconnect with the last confirmed cursor/u);
  assert.match(
    result.stdout,
    /retained events in ascending order, then live events/u,
  );
  assert.match(result.stdout, /heartbeat every five seconds/u);
  assert.match(result.stdout, /CLI acknowledges each event after writing it/u);
  assert.doesNotMatch(result.stdout, /--ack/u);
  assert.equal(result.stdout.startsWith("{"), false);
});

test("event namespace help routes finite catch-up and live watch correctly", async () => {
  const result = await runCommand(["event", "--help", "--json"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /Required command:\s+catch-up/u);
  assert.match(result.stdout, /omqueue event catch-up --help/u);
  assert.match(result.stdout, /omqueue watch --help/u);
  assert.doesNotMatch(result.stdout, /event watch/u);
  assert.equal(result.stdout.startsWith("{"), false);
});

test("event catch-up help explains retained finite page and cursor semantics", async () => {
  const result = await runCommand(["event", "catch-up", "--json", "--help"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /finite page of retained Queue events/u);
  assert.match(result.stdout, /ascending durable sequence order/u);
  assert.match(result.stdout, /Default 50; capped at 200/u);
  assert.match(result.stdout, /oldest retained event/u);
  assert.match(result.stdout, /cursor is bound\s+to the effective limit/u);
  assert.match(
    result.stdout,
    /same returned cursor\s+may start top-level 'watch'/u,
  );
  assert.match(result.stdout, /freezes the\s+catch-up window/u);
  assert.match(result.stdout, /30 days or 250,000 events/u);
  assert.match(result.stdout, /resynchronize\s+current Queue state/u);
  assert.match(
    result.stdout,
    /Use 'omqueue watch' for a\s+continuing live stream/u,
  );
  assert.equal(result.stdout.startsWith("{"), false);
});

test("everyday discovery and logs help explain presets, unchanged structured data and observation boundaries", async () => {
  for (const [name, patterns] of [
    [
      "jobs",
      [
        /25/u,
        /queued,running,retry_wait,cancel_requested,unknown/u,
        /--all/u,
        /one bounded/u,
        /job list/u,
      ],
    ],
    [
      "schedules",
      [
        /enabled/u,
        /--all/u,
        /archived/u,
        /one bounded/u,
        /next-fire/u,
        /schedule list/u,
      ],
    ],
    [
      "logs",
      [
        /Ctrl-C stops observation/u,
        /not execution/u,
        /NDJSON/u,
        /unknown/u,
        /business success/u,
      ],
    ],
  ] as const) {
    const result = await runCommand([name, "--json", "--help"]);
    assert.equal(result.code, 0, result.stderr);
    const normalized = result.stdout.replace(/\s+/gu, " ");
    for (const pattern of patterns) assert.match(normalized, pattern);
  }
});

const offlineHelpCommands = [
  ["run"],
  ["jobs"],
  ["schedules"],
  ["logs"],
  ["completion"],
  ["web"],
  ["status"],
  ["check"],
  ["watch"],
  ["event"],
  ["event", "catch-up"],
  ["definition"],
  ["definition", "apply"],
  ["definition", "enable"],
  ["definition", "disable"],
  ["definition", "archive"],
  ["definition", "restore"],
  ["definition", "inspect"],
  ["definition", "list"],
  ["definition", "revisions"],
  ["definition", "readiness"],
  ["definition", "export"],
  ["schedule"],
  ["schedule", "apply"],
  ["schedule", "edit"],
  ["schedule", "enable"],
  ["schedule", "disable"],
  ["schedule", "archive"],
  ["schedule", "restore"],
  ["schedule", "inspect"],
  ["schedule", "list"],
  ["schedule", "revisions"],
  ["schedule", "export"],
  ["trigger"],
  ["job"],
  ["job", "list"],
  ["job", "inspect"],
  ["job", "cancel"],
  ["job", "retry"],
  ["job", "execution-hold"],
  ["job", "execution-hold", "release"],
  ["output"],
  ["output", "read"],
  ["output", "follow"],
  ["daemon"],
  ["daemon", "run"],
  ["startup"],
  ["startup", "status"],
  ["startup", "start"],
  ["startup", "restart"],
  ["startup", "remove"],
  ["config"],
  ["config", "validate"],
  ["config", "apply"],
] as const;

test("covered help does not create unavailable Queue roots", async () => {
  const parent = await mkdtemp(join(tmpdir(), "omqueue-help-offline-"));
  const roots = {
    HOME: join(parent, "unavailable-home"),
    XDG_CONFIG_HOME: join(parent, "unavailable-config"),
    XDG_STATE_HOME: join(parent, "unavailable-state"),
    XDG_RUNTIME_DIR: join(parent, "unavailable-runtime"),
  };

  try {
    for (const command of offlineHelpCommands) {
      const result = await runCommand([...command, "--help", "--json"], roots);

      assert.equal(result.code, 0, `${command.join(" ")}: ${result.stderr}`);
      assert.equal(result.stderr, "");
      assert.match(result.stdout, /^\S/u);
      assert.equal(result.stdout.startsWith("{"), false);
    }

    for (const path of Object.values(roots)) {
      await assert.rejects(stat(path), { code: "ENOENT" });
    }
  } finally {
    await rm(parent, REMOVE_TREE);
  }
});

test("covered help does not contact an available Queue socket", async () => {
  const parent = await mkdtemp(join(tmpdir(), "omqueue-help-socket-"));
  const runtimeHome = join(parent, "runtime");
  const runtimeRoot = join(runtimeHome, "omqueue");
  const socketPath = join(runtimeRoot, "queue.sock");
  await mkdir(runtimeRoot, { recursive: true, mode: 0o700 });

  let connectionCount = 0;
  const server = createServer((socket) => {
    connectionCount += 1;
    socket.destroy();
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, () => {
      server.off("error", reject);
      resolve();
    });
  });

  const roots = {
    HOME: join(parent, "unavailable-home"),
    XDG_CONFIG_HOME: join(parent, "unavailable-config"),
    XDG_STATE_HOME: join(parent, "unavailable-state"),
    XDG_RUNTIME_DIR: runtimeHome,
  };
  try {
    for (const command of offlineHelpCommands) {
      const result = await runCommand([...command, "--help", "--json"], roots);

      assert.equal(result.code, 0, `${command.join(" ")}: ${result.stderr}`);
      assert.equal(result.stderr, "");
    }
    assert.equal(connectionCount, 0);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(parent, REMOVE_TREE);
  }
});

test("stdout failures other than EPIPE remain visible", async () => {
  const result = await new Promise<CommandResult>((resolve, reject) => {
    const script = `
      await import(${JSON.stringify(pathToFileURL(cliPath).href)});
      process.stdout.emit(
        "error",
        Object.assign(new Error("controlled stdout failure"), { code: "EIO" }),
      );
    `;
    const child = spawn(
      process.execPath,
      ["--input-type=module", "--eval", script],
      {
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => (stdout += chunk));
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolve({ code, stdout, stderr }));
  });

  assert.equal(result.code, 1);
  assert.match(result.stderr, /controlled stdout failure/u);
  assert.match(result.stderr, /code: 'EIO'/u);
});

test("invalid commands direct humans to short contextual help", async () => {
  const human = await runCommand(["job", "unsupported"]);

  assert.equal(human.code, 2);
  assert.equal(human.stdout, "");
  assert.equal(
    human.stderr,
    "CLI_USAGE_INVALID: Invalid OMQueue command.\n" +
      "Next action: Run 'omqueue job --help' and retry with a supported command.\n",
  );
  assert.equal(human.stderr.includes('"usage"'), false);

  const json = await runCommand(["job", "unsupported", "--json"]);
  assert.equal(json.code, 2);
  const body = JSON.parse(json.stderr) as {
    readonly error: {
      readonly code: string;
      readonly evidence: Readonly<Record<string, unknown>>;
      readonly nextAction: string;
    };
  };
  assert.equal(body.error.code, "CLI_USAGE_INVALID");
  assert.deepEqual(body.error.evidence, {});
  assert.equal(body.error.nextAction.includes("omqueue job --help"), true);
});
