import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { runForegroundDaemon } from "../src/daemon.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
} from "../src/host-config.js";
import {
  parseQuickRunIntent,
  quickRunDefinitionDocument,
  QuickRunInteractions,
  submitQuickRun,
  submitQuickRunSubmission,
  type QuickRunIntent,
} from "../src/quick-run.js";
import {
  QUICK_RUN_PACKAGE_MARKER,
  parseQuickRunTriggerInput,
  quickRunCommandEnvironment,
} from "../src/quick-run-launcher.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionArchive,
  requestQueueDefinitionDisable,
  requestQueueDefinitionInspect,
  requestQueueJobInspect,
  requestQueueJobList,
  requestQueueScheduleInspect,
} from "../src/protocol.js";
import { QueueDiagnosticError } from "../src/diagnostic.js";

type Installation = {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly restart: (
    configure?: (configuration: typeof DEFAULT_HOST_CONFIGURATION) => void,
  ) => Promise<void>;
  readonly pause: () => Promise<void>;
  readonly stop: () => Promise<void>;
};

async function installation(
  configure?: (configuration: typeof DEFAULT_HOST_CONFIGURATION) => void,
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-quick-run-"));
  const home = join(root, "home");
  const config = join(root, "config");
  const state = join(root, "state");
  const runtime = join(root, "runtime");
  await Promise.all([home, config, state, runtime].map((path) => mkdir(path)));
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: config,
    XDG_STATE_HOME: state,
    XDG_RUNTIME_DIR: runtime,
  };
  const host = structuredClone(DEFAULT_HOST_CONFIGURATION);
  configure?.(host);
  await applyHostConfiguration(JSON.stringify(host), env);
  let controller: AbortController;
  let daemon: Promise<void>;
  const start = async (): Promise<void> => {
    controller = new AbortController();
    let ready!: () => void;
    const readyPromise = new Promise<void>((resolve) => (ready = resolve));
    daemon = runForegroundDaemon({
      env,
      stopSignal: controller.signal,
      onReady: ready,
    });
    await readyPromise;
  };
  await start();
  const pause = async (): Promise<void> => {
    controller.abort();
    await daemon;
  };
  return {
    root,
    env,
    restart: async (configureRestart) => {
      await pause();
      const restartedHost = structuredClone(DEFAULT_HOST_CONFIGURATION);
      configureRestart?.(restartedHost);
      await applyHostConfiguration(JSON.stringify(restartedHost), env);
      await start();
    },
    pause,
    stop: async () => {
      await pause();
      await rm(root, { recursive: true, force: true });
    },
  };
}

function intent(
  root: string,
  overrides: Partial<QuickRunIntent> = {},
): QuickRunIntent {
  return {
    interactionId: randomUUID(),
    executable: "/usr/bin/true",
    argv: [],
    cwd: root,
    ...overrides,
  };
}

async function waitForTerminal(
  env: NodeJS.ProcessEnv,
  jobId: string,
): Promise<void> {
  for (let count = 0; count < 200; count += 1) {
    const state = (await requestQueueJobInspect(env, jobId)).job.state;
    if (["succeeded", "failed", "cancelled", "unknown"].includes(state)) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  assert.fail(`Job ${jobId} did not become terminal.`);
}

test("packaged Quick Run launcher rejects unsupported fields and forwards direct argv, UTF-8 stdin, cwd, and only canonical environment", async (t) => {
  assert.throws(
    () =>
      parseQuickRunTriggerInput({
        executable: "/bin/true",
        argv: [],
        cwd: "/",
        environment: {},
      }),
    /unsupported field 'environment'/u,
  );
  assert.throws(
    () =>
      parseQuickRunIntent({
        interactionId: randomUUID(),
        executable: "/bin/true",
        argv: [],
        cwd: "/",
        secrets: [],
      }),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "WEB_QUICK_RUN_INTENT_INVALID",
  );
  const root = await mkdtemp(join(tmpdir(), "omqueue-quick-run-launcher-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const target = join(root, "target.mjs");
  await writeFile(
    target,
    `let input = ""; for await (const chunk of process.stdin) input += chunk; console.log(JSON.stringify({ argv: process.argv.slice(2), cwd: process.cwd(), input, env: process.env }));`,
    "utf8",
  );
  const launcher = fileURLToPath(
    new URL("../src/quick-run-launcher.js", import.meta.url),
  );
  const sourceEnvironment: NodeJS.ProcessEnv = {
    HOME: root,
    USER: "quick-run-user",
    LOGNAME: "quick-run-user",
    PATH: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    OMQUEUE_JOB_ID: "job-test",
    OMQUEUE_ATTEMPT_ID: "attempt-test",
    OMQUEUE_DEFINITION_ID: "definition-test",
    OMQUEUE_DEFINITION_REVISION: "1",
    OMQUEUE_RESULT_PATH: join(root, "result"),
    OMQUEUE_TEMP_DIR: root,
    TMPDIR: root,
    TMP: root,
    TEMP: root,
    SHOULD_NOT_FORWARD: "private-client-value",
  };
  assert.equal(
    Object.keys(quickRunCommandEnvironment(sourceEnvironment)).length,
    13,
  );
  const child = spawn(process.execPath, [launcher, QUICK_RUN_PACKAGE_MARKER], {
    env: sourceEnvironment,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const output: Buffer[] = [];
  const errors: Buffer[] = [];
  child.stdout.on("data", (chunk: Buffer) => output.push(chunk));
  child.stderr.on("data", (chunk: Buffer) => errors.push(chunk));
  child.stdin.end(
    JSON.stringify({
      executable: process.execPath,
      argv: [target, "literal *", ""],
      cwd: root,
      stdin: "Olá, Queue!",
    }),
  );
  const code = await new Promise<number | null>((resolve) =>
    child.once("close", resolve),
  );
  assert.equal(code, 0, Buffer.concat(errors).toString("utf8"));
  const observed = JSON.parse(Buffer.concat(output).toString("utf8")) as {
    argv: string[];
    cwd: string;
    input: string;
    env: Record<string, string>;
  };
  assert.deepEqual(observed.argv, ["literal *", ""]);
  assert.equal(observed.cwd, await realpath(root));
  assert.equal(observed.input, "Olá, Queue!");
  assert.equal(observed.env.SHOULD_NOT_FORWARD, undefined);
  assert.equal(observed.env.OMQUEUE_JOB_ID, "job-test");
});

test("packaged Quick Run launcher keeps a fast non-reading Command's exit outcome when it closes stdin early", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omqueue-quick-run-epipe-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const launcher = fileURLToPath(
    new URL("../src/quick-run-launcher.js", import.meta.url),
  );
  const environment: NodeJS.ProcessEnv = {
    HOME: root,
    USER: "quick-run-user",
    LOGNAME: "quick-run-user",
    PATH: "/usr/bin:/bin",
    OMQUEUE_JOB_ID: "job-test",
    OMQUEUE_ATTEMPT_ID: "attempt-test",
    OMQUEUE_DEFINITION_ID: "definition-test",
    OMQUEUE_DEFINITION_REVISION: "1",
    OMQUEUE_RESULT_PATH: join(root, "result"),
    OMQUEUE_TEMP_DIR: root,
    TMPDIR: root,
    TMP: root,
    TEMP: root,
  };
  // Input far larger than any pipe buffer guarantees the Command exits before
  // the launcher can finish writing it, so the write observes EPIPE.
  const largeInput = "x".repeat(4 * 1024 * 1024);
  const cases = [
    { expectedCode: 0, stdin: largeInput },
    { expectedCode: 3, stdin: largeInput },
    // The observed Linux incident: no --stdin, so the launcher only ends the
    // pipe while a fast Command exits.
    { expectedCode: 0, stdin: undefined },
  ];
  for (const { expectedCode, stdin } of cases) {
    const child = spawn(
      process.execPath,
      [launcher, QUICK_RUN_PACKAGE_MARKER],
      { env: environment, stdio: ["pipe", "pipe", "pipe"] },
    );
    const output: Buffer[] = [];
    const errors: Buffer[] = [];
    child.stdout.on("data", (chunk: Buffer) => output.push(chunk));
    child.stderr.on("data", (chunk: Buffer) => errors.push(chunk));
    child.stdin.end(
      JSON.stringify({
        executable: process.execPath,
        argv: [
          "-e",
          `process.stdout.write("fast-ok\\n"); process.exit(${expectedCode});`,
        ],
        cwd: root,
        ...(stdin === undefined ? {} : { stdin }),
      }),
    );
    const code = await new Promise<number | null>((resolve) =>
      child.once("close", resolve),
    );
    const stderr = Buffer.concat(errors).toString("utf8");
    assert.equal(code, expectedCode, stderr);
    assert.equal(stderr, "");
    assert.equal(Buffer.concat(output).toString("utf8"), "fast-ok\n");
  }
});

test("Quick Run provisions, reuses, reconciles, preserves lifecycle boundaries, keys, limits, Labels, and Idempotency", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const acceptedJobIds = new Set<string>();
  const firstIntent = intent(current.root, { label: "First Quick Run" });
  const first = await submitQuickRun(current.env, firstIntent);
  acceptedJobIds.add(first.job.jobId);
  assert.equal(first.provisioning.created, true);
  assert.equal(first.provisioning.enabled, true);
  assert.equal(first.definition.status, "enabled");
  assert.deepEqual(
    first.definition.resourceLimits,
    DEFAULT_HOST_CONFIGURATION.resources,
  );
  assert.deepEqual(first.definition.retryPolicy, { maxAttempts: 1 });
  assert.equal(first.definition.executionTimeoutMs, null);
  assert.equal(first.job.label, "First Quick Run");
  const replay = await submitQuickRun(current.env, firstIntent);
  assert.equal(replay.job.jobId, first.job.jobId);
  assert.equal(replay.definition.definitionId, first.definition.definitionId);

  await current.restart();
  const restart = await submitQuickRun(current.env, intent(current.root));
  acceptedJobIds.add(restart.job.jobId);
  assert.equal(restart.definition.definitionId, first.definition.definitionId);
  assert.notEqual(restart.job.jobId, first.job.jobId);

  const drifted = await requestQueueDefinitionInspect(
    current.env,
    first.definition.definitionId,
  );
  await requestQueueDefinitionApply(current.env, {
    ...quickRunDefinitionDocument(),
    definitionId: drifted.definitionId,
    baseRevision: drifted.currentRevision,
    command: {
      ...drifted.command,
      arguments: ["/relocated/launcher.js", QUICK_RUN_PACKAGE_MARKER],
    },
  });
  const reconciled = await submitQuickRun(current.env, intent(current.root));
  acceptedJobIds.add(reconciled.job.jobId);
  assert.equal(
    reconciled.definition.definitionId,
    first.definition.definitionId,
  );
  assert.equal(reconciled.provisioning.reconciled, true);
  assert.deepEqual(
    reconciled.definition.command,
    quickRunDefinitionDocument().command,
  );

  const keyed = await submitQuickRun(
    current.env,
    intent(current.root, { concurrencyKey: "database" }),
  );
  acceptedJobIds.add(keyed.job.jobId);
  assert.notEqual(keyed.definition.definitionId, first.definition.definitionId);
  assert.equal(keyed.definition.concurrencyKey, "database");

  const markerRemoved = await requestQueueDefinitionInspect(
    current.env,
    first.definition.definitionId,
  );
  await requestQueueDefinitionApply(current.env, {
    ...quickRunDefinitionDocument(),
    definitionId: markerRemoved.definitionId,
    baseRevision: markerRemoved.currentRevision,
    command: {
      ...markerRemoved.command,
      arguments: [
        markerRemoved.command.arguments[0] as string,
        "marker-removed",
      ],
    },
  });
  const replacement = await submitQuickRun(current.env, intent(current.root));
  acceptedJobIds.add(replacement.job.jobId);
  assert.notEqual(
    replacement.definition.definitionId,
    first.definition.definitionId,
  );
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        current.env,
        first.definition.definitionId,
      )
    ).command.arguments[1],
    "marker-removed",
  );

  await requestQueueDefinitionArchive(
    current.env,
    replacement.definition.definitionId,
  );
  const afterArchive = await submitQuickRun(current.env, intent(current.root));
  acceptedJobIds.add(afterArchive.job.jobId);
  assert.notEqual(
    afterArchive.definition.definitionId,
    replacement.definition.definitionId,
  );
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        current.env,
        replacement.definition.definitionId,
      )
    ).status,
    "archived",
  );
  for (const jobId of acceptedJobIds) {
    await waitForTerminal(current.env, jobId);
  }
});

test("Quick Run schedules exact, relative, and cron commands through managed Definition and ordinary Schedule boundaries", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const cases = [
    {
      timing: { mode: "at" as const, at: "2032-01-02T03:04:00Z" },
      timeZone: "UTC",
      latePolicy: "skip" as const,
    },
    {
      timing: {
        mode: "relative" as const,
        delay: "1.25",
        unit: "hours" as const,
      },
      timeZone: "America/Sao_Paulo",
      latePolicy: "fire_once" as const,
    },
    {
      timing: { mode: "cron" as const, cron: "0 9 * * 1-5" },
      timeZone: "America/New_York",
      latePolicy: "skip" as const,
    },
  ];
  let managedDefinitionId: string | undefined;
  for (const [index, schedule] of cases.entries()) {
    const quickRunIntent = intent(current.root, {
      label: `Scheduled command ${index}`,
      ...schedule,
      enable: true,
    });
    const interactions = new QuickRunInteractions(
      10,
      () => new Date("2030-01-01T00:00:30.001Z"),
    );
    const interaction = interactions.bind(quickRunIntent);
    const result = await submitQuickRunSubmission(
      current.env,
      quickRunIntent,
      undefined,
      {},
      interaction,
    );
    assert.equal(result.outcome, "schedule_applied_and_enabled");
    assert.equal(result.schedule.status, "disabled");
    assert.equal(result.definition.status, "enabled");
    managedDefinitionId ??= result.definition.definitionId;
    assert.equal(result.definition.definitionId, managedDefinitionId);
    const inspection = await requestQueueScheduleInspect(
      current.env,
      result.schedule.scheduleId,
    );
    assert.equal(inspection.definitionId, managedDefinitionId);
    assert.equal(inspection.label, `Scheduled command ${index}`);
    assert.equal(inspection.latePolicy, schedule.latePolicy);
    assert.deepEqual(inspection.triggerInput, {
      executable: "/usr/bin/true",
      argv: [],
      cwd: current.root,
    });
    assert.equal(inspection.status, "enabled");
    if (schedule.timing.mode === "relative") {
      assert.equal(
        result.relativeConversion?.convertedAt,
        "2030-01-01T01:16:00.000Z",
      );
      assert.equal(inspection.at, result.relativeConversion?.convertedAt);
    }
    const replay = await submitQuickRunSubmission(
      current.env,
      quickRunIntent,
      undefined,
      {},
      interaction,
    );
    if (replay.outcome === "job_accepted")
      assert.fail("expected Schedule replay");
    assert.equal(replay.schedule.scheduleId, result.schedule.scheduleId);
    assert.equal(replay.schedule.revision, result.schedule.revision);
  }
});

test("Quick Run reports durable disabled Schedule evidence when explicit enablement fails", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const quickRunIntent = intent(current.root, {
    timing: { mode: "at", at: "2032-01-02T03:04:00Z" },
    timeZone: "UTC",
    latePolicy: "fire_once",
    enable: true,
  });
  const interaction = new QuickRunInteractions().bind(quickRunIntent);
  const result = await submitQuickRunSubmission(
    current.env,
    quickRunIntent,
    undefined,
    {
      afterScheduleApply: async () => {
        await requestQueueDefinitionDisable(
          current.env,
          interaction.scheduleApply === undefined
            ? assert.fail("Schedule apply must be retained before the seam.")
            : (
                await requestQueueScheduleInspect(
                  current.env,
                  interaction.scheduleApply.scheduleId,
                )
              ).definitionId,
        );
      },
    },
    interaction,
  );
  assert.equal(result.outcome, "partial_success");
  if (result.outcome !== "partial_success") assert.fail("expected partial");
  assert.equal(result.schedule.status, "disabled");
  assert.equal(
    result.enableDiagnostic?.code,
    "SCHEDULE_DEFINITION_NOT_ENABLED",
  );
  const durable = await requestQueueScheduleInspect(
    current.env,
    result.schedule.scheduleId,
  );
  assert.equal(durable.status, "disabled");
  assert.equal(durable.currentRevision, result.schedule.revision);
});

test("Quick Run keeps ambiguous enable transport unavailable instead of claiming disabled partial success", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const quickRunIntent = intent(current.root, {
    timing: { mode: "at", at: "2032-01-02T03:04:00Z" },
    timeZone: "UTC",
    latePolicy: "skip",
    enable: true,
  });
  const interaction = new QuickRunInteractions().bind(quickRunIntent);
  await assert.rejects(
    submitQuickRunSubmission(
      current.env,
      quickRunIntent,
      undefined,
      { afterScheduleApply: current.pause },
      interaction,
    ),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE",
  );

  await current.restart();
  const apply = interaction.scheduleApply;
  assert.ok(apply !== undefined);
  const durable = await requestQueueScheduleInspect(
    current.env,
    apply.scheduleId,
  );
  assert.equal(durable.status, "disabled");
});

test("Quick Run rejects unsupported finite repetition and incomplete scheduling before Queue effects", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const before = await requestQueueJobList(current.env, 100);
  assert.throws(
    () =>
      parseQuickRunIntent({
        ...intent(current.root),
        repeat: { count: 3, everyMinutes: 5 },
      }),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "WEB_QUICK_RUN_INTENT_INVALID",
  );
  assert.throws(
    () =>
      parseQuickRunIntent({
        ...intent(current.root),
        timing: { mode: "cron", cron: "@daily" },
        timeZone: "UTC",
        latePolicy: "skip",
        enable: true,
      }),
    QueueDiagnosticError,
  );
  const after = await requestQueueJobList(current.env, 100);
  assert.equal(after.jobs.length, before.jobs.length);
});

test("Quick Run fails closed for observed duplicates and permits one selected late-race interaction before later refusal", async (t) => {
  const current = await installation();
  t.after(current.stop);
  // Gate each invocation by identity, not by which discovery reply arrives
  // first: concurrent replies may arrive in either order.
  const deferred = () => {
    let resolve!: () => void;
    const promise = new Promise<void>((done) => (resolve = done));
    return { promise, resolve };
  };
  const firstDiscovered = deferred();
  const secondDiscovered = deferred();
  const firstSelected = deferred();
  const releaseFirstDiscovery = deferred();
  const releaseSecondDiscovery = deferred();
  const releaseFirstSelection = deferred();
  const first = submitQuickRun(current.env, intent(current.root), undefined, {
    afterDiscovery: async () => {
      firstDiscovered.resolve();
      await releaseFirstDiscovery.promise;
    },
    afterSelection: async () => {
      firstSelected.resolve();
      await releaseFirstSelection.promise;
    },
  });
  const second = submitQuickRun(current.env, intent(current.root), undefined, {
    afterDiscovery: async () => {
      secondDiscovered.resolve();
      await releaseSecondDiscovery.promise;
    },
  });
  await Promise.all([firstDiscovered.promise, secondDiscovered.promise]);
  releaseFirstDiscovery.resolve();
  await firstSelected.promise;
  releaseSecondDiscovery.resolve();
  await assert.rejects(
    second,
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "QUICK_RUN_MANAGED_DEFINITION_AMBIGUOUS" &&
      String(error.diagnostic.evidence.candidateDefinitionIds).includes(","),
  );
  releaseFirstSelection.resolve();
  const accepted = await first;
  assert.ok(accepted.job.jobId);
  await waitForTerminal(current.env, accepted.job.jobId);
  await assert.rejects(
    submitQuickRun(current.env, intent(current.root)),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "QUICK_RUN_MANAGED_DEFINITION_AMBIGUOUS" &&
      /archive all but one/u.test(error.diagnostic.nextAction),
  );
});

test("Quick Run refuses enabled managed Definitions after loaded Host ceilings drift lower", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const accepted = await submitQuickRun(current.env, intent(current.root));
  await waitForTerminal(current.env, accepted.job.jobId);
  const before = await requestQueueJobList(current.env, 100);

  await current.restart((configuration) => {
    (
      configuration.resources as { attemptOutputBytes: number }
    ).attemptOutputBytes = 1024;
  });
  await assert.rejects(
    submitQuickRun(current.env, intent(current.root)),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "DEFINITION_NOT_READY" &&
      error.diagnostic.readiness?.ready === false &&
      error.diagnostic.evidence.status === "enabled",
  );
  const after = await requestQueueJobList(current.env, 100);
  assert.equal(after.jobs.length, before.jobs.length);
});

test("Quick Run preserves existing readiness failure and creates no Job under lower Host ceilings", async (t) => {
  const current = await installation((configuration) => {
    (
      configuration.resources as { triggerInputBytes: number }
    ).triggerInputBytes = 1024;
  });
  t.after(current.stop);
  await assert.rejects(
    submitQuickRun(current.env, intent(current.root)),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "DEFINITION_NOT_READY",
  );
});
