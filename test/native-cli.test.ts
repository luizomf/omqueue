import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import {
  chmod,
  mkdir,
  mkdtemp,
  realpath,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { connect, createServer } from "node:net";
import type { QueueDiagnostic } from "../src/diagnostic.js";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { runForegroundDaemon } from "../src/daemon.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
} from "../src/host-config.js";
import {
  PROTOCOL_FRAME_BYTES,
  requestQueueDefinitionApply,
  requestQueueDefinitionDisable,
  requestQueueDefinitionEnable,
  requestQueueDefinitionList,
  requestQueueJobCancel,
  requestQueueJobInspect,
  requestQueueJobList,
  requestQueueScheduleApply,
  requestQueueScheduleArchive,
  requestQueueScheduleEnable,
  requestQueueScheduleInspect,
  requestQueueScheduleList,
  requestQueueTrigger,
} from "../src/protocol.js";
import {
  quickRunDefinitionDocument,
  type QuickRunResult,
  type QuickRunScheduleResult,
} from "../src/quick-run.js";
import { REMOVE_TREE } from "./remove-tree.js";

const cliPath = fileURLToPath(new URL("../src/bin.js", import.meta.url));

async function installation() {
  const root = await realpath(await mkdtemp(join(tmpdir(), "omq-cli-")));
  const env = {
    ...process.env,
    HOME: join(root, "home"),
    XDG_CONFIG_HOME: join(root, "config"),
    XDG_STATE_HOME: join(root, "state"),
    XDG_RUNTIME_DIR: join(root, "runtime"),
  };
  for (const path of [
    env.HOME,
    env.XDG_CONFIG_HOME,
    env.XDG_STATE_HOME,
    env.XDG_RUNTIME_DIR,
  ])
    await mkdir(path, { mode: 0o700 });
  await applyHostConfiguration(JSON.stringify(DEFAULT_HOST_CONFIGURATION), env);
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => {
    ready = resolve;
  });
  const daemon = runForegroundDaemon({
    env,
    stopSignal: controller.signal,
    onReady: ready,
  });
  await Promise.race([
    readyPromise,
    daemon.then(() => {
      throw new Error("Daemon stopped before ready");
    }),
  ]);
  return {
    root,
    env,
    async stop() {
      const jobs = await requestQueueJobList(env, 200);
      for (const job of jobs.jobs) {
        if (
          ["queued", "running", "retry_wait", "cancel_requested"].includes(
            job.state,
          )
        )
          await requestQueueJobCancel(env, job.jobId);
        await terminal(env, job.jobId);
      }
      controller.abort();
      await daemon;
      await rm(root, REMOVE_TREE);
    },
  };
}

async function command(
  env: NodeJS.ProcessEnv,
  cwd: string,
  args: readonly string[],
  stdin?: Uint8Array,
  imports: readonly string[] = [],
  closeStdin = true,
) {
  const child = spawn(process.execPath, [...imports, cliPath, ...args], {
    env,
    cwd,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const timer = setTimeout(() => child.kill("SIGKILL"), 15_000);
  child.once("close", () => clearTimeout(timer));
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  child.stdout.on("data", (chunk: Buffer) => stdout.push(chunk));
  child.stderr.on("data", (chunk: Buffer) => stderr.push(chunk));
  child.stdin.on("error", (error: NodeJS.ErrnoException) => {
    if (error.code !== "EPIPE") throw error;
  });
  if (closeStdin) child.stdin.end(stdin);
  const code = await new Promise<number | null>((resolve, reject) => {
    child.once("close", resolve);
    child.once("error", reject);
  });
  return {
    code,
    stdout: Buffer.concat(stdout).toString("utf8"),
    stderr: Buffer.concat(stderr).toString("utf8"),
    stdoutBytes: Buffer.concat(stdout),
    stderrBytes: Buffer.concat(stderr),
  };
}

async function proxyQueue(
  current: Awaited<ReturnType<typeof installation>>,
  hooks: {
    before?: (request: Record<string, unknown>) => Promise<void>;
    drop?: (request: Record<string, unknown>) => boolean;
    reply?: (request: Record<string, unknown>, response: Buffer) => Buffer;
  } = {},
) {
  const runtime = join(current.root, "p");
  const socketPath = join(runtime, "omqueue", "queue.sock");
  await mkdir(dirname(socketPath), { recursive: true, mode: 0o700 });
  const operations: string[] = [];
  const errors: unknown[] = [];
  const server = createServer({ allowHalfOpen: true }, (socket) => {
    const chunks: Buffer[] = [];
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.once("end", () => {
      void (async () => {
        const input = Buffer.concat(chunks);
        const request = JSON.parse(input.toString("utf8")) as Record<
          string,
          unknown
        >;
        operations.push(String(request.operation));
        await hooks.before?.(request);
        const response = await new Promise<Buffer>((resolve, reject) => {
          const upstream = connect(
            join(current.env.XDG_RUNTIME_DIR, "omqueue", "queue.sock"),
          );
          const received: Buffer[] = [];
          upstream.once("connect", () => upstream.end(input));
          upstream.on("data", (chunk: Buffer) => received.push(chunk));
          upstream.once("error", reject);
          upstream.once("close", () => resolve(Buffer.concat(received)));
        });
        if (hooks.drop?.(request) === true) socket.end();
        else socket.end(hooks.reply?.(request, response) ?? response);
      })().catch((error: unknown) => {
        errors.push(error);
        socket.destroy();
      });
    });
  });
  await new Promise<void>((resolve) => server.listen(socketPath, resolve));
  await chmod(socketPath, 0o600);
  return {
    env: { ...current.env, XDG_RUNTIME_DIR: runtime },
    operations,
    async stop() {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      assert.deepEqual(errors, []);
    },
  };
}

async function terminal(env: NodeJS.ProcessEnv, jobId: string) {
  for (let count = 0; count < 400; count += 1) {
    const inspection = await requestQueueJobInspect(env, jobId);
    if (
      ["succeeded", "failed", "cancelled", "unknown"].includes(
        inspection.job.state,
      )
    )
      return inspection;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  assert.fail("Job did not become terminal");
}

test("native run accepts literal command work, resolves PATH once, and reuses managed Definitions without inheriting client environment", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const bin = join(current.root, "bin");
  const working = join(current.root, "working");
  await mkdir(bin);
  await mkdir(working);
  await symlink(process.execPath, join(bin, "target-node"));
  const target = join(current.root, "target.mjs");
  await writeFile(
    target,
    `let input = ""; for await (const chunk of process.stdin) input += chunk; console.log(JSON.stringify({ argv: process.argv.slice(2), cwd: process.cwd(), input, path: process.env.PATH, unexpected: process.env.NATIVE_CLIENT_ONLY ?? null }));`,
  );
  const env = {
    ...current.env,
    PATH: bin,
    NATIVE_CLIENT_ONLY: "must-not-forward",
  };
  const args = [
    "run",
    "--cwd",
    "working",
    "--label",
    "--help",
    "--stdin",
    "--json",
    "--",
    "target-node",
    target,
    "--json",
    "--help",
    "--",
    "",
    "$(not-a-shell)",
    "a; b",
    "*",
  ];
  const submitted = await command(
    env,
    current.root,
    args,
    Buffer.from("Olá\0\nQueue"),
  );
  assert.equal(submitted.code, 0, submitted.stderr);
  const receipt = JSON.parse(submitted.stdout) as {
    ok: boolean;
    operation: string;
    result: QuickRunResult;
  };
  assert.equal(receipt.operation, "run");
  assert.equal(receipt.result.outcome, "job_accepted");
  assert.equal(receipt.result.job.label, "--help");
  assert.equal(receipt.result.job.state, "queued");
  assert.equal(receipt.result.provisioning.created, true);
  assert.deepEqual(
    receipt.result.definition.resourceLimits,
    DEFAULT_HOST_CONFIGURATION.resources,
  );
  assert.deepEqual(receipt.result.definition.retryPolicy, { maxAttempts: 1 });
  assert.equal(receipt.result.definition.executionTimeoutMs, null);
  const inspected = await terminal(current.env, receipt.result.job.jobId);
  assert.equal(inspected.job.state, "succeeded");
  assert.deepEqual(inspected.snapshot.triggerInput, {
    executable: join(bin, "target-node"),
    argv: args.slice(args.indexOf(target)),
    cwd: working,
    stdin: "Olá\0\nQueue",
  });
  const output = await command(current.env, current.root, [
    "output",
    "follow",
    receipt.result.job.jobId,
    "--raw",
  ]);
  assert.equal(output.code, 0, output.stderr);
  assert.deepEqual(JSON.parse(output.stdout), {
    argv: ["--json", "--help", "--", "", "$(not-a-shell)", "a; b", "*"],
    cwd: await realpath(working),
    input: "Olá\0\nQueue",
    path: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    unexpected: null,
  });
  const second = await command(
    env,
    current.root,
    args,
    Buffer.from("Olá\0\nQueue"),
  );
  assert.equal(second.code, 0, second.stderr);
  const repeated = (JSON.parse(second.stdout) as { result: QuickRunResult })
    .result;
  assert.notEqual(repeated.job.jobId, receipt.result.job.jobId);
  assert.notEqual(repeated.interactionId, receipt.result.interactionId);
  assert.equal(
    repeated.definition.definitionId,
    receipt.result.definition.definitionId,
  );
  assert.equal(repeated.provisioning.created, false);
  await terminal(current.env, repeated.job.jobId);
  assert.equal(
    (await requestQueueDefinitionList(current.env)).definitions.length,
    1,
  );
  assert.equal((await requestQueueJobList(current.env)).jobs.length, 2);
});

test("native run help is offline and stdin is opt-in with empty and BOM input preserved", async (t) => {
  const current = await installation();
  t.after(current.stop);
  for (const args of [
    ["run", "--stdin", "--help"],
    ["--json", "run", "--label", "--help", "--help"],
  ]) {
    const help = await command(
      { ...current.env, XDG_RUNTIME_DIR: join(current.root, "unavailable") },
      current.root,
      args,
      undefined,
      [],
      false,
    );
    assert.equal(help.code, 0, help.stderr);
    assert.match(help.stdout, /omqueue run/u);
    assert.match(help.stdout, /durable.*Secrets/u);
    assert.equal(help.stdout.startsWith("{"), false);
  }
  assert.equal(
    (await requestQueueDefinitionList(current.env)).definitions.length,
    0,
  );
  for (const input of [undefined, "", "\ufeffOlá\n"]) {
    const args = [
      "run",
      "--json",
      ...(input === undefined ? [] : ["--stdin"]),
      "--",
      process.execPath,
      "-e",
      "let text='';for await(const c of process.stdin)text+=c;process.stdout.write(JSON.stringify(text))",
    ];
    const saved = await command(
      current.env,
      current.root,
      args,
      input === undefined ? undefined : Buffer.from(input),
      [],
      input !== undefined,
    );
    assert.equal(saved.code, 0, saved.stderr);
    const result = (JSON.parse(saved.stdout) as { result: QuickRunResult })
      .result;
    const inspection = await terminal(current.env, result.job.jobId);
    const payload = inspection.snapshot.triggerInput as Record<string, unknown>;
    assert.equal(Object.hasOwn(payload, "stdin"), input !== undefined);
    assert.equal(payload.stdin, input);
    const output = await command(current.env, current.root, [
      "output",
      "follow",
      result.job.jobId,
      "--raw",
    ]);
    assert.equal(JSON.parse(output.stdout), input ?? "");
  }
});

test("native scheduled run converts once after input preflight, reports exact timing and applies then enables", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const clock = `const RealDate=Date; let now=RealDate.parse('2098-01-01T00:00:30.001Z'); globalThis.Date=class extends RealDate { constructor(...args){super(...(args.length?args:[now]));} static now(){return now;} }; process.stdin.once('end',()=>{now=RealDate.parse('2098-01-01T00:03:30.001Z')});`;
  const imports = [
    "--import",
    `data:text/javascript,${encodeURIComponent(clock)}`,
  ];
  const cases = [
    { options: ["--in", "1m", "--stdin"], at: "2098-01-01T00:05:00.000Z" },
    { options: ["--in", "1d"], at: "2098-01-02T00:01:00.000Z" },
    {
      options: [
        "--at",
        "2099-01-01T09:30:00-03:00",
        "--late-policy",
        "fire_once",
      ],
      at: "2099-01-01T12:30:00.000Z",
    },
    {
      options: ["--cron", "30 9 * * 1-5", "--tz", "America/Sao_Paulo"],
      cron: "30 9 * * 1,2,3,4,5",
    },
  ];
  let definitionId: string | undefined;
  const identities = new Set<string>();
  for (const scenario of cases) {
    const output = await command(
      current.env,
      current.root,
      [
        "run",
        "--json",
        ...scenario.options,
        "--",
        process.execPath,
        "-e",
        "process.exit(0)",
      ],
      Buffer.from("durable"),
      imports,
    );
    assert.equal(output.code, 0, output.stderr);
    const result = (
      JSON.parse(output.stdout) as { result: QuickRunScheduleResult }
    ).result;
    assert.equal(result.outcome, "schedule_applied_and_enabled");
    const schedule = await requestQueueScheduleInspect(
      current.env,
      result.schedule.scheduleId,
    );
    identities.add(schedule.scheduleId);
    definitionId ??= schedule.definitionId;
    assert.equal(schedule.definitionId, definitionId);
    assert.equal(schedule.status, "enabled");
    assert.equal(schedule.at, scenario.at);
    assert.equal(schedule.cron, scenario.cron);
    assert.equal(
      schedule.timeZone,
      scenario.cron === undefined ? "UTC" : "America/Sao_Paulo",
    );
    assert.equal(
      schedule.latePolicy,
      scenario.options.includes("fire_once") ? "fire_once" : "skip",
    );
    if (scenario.options.includes("--in"))
      assert.equal(result.relativeConversion?.convertedAt, scenario.at);
  }
  assert.equal(identities.size, 4);
  assert.equal(
    (await requestQueueScheduleList(current.env)).schedules.length,
    4,
  );
  assert.equal((await requestQueueJobList(current.env)).jobs.length, 0);
  const human = await command(current.env, current.root, [
    "run",
    "--at",
    "2099-01-01T09:30:00-03:00",
    "--",
    process.execPath,
    "-e",
    "process.exit(0)",
  ]);
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /^Saved Schedule [0-9a-f-]+: enabled/u);
  assert.match(human.stdout, /2099-01-01T12:30:00\.000Z/u);
  assert.match(human.stdout, /omqueue schedule edit/u);
  assert.doesNotMatch(human.stdout, /interactionId/u);
});

test("native run retains bounded known identities on ambiguous submission without retry or replacement", async () => {
  for (const replyKind of ["lost", "oversized"]) {
    for (const phase of ["trigger", "schedule apply", "schedule enable"]) {
      const current = await installation();
      const proxy = await proxyQueue(current, {
        drop: (request) => replyKind === "lost" && request.operation === phase,
        reply: (request, response) =>
          replyKind === "oversized" && request.operation === phase
            ? Buffer.alloc(PROTOCOL_FRAME_BYTES + 2, 120)
            : response,
      });
      try {
        const output = await command(
          proxy.env,
          current.root,
          [
            "run",
            "--json",
            "--stdin",
            ...(phase === "trigger" ? [] : ["--at", "2099-01-01T00:00:00Z"]),
            "--",
            process.execPath,
            "-e",
            "process.exit(0)",
          ],
          Buffer.from("UNIQUE_STDIN_NOT_EVIDENCE"),
        );
        assert.equal(output.code, 2, output.stderr);
        const diagnostic = (
          JSON.parse(output.stderr) as { error: QueueDiagnostic }
        ).error;
        assert.equal(
          diagnostic.code,
          replyKind === "lost"
            ? "PROTOCOL_RESPONSE_MALFORMED"
            : "PROTOCOL_RESPONSE_TOO_LARGE",
        );
        assert.equal(diagnostic.evidence.phase, phase.replace(" ", "_"));
        assert.match(
          String(diagnostic.evidence.interactionId),
          /^[0-9a-f-]{36}$/u,
        );
        assert.equal(
          diagnostic.evidence.definitionId,
          (await requestQueueDefinitionList(current.env)).definitions[0]
            ?.definitionId,
        );
        assert.match(diagnostic.nextAction, /Do not blindly resubmit/u);
        assert.doesNotMatch(output.stderr, /UNIQUE_STDIN_NOT_EVIDENCE/u);
        assert.equal(
          proxy.operations.filter((operation) => operation === phase).length,
          1,
        );
        const schedules = (await requestQueueScheduleList(current.env))
          .schedules;
        const jobs = (await requestQueueJobList(current.env)).jobs;
        if (phase === "trigger") {
          assert.match(diagnostic.message, /acceptance is unknown/u);
          assert.equal(jobs.length, 1);
          assert.equal(schedules.length, 0);
          await terminal(
            current.env,
            (jobs[0] ?? assert.fail("missing accepted Job")).jobId,
          );
        } else {
          assert.equal(jobs.length, 0);
          assert.equal(schedules.length, 1);
          if (phase === "schedule enable") {
            assert.equal(
              diagnostic.evidence.scheduleId,
              schedules[0]?.scheduleId,
            );
            assert.equal(diagnostic.evidence.scheduleRevision, 1);
            assert.equal(schedules[0]?.status, "enabled");
            assert.match(diagnostic.message, /enable outcome is unknown/u);
            assert.doesNotMatch(diagnostic.message, /disabled/u);
            assert.match(diagnostic.nextAction, /omqueue schedule inspect/u);
          } else {
            assert.equal(diagnostic.evidence.scheduleId, undefined);
            assert.equal(schedules[0]?.status, "disabled");
            assert.match(diagnostic.message, /acceptance is unknown/u);
          }
        }
      } finally {
        await proxy.stop();
        await current.stop();
      }
    }
  }
});

test("native run preserves authoritative Queue revision evidence after concurrent Definition changes", async (t) => {
  const current = await installation();
  const proxy = await proxyQueue(current, {
    before: async (request) => {
      if (request.operation === "trigger") {
        await requestQueueDefinitionApply(current.env, {
          ...quickRunDefinitionDocument(),
          definitionId: String(request.definitionId),
          baseRevision: 1,
          triggerInputSchema: {
            $schema: "https://json-schema.org/draft/2020-12/schema",
            type: "string",
          },
        });
      }
    },
  });
  t.after(async () => {
    try {
      await proxy.stop();
    } finally {
      await current.stop();
    }
  });
  const output = await command(proxy.env, current.root, [
    "run",
    "--json",
    "--",
    process.execPath,
  ]);
  assert.equal(output.code, 2, output.stderr);
  const diagnostic = (JSON.parse(output.stderr) as { error: QueueDiagnostic })
    .error;
  assert.equal(diagnostic.code, "TRIGGER_INPUT_INVALID", output.stderr);
  assert.equal(diagnostic.evidence.phase, "trigger");
  assert.equal(diagnostic.evidence.definitionRevision, 2);
  assert.equal(diagnostic.validation?.definitionRevision, 2);
  assert.equal((await requestQueueJobList(current.env)).jobs.length, 0);
});

test("native scheduled run reports deterministic enable rejection without replacing the saved identity", async (t) => {
  const current = await installation();
  const proxy = await proxyQueue(current, {
    before: async (request) => {
      if (request.operation === "schedule enable") {
        const saved = await requestQueueScheduleInspect(
          current.env,
          String(request.scheduleId),
        );
        await requestQueueDefinitionDisable(current.env, saved.definitionId);
      }
    },
  });
  t.after(async () => {
    await proxy.stop();
    await current.stop();
  });
  const output = await command(proxy.env, current.root, [
    "run",
    "--json",
    "--at",
    "2099-01-01T00:00:00Z",
    "--",
    process.execPath,
  ]);
  assert.equal(output.code, 2, output.stderr);
  const body = JSON.parse(output.stderr) as {
    ok: boolean;
    result: QuickRunScheduleResult;
  };
  assert.equal(body.ok, false);
  assert.equal(body.result.outcome, "partial_success");
  assert.equal(
    body.result.enableDiagnostic?.code,
    "SCHEDULE_DEFINITION_NOT_ENABLED",
  );
  const saved = await requestQueueScheduleInspect(
    current.env,
    body.result.schedule.scheduleId,
  );
  assert.equal(saved.status, "disabled");
  assert.equal(saved.currentRevision, 1);
  assert.equal(
    (await requestQueueScheduleList(current.env)).schedules.length,
    1,
  );
  assert.equal((await requestQueueJobList(current.env)).jobs.length, 0);
  assert.equal(
    proxy.operations.filter((operation) => operation === "schedule apply")
      .length,
    1,
  );
  assert.equal(
    proxy.operations.filter((operation) => operation === "schedule enable")
      .length,
    1,
  );
  const human = await command(proxy.env, current.root, [
    "run",
    "--at",
    "2099-01-01T00:00:00Z",
    "--",
    process.execPath,
  ]);
  assert.equal(human.code, 2, human.stderr);
  const second = (await requestQueueScheduleList(current.env)).schedules.find(
    ({ scheduleId }) => scheduleId !== saved.scheduleId,
  );
  assert.ok(second);
  assert.ok(human.stdout.includes(second.scheduleId));
  assert.match(human.stdout, /Saved revision: 1\b/u);
  assert.match(human.stdout, /disabled \(enable rejected\)/u);
});

test("native run fails closed on existing managed ambiguity without claiming external wrapper Definitions", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const document = quickRunDefinitionDocument();
  for (let index = 0; index < 2; index += 1)
    await requestQueueDefinitionApply(current.env, document);
  const opaque = await requestQueueDefinitionApply(current.env, {
    ...document,
    command: {
      ...document.command,
      arguments: ["opaque-wrapper", "not-the-package-marker"],
    },
  });
  const output = await command(current.env, current.root, [
    "run",
    "--json",
    "--",
    process.execPath,
  ]);
  assert.equal(output.code, 2);
  const diagnostic = (JSON.parse(output.stderr) as { error: QueueDiagnostic })
    .error;
  assert.equal(diagnostic.code, "QUICK_RUN_MANAGED_DEFINITION_AMBIGUOUS");
  assert.equal(diagnostic.evidence.candidateCount, 2);
  assert.doesNotMatch(
    String(diagnostic.evidence.candidateDefinitionIds),
    new RegExp(opaque.definitionId, "u"),
  );
  assert.equal(
    (await requestQueueDefinitionList(current.env)).definitions.length,
    3,
  );
  assert.equal((await requestQueueJobList(current.env)).jobs.length, 0);
});

test("native run honors late JSON flags on invalid grammar and resolves slash paths only against selected cwd", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const invalid = await command(current.env, current.root, [
    "run",
    "--unsupported",
    "--json",
    "--",
    process.execPath,
  ]);
  assert.equal(invalid.code, 2);
  assert.equal((JSON.parse(invalid.stderr) as { ok: boolean }).ok, false);
  await symlink(process.execPath, join(current.root, "local-node"));
  const withoutPath: NodeJS.ProcessEnv = { ...current.env };
  delete withoutPath.PATH;
  const missingPath = await command(withoutPath, current.root, [
    "run",
    "--json",
    "--",
    "local-node",
    "-e",
    "process.exit(0)",
  ]);
  assert.equal(missingPath.code, 2);
  assert.equal(
    (await requestQueueDefinitionList(current.env)).definitions.length,
    0,
  );
  const working = join(current.root, "selected");
  await mkdir(working);
  await symlink(process.execPath, join(working, "relative-node"));
  const accepted = await command(current.env, current.root, [
    "run",
    "--cwd",
    "selected",
    "--label",
    "--",
    "--json",
    "--",
    "./relative-node",
    "-e",
    "process.exit(0)",
  ]);
  assert.equal(accepted.code, 0, accepted.stderr);
  const result = (JSON.parse(accepted.stdout) as { result: QuickRunResult })
    .result;
  assert.equal(result.job.label, "--");
  const inspection = await terminal(current.env, result.job.jobId);
  assert.equal(
    (inspection.snapshot.triggerInput as { executable: string }).executable,
    join(working, "relative-node"),
  );
});

test("native run accepts the full canonical input ceiling and rejects one byte beyond before new provisioning", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const argv = ["-e", "process.exit(0)"];
  const overhead = Buffer.byteLength(
    JSON.stringify({
      executable: process.execPath,
      argv,
      cwd: current.root,
      stdin: "",
    }),
  );
  const atLimit = Buffer.alloc(1024 * 1024 - overhead, 65);
  const oversized = await command(
    current.env,
    current.root,
    ["run", "--json", "--stdin", "--", process.execPath, ...argv],
    Buffer.concat([atLimit, Buffer.from("A")]),
  );
  assert.equal(oversized.code, 2);
  assert.equal(
    (await requestQueueDefinitionList(current.env)).definitions.length,
    0,
  );
  const accepted = await command(
    current.env,
    current.root,
    ["run", "--json", "--stdin", "--", process.execPath, ...argv],
    atLimit,
  );
  assert.equal(accepted.code, 0, accepted.stderr);
  const result = (JSON.parse(accepted.stdout) as { result: QuickRunResult })
    .result;
  const inspection = await terminal(current.env, result.job.jobId);
  assert.equal(
    Buffer.byteLength(JSON.stringify(inspection.snapshot.triggerInput)),
    1024 * 1024,
  );
});

test("native jobs and schedules use bounded presets, literal filters, canonical ordering and legacy JSON envelopes", async (t) => {
  const current = await installation();
  const proxy = await proxyQueue(current);
  t.after(async () => {
    await proxy.stop();
    await current.stop();
  });
  const trickyLabel =
    "line\n\u001b[31m '\"$HOME $(printf WRONG) \\ \u202e Café";
  const definition = await requestQueueDefinitionApply(current.env, {
    ...quickRunDefinitionDocument(),
    concurrencyKey: "one-active",
    command: {
      executable: process.execPath,
      arguments: ["-e", "setInterval(()=>{},1000)"],
      workingDirectory: current.root,
    },
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      additionalProperties: false,
    },
  });
  await requestQueueDefinitionEnable(current.env, definition.definitionId);
  for (let index = 0; index < 28; index += 1) {
    await requestQueueTrigger(
      current.env,
      definition.definitionId,
      `job-${index}`,
      {},
      undefined,
      undefined,
      index === 0 ? "--json" : trickyLabel,
    );
  }
  const native = await command(proxy.env, current.root, ["jobs", "--json"]);
  assert.equal(native.code, 0, native.stderr);
  const page = JSON.parse(native.stdout) as {
    operation: string;
    jobs: { jobId: string }[];
    hasMore: boolean;
    nextCursor: string;
  };
  assert.equal(page.operation, "job list");
  assert.equal(page.jobs.length, 25);
  assert.equal(page.hasMore, true);
  assert.deepEqual(proxy.operations, ["job list"]);
  const legacy = await command(current.env, current.root, [
    "job",
    "list",
    "--state",
    "queued,running,retry_wait,cancel_requested,unknown",
    "--limit",
    "25",
    "--json",
  ]);
  assert.deepEqual(JSON.parse(native.stdout), JSON.parse(legacy.stdout));
  const rest = await command(proxy.env, current.root, [
    "jobs",
    "--cursor",
    page.nextCursor,
    "--json",
  ]);
  assert.equal((JSON.parse(rest.stdout) as { jobs: unknown[] }).jobs.length, 3);
  const human = await command(proxy.env, current.root, [
    "jobs",
    "--limit",
    "1",
    "--label",
    trickyLabel,
  ]);
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /createdAt=/u);
  assert.match(human.stdout, /outcome=/u);
  assert.match(human.stdout, /Partial page/u);
  assert.match(human.stdout, /omqueue jobs .*--cursor/u);
  assert.doesNotMatch(human.stdout, /\u001b|stdout=|stderr=|artifact=/u);
  const continuation =
    human.stdout
      .split("\n")
      .find((line) => line.startsWith("Next: "))
      ?.slice(6) ?? assert.fail("missing exact continuation");
  for (const shell of ["/bin/bash", "/bin/zsh"]) {
    const script = `omqueue() { printf '%s\\0' "$@"; }; ${continuation}`;
    const child = spawn(
      shell,
      [
        ...(shell.endsWith("zsh") ? ["-f"] : ["--noprofile", "--norc"]),
        "-c",
        script,
      ],
      {
        env: current.env,
        cwd: current.root,
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    const chunks: Buffer[] = [];
    child.stdout.on("data", (chunk: Buffer) => chunks.push(chunk));
    assert.equal(
      await new Promise<number | null>((resolve, reject) => {
        child.once("close", resolve);
        child.once("error", reject);
      }),
      0,
    );
    const args = Buffer.concat(chunks)
      .toString("utf8")
      .split("\0")
      .slice(0, -1);
    assert.equal(
      args[args.indexOf("--label") + 1],
      trickyLabel,
      "printed continuation must preserve filter bytes in the supported shell",
    );
    const continued = await command(current.env, current.root, [
      ...args,
      "--json",
    ]);
    assert.equal(continued.code, 0, continued.stderr);
  }
  const literal = await command(proxy.env, current.root, [
    "jobs",
    "--json",
    "--label",
    "--json",
  ]);
  assert.equal(
    (JSON.parse(literal.stdout) as { jobs: unknown[] }).jobs.length,
    1,
  );
  const completed = await requestQueueJobCancel(
    current.env,
    page.jobs[0]?.jobId ?? assert.fail("missing Job"),
  );
  await terminal(current.env, completed.job.jobId);
  const filtered = await command(proxy.env, current.root, [
    "jobs",
    "--state",
    "cancelled",
    "--json",
  ]);
  assert.equal(
    (JSON.parse(filtered.stdout) as { jobs: unknown[] }).jobs.length,
    1,
  );
  const allHuman = await command(proxy.env, current.root, [
    "jobs",
    "--all",
    "--limit",
    "1",
  ]);
  assert.match(allHuman.stdout, /omqueue jobs --all .*--cursor/u);
  for (const args of [
    ["jobs", "--all", "--state", "queued"],
    ["jobs", "--all", "--all"],
    ["jobs", "--limit", "1", "--limit", "2"],
  ])
    assert.equal((await command(proxy.env, current.root, args)).code, 2);

  const scheduleDocument = {
    definitionId: definition.definitionId,
    triggerInput: {},
    at: "2099-01-01T00:00:00Z",
    timeZone: "UTC",
    latePolicy: "skip" as const,
  };
  for (let index = 0; index < 28; index += 1) {
    const schedule = await requestQueueScheduleApply(current.env, {
      ...scheduleDocument,
      label: index === 0 ? "--help" : "Scheduled",
    });
    if (index < 26)
      await requestQueueScheduleEnable(current.env, schedule.scheduleId);
  }
  const archived = await requestQueueScheduleApply(
    current.env,
    scheduleDocument,
  );
  await requestQueueScheduleArchive(current.env, archived.scheduleId);
  proxy.operations.length = 0;
  const schedules = await command(proxy.env, current.root, [
    "schedules",
    "--json",
  ]);
  assert.equal(schedules.code, 0, schedules.stderr);
  const schedulePage = JSON.parse(schedules.stdout) as {
    operation: string;
    schedules: { scheduleId: string; status: string }[];
    hasMore: boolean;
  };
  assert.equal(schedulePage.operation, "schedule list");
  assert.equal(schedulePage.schedules.length, 25);
  assert.equal(schedulePage.hasMore, true);
  assert.ok(schedulePage.schedules.every((row) => row.status === "enabled"));
  assert.deepEqual(proxy.operations, ["schedule list"]);
  const oldSchedules = await command(current.env, current.root, [
    "schedule",
    "list",
    "--status",
    "enabled",
    "--limit",
    "25",
    "--json",
  ]);
  assert.deepEqual(
    JSON.parse(schedules.stdout),
    JSON.parse(oldSchedules.stdout),
  );
  const all = await command(proxy.env, current.root, [
    "schedules",
    "--all",
    "--limit",
    "100",
    "--json",
  ]);
  assert.equal(
    (JSON.parse(all.stdout) as { schedules: unknown[] }).schedules.length,
    28,
  );
  const disabled = await command(proxy.env, current.root, [
    "schedules",
    "--status",
    "disabled",
    "--json",
  ]);
  assert.equal(
    (JSON.parse(disabled.stdout) as { schedules: unknown[] }).schedules.length,
    2,
  );
  const compact = await command(proxy.env, current.root, [
    "schedules",
    "--label",
    "--help",
  ]);
  assert.equal(compact.code, 0, compact.stderr);
  assert.match(
    compact.stdout,
    /2099-01-01T00:00:00\.000Z.*zone=UTC.*latePolicy=skip/u,
  );
  assert.match(compact.stdout, /canonical.*not.*next/u);
  assert.doesNotMatch(compact.stdout, /definition=|revision/u);
  assert.equal(
    (
      await command(proxy.env, current.root, [
        "schedules",
        "--all",
        "--status",
        "enabled",
      ])
    ).code,
    2,
  );
});

test("native logs keeps raw and NDJSON follow semantics with compact safe human chunks", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const target = join(current.root, "output.mjs");
  await writeFile(
    target,
    `process.stdout.write('out\\n\\x1b[31m'.repeat(9000));process.stderr.write(Buffer.from([255,0,254]));process.exitCode=17;`,
  );
  const accepted = await command(current.env, current.root, [
    "run",
    "--json",
    "--",
    process.execPath,
    target,
  ]);
  assert.equal(accepted.code, 0, accepted.stderr);
  const job = (JSON.parse(accepted.stdout) as { result: QuickRunResult }).result
    .job;
  const human = await command(current.env, current.root, ["logs", job.jobId]);
  assert.equal(human.code, 0, human.stderr);
  assert.equal(
    (await terminal(current.env, job.jobId)).job.state,
    "failed",
    "observing successfully does not mean execution succeeded",
  );
  assert.match(human.stdout, /Attempt 1 stdout/u);
  assert.match(human.stdout, /Attempt 1 stderr/u);
  assert.match(human.stdout, /"encoding":"base64"/u);
  assert.ok(human.stdout.includes("\\u001b"));
  assert.doesNotMatch(human.stdout, /\u001b|artifact=|Output follow:/u);
  for (const mode of ["--raw", "--json"]) {
    const native = await command(current.env, current.root, [
      "logs",
      job.jobId,
      mode,
    ]);
    const legacy = await command(current.env, current.root, [
      "output",
      "follow",
      job.jobId,
      mode,
    ]);
    assert.equal(native.code, 0, native.stderr);
    assert.deepEqual(native.stdoutBytes, legacy.stdoutBytes);
    assert.deepEqual(native.stderrBytes, legacy.stderrBytes);
    if (mode === "--raw") {
      assert.deepEqual(
        native.stdoutBytes,
        Buffer.from("out\n\u001b[31m".repeat(9000)),
      );
      assert.deepEqual(native.stderrBytes, Buffer.from([255, 0, 254]));
    } else {
      for (const line of native.stdout.trim().split("\n"))
        assert.equal(
          (JSON.parse(line) as { operation: string }).operation,
          "output follow",
        );
    }
  }
  for (const args of [
    ["logs"],
    ["logs", job.jobId, "--raw", "--json"],
    ["logs", job.jobId, "--raw", "--raw"],
    ["logs", job.jobId, "--cursor", "0"],
  ])
    assert.equal((await command(current.env, current.root, args)).code, 2);
});

test("native run rejects malformed preparation and bounded UTF-8 input before provisioning", async (t) => {
  const current = await installation();
  t.after(current.stop);
  const nonExecutable = join(current.root, "not-executable");
  await writeFile(nonExecutable, "not a command", { mode: 0o600 });
  const cases: readonly {
    args: string[];
    stdin?: Uint8Array;
    imports?: string[];
  }[] = [
    { args: ["--label", " ", "--", process.execPath] },
    ...[
      ["--in", "0m"],
      ["--in", "1.5h"],
      ["--in", "10s"],
      ["--in", "9007199254740992d"],
      ["--in", "3000000d"],
      ["--at", "2000-01-01T00:00:00Z"],
      ["--at", "2099-01-01T00:00:01Z"],
      ["--at", "2099-01-01T00:00:00"],
      ["--in", "1m", "--at", "2099-01-01T00:00:00Z"],
      ["--cron", "* * * * *"],
      ["--cron", "@daily", "--tz", "UTC"],
      ["--cron", "* * * * *", "--tz", "not-a-zone"],
      ["--in", "1m", "--tz", "UTC"],
      ["--tz", "UTC"],
      ["--late-policy", "skip"],
      ["--in", "1m", "--late-policy", "unknown"],
      ["--in", "1m", "--in", "2m"],
    ].map((options) => ({ args: [...options, "--", process.execPath] })),
    {
      args: ["--stdin", "--", process.execPath],
      stdin: Buffer.alloc(1024 * 1024 + 1, 65),
    },
    {
      args: ["--stdin", "--", process.execPath],
      stdin: Buffer.alloc(180000, 0),
    },
    {
      args: ["--stdin", "--", process.execPath],
      stdin: Buffer.from([0xc3, 0x28]),
    },
    {
      args: ["--stdin", "--", process.execPath],
      imports: ["--import", "data:text/javascript,process.stdin.isTTY=true"],
    },
    { args: ["--stdin", "--stdin", "--", process.execPath] },
    { args: ["--json", "--", process.execPath] },
    { args: ["--label", "a", "--label", "b", "--", process.execPath] },
    { args: ["--cwd", "missing", "--", process.execPath] },
    { args: ["--cwd", nonExecutable, "--", process.execPath] },
    { args: ["--", "./missing-command"] },
    { args: ["--", nonExecutable] },
    { args: ["--", current.root] },
    { args: ["--concurrency-key", "", "--", process.execPath] },
    { args: ["--environment", "CLIENT=value", "--", process.execPath] },
    { args: [process.execPath] },
    { args: ["--"] },
    { args: ["--label"] },
  ];
  for (const scenario of cases) {
    const result = await command(
      current.env,
      current.root,
      ["run", "--json", ...scenario.args],
      scenario.stdin,
      scenario.imports,
    );
    assert.equal(result.code, 2, JSON.stringify(scenario.args));
    assert.equal((JSON.parse(result.stderr) as { ok: boolean }).ok, false);
    assert.equal(
      (await requestQueueDefinitionList(current.env)).definitions.length,
      0,
      "preflight must precede managed provisioning",
    );
    assert.equal((await requestQueueJobList(current.env)).jobs.length, 0);
  }
});
