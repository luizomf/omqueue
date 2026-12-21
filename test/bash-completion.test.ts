import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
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

async function runCompletionCommand(
  args: readonly string[],
): Promise<CommandResult> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
      env: {
        ...process.env,
        HOME: "/nonexistent-omqueue-completion-home",
        XDG_CONFIG_HOME: "/nonexistent-omqueue-completion-config",
        XDG_STATE_HOME: "/nonexistent-omqueue-completion-state",
        XDG_RUNTIME_DIR: "/nonexistent-omqueue-completion-runtime",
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

async function completeInBash(
  scriptPath: string,
  words: readonly string[],
  cword: number,
  cwd: string,
  env: NodeJS.ProcessEnv,
): Promise<readonly string[]> {
  const bash = `
source "$1" || exit
registration="$(complete -p omqueue)"
[[ "$registration" == *"-o filenames"* ]] || exit 98
shift
COMP_CWORD="$1"
shift
COMP_WORDS=("$@")
_omqueue
for reply in "\${COMPREPLY[@]}"; do
  printf '%s\\0' "$reply"
done
`;
  return new Promise((resolve, reject) => {
    const child = spawn(
      "/bin/bash",
      [
        "--noprofile",
        "--norc",
        "-c",
        bash,
        "bash",
        scriptPath,
        String(cword),
        ...words,
      ],
      { cwd, env, stdio: ["ignore", "pipe", "pipe"] },
    );
    const stdout: Buffer[] = [];
    let stderr = "";
    child.stdout.on("data", (chunk: Buffer) => stdout.push(chunk));
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => {
      if (code !== 0) {
        reject(new Error(`Bash completion failed (${code}): ${stderr}`));
        return;
      }
      const output = Buffer.concat(stdout).toString("utf8");
      resolve(output.length === 0 ? [] : output.slice(0, -1).split("\0"));
    });
  });
}

test("completion bash emits only a sourceable offline Bash script", async () => {
  const result = await runCompletionCommand(["completion", "bash"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /^# OMQueue Bash completion/u);
  assert.match(result.stdout, /complete -o filenames -F _omqueue omqueue\n$/u);
  assert.doesNotMatch(result.stdout, /Host configuration|Queue daemon/u);
});

test("completion help explains its shared plain offline shell contract", async () => {
  const topLevel = await runCompletionCommand(["--help"]);
  const contextual = await runCompletionCommand(["completion", "--help"]);

  assert.equal(topLevel.code, 0, topLevel.stderr);
  assert.match(topLevel.stdout, /completion\s+Print a static offline/u);
  assert.equal(contextual.code, 0, contextual.stderr);
  assert.equal(contextual.stderr, "");
  assert.match(contextual.stdout, /omqueue completion <shell>/u);
  assert.match(contextual.stdout, /Supported values: bash or zsh/u);
  assert.match(contextual.stdout, /selected sourceable shell script bytes/u);
  assert.match(
    contextual.stdout,
    /without Host configuration or a running Queue/u,
  );
  assert.match(contextual.stdout, /never invoke OMQueue dynamically/u);
});

test("invalid completion invocations emit ordinary usage diagnostics and no script", async () => {
  for (const args of [
    ["completion"],
    ["completion", "fish"],
    ["completion", "bash", "extra"],
    ["completion", "bash", "--json"],
  ]) {
    const result = await runCompletionCommand(args);

    assert.equal(result.code, 2, args.join(" "));
    assert.equal(result.stdout, "", args.join(" "));
    assert.equal(
      result.stderr,
      "CLI_USAGE_INVALID: Invalid OMQueue command.\n" +
        "Next action: Run 'omqueue completion --help' and retry with a supported command.\n",
      args.join(" "),
    );
  }
});

test("loaded Bash completion stays static while completing grammar, values, and documents", async () => {
  const parent = await mkdtemp(join(tmpdir(), "omqueue-bash-completion-"));
  const sentinelDirectory = join(parent, "sentinel-bin");
  const sentinelPath = join(sentinelDirectory, "omqueue");
  const sentinelRecord = join(parent, "omqueue-invoked");
  const scriptPath = join(parent, "omqueue-completion.bash");
  const definitionDocument = "definition.json";
  const definitionDirectory = "definition-directory";
  const scheduleDocument = "schedule.json";
  const configDocument = "host-config.json";
  const triggerDocument = "trigger-input.json";

  try {
    await mkdir(sentinelDirectory);
    await writeFile(
      sentinelPath,
      "#!/bin/sh\nprintf 'invoked\\n' >> \"$OMQUEUE_SENTINEL\"\nexit 99\n",
    );
    await chmod(sentinelPath, 0o755);
    await mkdir(join(parent, definitionDirectory));
    for (const document of [
      definitionDocument,
      scheduleDocument,
      configDocument,
      triggerDocument,
    ]) {
      await writeFile(join(parent, document), "{}\n");
    }

    const generated = await runCompletionCommand(["completion", "bash"]);
    assert.equal(generated.code, 0, generated.stderr);
    await writeFile(scriptPath, generated.stdout);

    const env = {
      ...process.env,
      PATH: `${sentinelDirectory}:${process.env.PATH ?? ""}`,
      OMQUEUE_SENTINEL: sentinelRecord,
      HOME: join(parent, "unavailable-home"),
      XDG_CONFIG_HOME: join(parent, "unavailable-config"),
      XDG_STATE_HOME: join(parent, "unavailable-state"),
      XDG_RUNTIME_DIR: join(parent, "unavailable-runtime"),
    };
    const complete = (words: readonly string[], cword: number) =>
      completeInBash(scriptPath, words, cword, parent, env);

    const topLevel = await complete(["omqueue", ""], 1);
    assert.ok(topLevel.includes("definition"));
    assert.ok(topLevel.includes("web"));
    assert.ok(topLevel.includes("completion"));
    assert.ok(topLevel.includes("--json"));

    for (const name of ["run", "jobs", "schedules", "logs"])
      assert.ok(topLevel.includes(name));
    const runOptions = await complete(["omqueue", "run", "--"], 2);
    for (const option of [
      "--cwd",
      "--label",
      "--concurrency-key",
      "--stdin",
      "--json",
      "--in",
      "--at",
      "--cron",
      "--tz",
      "--late-policy",
      "--",
    ])
      assert.ok(runOptions.includes(option), option);
    for (const label of ["--", "--json", "--cron", "mention --in now"]) {
      assert.ok(
        (
          await complete(["omqueue", "run", "--label", label, "--c"], 4)
        ).includes("--cwd"),
      );
    }
    assert.deepEqual(await complete(["omqueue", "run", "--", ""], 3), []);
    assert.deepEqual(
      await complete(["omqueue", "run", "--", "command", "--j"], 4),
      [],
    );
    assert.deepEqual(
      await complete(["omqueue", "run", "--in", "1m", "--late-policy", ""], 5),
      ["skip", "fire_once"],
    );
    assert.equal(
      (await complete(["omqueue", "run", "--in", "1m", "--"], 4)).includes(
        "--cron",
      ),
      false,
    );
    assert.ok((await complete(["omqueue", "jobs", "--"], 2)).includes("--all"));
    assert.deepEqual(await complete(["omqueue", "jobs", "--state", "unk"], 3), [
      "unknown",
    ]);
    assert.equal(
      (await complete(["omqueue", "jobs", "--all", "--"], 3)).includes(
        "--state",
      ),
      false,
    );
    assert.ok(
      (
        await complete(["omqueue", "jobs", "--label", "--all", "--s"], 4)
      ).includes("--state"),
    );
    assert.deepEqual(
      await complete(["omqueue", "schedules", "--status", "ena"], 3),
      ["enabled"],
    );
    assert.ok(
      (await complete(["omqueue", "logs", "id", "--"], 3)).includes("--raw"),
    );
    assert.equal(
      (await complete(["omqueue", "logs", "id", "--raw", "--"], 4)).includes(
        "--json",
      ),
      false,
    );

    assert.equal(
      (await complete(["omqueue", "logs", "--json", "id", "--r"], 4)).includes(
        "--raw",
      ),
      false,
    );
    assert.equal(
      (await complete(["omqueue", "logs", "--raw", "id", "--j"], 4)).includes(
        "--json",
      ),
      false,
    );

    const webOptions = await complete(["omqueue", "web", "--"], 2);
    assert.ok(webOptions.includes("--json"));
    assert.ok(webOptions.includes("--help"));
    assert.equal(webOptions.includes("--cursor"), false);

    const definitionOperations = await complete(
      ["omqueue", "definition", ""],
      2,
    );
    assert.ok(definitionOperations.includes("readiness"));
    assert.equal(definitionOperations.includes("catch-up"), false);

    const prefixedDefinitionOperations = await complete(
      ["omqueue", "definition", "--json", ""],
      3,
    );
    assert.ok(prefixedDefinitionOperations.includes("readiness"));
    assert.equal(prefixedDefinitionOperations.includes("--json"), false);

    const jsonTopLevel = await complete(["omqueue", "--json", ""], 2);
    assert.ok(jsonTopLevel.includes("definition"));
    assert.equal(jsonTopLevel.includes("completion"), false);

    const shells = await complete(["omqueue", "completion", ""], 2);
    assert.ok(shells.includes("bash"));
    assert.ok(shells.includes("zsh"));

    const holdOperations = await complete(
      ["omqueue", "job", "execution-hold", ""],
      3,
    );
    assert.ok(holdOperations.includes("release"));
    assert.equal(holdOperations.includes("retry"), false);

    const jobListOptions = await complete(["omqueue", "job", "list", "--"], 3);
    assert.ok(jobListOptions.includes("--state"));
    assert.ok(jobListOptions.includes("--concurrency-key"));
    assert.ok(jobListOptions.includes("--label"));
    assert.equal(jobListOptions.includes("--raw"), false);

    const scheduleListOptions = await complete(
      ["omqueue", "schedule", "list", "--"],
      3,
    );
    assert.ok(scheduleListOptions.includes("--status"));
    assert.ok(scheduleListOptions.includes("--label"));
    assert.equal(scheduleListOptions.includes("--state"), false);

    assert.ok(
      (await complete(["omqueue", "schedule", ""], 2)).includes("edit"),
    );
    const editOptions = await complete(
      ["omqueue", "schedule", "edit", "id", "--"],
      4,
    );
    for (const option of [
      "--at",
      "--cron",
      "--tz",
      "--label",
      "--clear-label",
      "--json",
    ])
      assert.ok(editOptions.includes(option), option);
    assert.equal(editOptions.includes("--cursor"), false);
    for (const label of ["mention --cron now", "--cron", "--json"]) {
      assert.ok(
        (
          await complete(
            ["omqueue", "schedule", "edit", "id", "--label", label, "--a"],
            6,
          )
        ).includes("--at"),
        `literal Label must not consume a timing option: ${label}`,
      );
    }
    assert.deepEqual(
      await complete(["omqueue", "schedule", "edit", "id", "--tz", ""], 5),
      [],
    );
    assert.equal(
      (
        await complete(
          [
            "omqueue",
            "schedule",
            "edit",
            "id",
            "--at",
            "2099-01-01T00:00:00Z",
            "--",
          ],
          6,
        )
      ).includes("--cron"),
      false,
    );
    assert.equal(
      (
        await complete(
          ["omqueue", "schedule", "edit", "id", "--clear-label", "--"],
          5,
        )
      ).includes("--label"),
      false,
    );

    const outputOperations = await complete(["omqueue", "output", ""], 2);
    assert.ok(outputOperations.includes("read"));
    assert.ok(outputOperations.includes("follow"));

    const outputOptions = await complete(
      ["omqueue", "output", "read", "artifact", "--"],
      4,
    );
    assert.ok(outputOptions.includes("--raw"));
    assert.equal(outputOptions.includes("--state"), false);
    const followOptions = await complete(
      ["omqueue", "output", "follow", "job-id", "--"],
      4,
    );
    assert.ok(followOptions.includes("--raw"));
    assert.ok(followOptions.includes("--json"));
    assert.equal(followOptions.includes("--cursor"), false);
    assert.equal(
      (
        await complete(
          ["omqueue", "output", "follow", "job-id", "--raw", "--"],
          5,
        )
      ).includes("--json"),
      false,
    );

    const triggerOptions = await complete(
      ["omqueue", "trigger", "definition-id", "trigger.json", "--"],
      4,
    );
    assert.ok(triggerOptions.includes("--idempotency-key"));
    assert.ok(triggerOptions.includes("--label"));
    assert.equal(triggerOptions.includes("--recovery-key"), false);

    const states = await complete(["omqueue", "job", "list", "--state", ""], 4);
    assert.deepEqual(states, [
      "queued",
      "running",
      "retry_wait",
      "succeeded",
      "failed",
      "cancel_requested",
      "cancelled",
      "unknown",
    ]);
    assert.deepEqual(
      await complete(["omqueue", "job", "list", "--state", "queued,c"], 4),
      ["queued,cancel_requested", "queued,cancelled"],
    );
    assert.deepEqual(
      await complete(["omqueue", "schedule", "list", "--status", ""], 4),
      ["enabled", "disabled", "completed"],
    );
    assert.deepEqual(
      await complete(["omqueue", "schedule", "list", "--label", ""], 4),
      [],
    );
    assert.deepEqual(
      await complete(
        ["omqueue", "schedule", "list", "--status", "disabled,c"],
        4,
      ),
      ["disabled,completed"],
    );

    assert.deepEqual(
      await complete(["omqueue", "definition", "apply", "def"], 3),
      [definitionDirectory, definitionDocument],
    );
    assert.deepEqual(
      await complete(["omqueue", "definition", "--json", "apply", "def"], 4),
      [definitionDirectory, definitionDocument],
    );
    assert.deepEqual(
      await complete(["omqueue", "schedule", "apply", "sch"], 3),
      [scheduleDocument],
    );
    assert.deepEqual(
      await complete(["omqueue", "config", "validate", "host"], 3),
      [configDocument],
    );
    assert.deepEqual(
      await complete(["omqueue", "trigger", "definition-id", "tri"], 3),
      [triggerDocument],
    );

    await assert.rejects(stat(sentinelRecord), { code: "ENOENT" });
    for (const root of [
      env.HOME,
      env.XDG_CONFIG_HOME,
      env.XDG_STATE_HOME,
      env.XDG_RUNTIME_DIR,
    ]) {
      await assert.rejects(stat(root), { code: "ENOENT" });
    }
  } finally {
    await rm(parent, REMOVE_TREE);
  }
});
