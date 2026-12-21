import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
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
        HOME: "/nonexistent-omqueue-zsh-completion-home",
        XDG_CONFIG_HOME: "/nonexistent-omqueue-zsh-completion-config",
        XDG_STATE_HOME: "/nonexistent-omqueue-zsh-completion-state",
        XDG_RUNTIME_DIR: "/nonexistent-omqueue-zsh-completion-runtime",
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

async function completeInZsh(
  setupDirectory: string,
  scriptPath: string,
  line: string,
  env: NodeJS.ProcessEnv,
): Promise<string> {
  const resultPath = join(setupDirectory, "completion-result");
  await rm(resultPath, { force: true });

  return new Promise((resolve, reject) => {
    const child = spawn(
      "/bin/zsh",
      ["-f", join(setupDirectory, "completion-driver.zsh"), line],
      {
        cwd: setupDirectory,
        env: {
          ...env,
          ZDOTDIR: setupDirectory,
          OMQUEUE_COMPLETION_SCRIPT: scriptPath,
          OMQUEUE_COMPLETION_RESULT: resultPath,
        },
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", async (code) => {
      if (code !== 0) {
        reject(new Error(`Zsh completion failed (${code}): ${stderr}`));
        return;
      }
      try {
        resolve(await readFile(resultPath, "utf8"));
      } catch (error) {
        reject(error);
      }
    });
  });
}

test("completion zsh emits only a sourceable offline Zsh script", async () => {
  const result = await runCompletionCommand(["completion", "zsh"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /^# OMQueue Zsh completion/u);
  assert.match(result.stdout, /compdef _omqueue_zsh omqueue\n$/u);
  assert.doesNotMatch(result.stdout, /Host configuration|Queue daemon/u);
});

test("completion help explains the shared plain offline shell contract", async () => {
  const result = await runCompletionCommand(["completion", "--help"]);

  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
  assert.match(result.stdout, /Supported values: bash or zsh/u);
  assert.match(result.stdout, /selected sourceable shell script bytes/u);
  assert.match(result.stdout, /source <\(omqueue completion zsh\)/u);
  assert.match(result.stdout, /never invoke OMQueue dynamically/u);
});

test("invalid Zsh completion invocations preserve ordinary plain diagnostics", async () => {
  for (const args of [
    ["completion", "fish"],
    ["completion", "zsh", "extra"],
    ["completion", "zsh", "--json"],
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

test("registered Zsh Tab completion stays static for grammar, values, and documents", async () => {
  const parent = await mkdtemp(join(tmpdir(), "omqueue-zsh-completion-"));
  const sentinelDirectory = join(parent, "sentinel-bin");
  const sentinelPath = join(sentinelDirectory, "omqueue");
  const sentinelRecord = join(parent, "omqueue-invoked");
  const scriptPath = join(parent, "_omqueue");

  try {
    await mkdir(sentinelDirectory);
    await writeFile(
      sentinelPath,
      "#!/bin/sh\nprintf 'invoked\\n' >> \"$OMQUEUE_SENTINEL\"\nexit 99\n",
    );
    await chmod(sentinelPath, 0o755);
    for (const document of [
      "definition.json",
      "schedule.json",
      "host-config.json",
      "trigger-input.json",
    ]) {
      await writeFile(join(parent, document), "{}\n");
    }

    const generated = await runCompletionCommand(["completion", "zsh"]);
    assert.equal(generated.code, 0, generated.stderr);
    await writeFile(scriptPath, generated.stdout);
    await writeFile(
      join(parent, ".zshrc"),
      `autoload -Uz compinit
compinit -d /dev/null
source "$OMQUEUE_COMPLETION_SCRIPT" || exit 92
function _omqueue_test_capture {
  print -rn -- "$BUFFER" > "$OMQUEUE_COMPLETION_RESULT"
  exit
}
zle -N _omqueue_test_capture
bindkey '^X' _omqueue_test_capture
PROMPT='OMQUEUE-READY> '
`,
    );
    await writeFile(
      join(parent, "completion-driver.zsh"),
      `zmodload zsh/zpty || exit 90
zpty omqueue-test /bin/zsh -d
local output ready=false
repeat 1000 {
  if zpty -r -t omqueue-test output '*OMQUEUE-READY> *'; then
    ready=true
    break
  fi
  sleep 0.01
}
[[ "$ready" == true ]] || exit 91
zpty -w omqueue-test "$1"$'\\t\\x18'
repeat 1000 {
  zpty -r -t omqueue-test output '*' 2>/dev/null || true
  zpty -t omqueue-test || exit 0
  sleep 0.01
}
exit 93
`,
    );

    const env = {
      ...process.env,
      PATH: `${sentinelDirectory}:${process.env.PATH ?? ""}`,
      OMQUEUE_SENTINEL: sentinelRecord,
      HOME: join(parent, "unavailable-home"),
      XDG_CONFIG_HOME: join(parent, "unavailable-config"),
      XDG_STATE_HOME: join(parent, "unavailable-state"),
      XDG_RUNTIME_DIR: join(parent, "unavailable-runtime"),
    };
    const complete = (line: string) =>
      completeInZsh(parent, scriptPath, line, env);

    assert.equal(await complete("omqueue def"), "omqueue definition ");
    assert.equal(await complete("omqueue we"), "omqueue web ");
    assert.equal(await complete("omqueue web --js"), "omqueue web --json ");
    assert.equal(
      await complete("omqueue definition rea"),
      "omqueue definition readiness ",
    );
    assert.equal(
      await complete("omqueue --json def"),
      "omqueue --json definition ",
    );
    assert.equal(await complete("omqueue --json comp"), "omqueue --json comp");
    assert.equal(
      await complete("omqueue job execution-hold rel"),
      "omqueue job execution-hold release ",
    );
    assert.equal(
      await complete("omqueue job list --sta"),
      "omqueue job list --state ",
    );
    assert.equal(
      await complete("omqueue job list --lab"),
      "omqueue job list --label ",
    );
    assert.equal(
      await complete("omqueue schedule list --sta"),
      "omqueue schedule list --status ",
    );
    assert.equal(
      await complete("omqueue schedule list --lab"),
      "omqueue schedule list --label ",
    );
    assert.equal(
      await complete("omqueue schedule ed"),
      "omqueue schedule edit ",
    );
    for (const [prefix, option] of [
      ["--a", "--at"],
      ["--cr", "--cron"],
      ["--t", "--tz"],
      ["--lab", "--label"],
      ["--cl", "--clear-label"],
    ]) {
      assert.equal(
        await complete(`omqueue schedule edit id ${prefix}`),
        `omqueue schedule edit id ${option} `,
      );
    }
    for (const label of ["'mention --cron now'", "--cron", "--json"]) {
      assert.equal(
        await complete(`omqueue schedule edit id --label ${label} --a`),
        `omqueue schedule edit id --label ${label} --at `,
      );
    }
    assert.equal(
      await complete("omqueue schedule edit id --clear-label --lab"),
      "omqueue schedule edit id --clear-label --lab",
    );
    assert.equal(
      await complete("omqueue schedule edit id --at 2099-01-01T00:00:00Z --cr"),
      "omqueue schedule edit id --at 2099-01-01T00:00:00Z --cr",
    );
    assert.equal(await complete("omqueue ru"), "omqueue run ");
    assert.equal(await complete("omqueue run --cw"), "omqueue run --cwd ");
    assert.equal(
      await complete("omqueue run --label --json --cr"),
      "omqueue run --label --json --cron ",
    );
    assert.equal(
      await complete("omqueue run --label -- --cw"),
      "omqueue run --label -- --cwd ",
    );
    assert.equal(
      await complete("omqueue run -- command --js"),
      "omqueue run -- command --js",
    );
    assert.equal(
      await complete("omqueue run --in 1m --cr"),
      "omqueue run --in 1m --cr",
    );
    assert.equal(
      await complete("omqueue run --in 1m --late-policy fire_o"),
      "omqueue run --in 1m --late-policy fire_once ",
    );
    assert.equal(
      await complete("omqueue jobs --state unk"),
      "omqueue jobs --state unknown ",
    );
    assert.equal(
      await complete("omqueue jobs --all --sta"),
      "omqueue jobs --all --sta",
    );
    assert.equal(
      await complete("omqueue jobs --label --all --sta"),
      "omqueue jobs --label --all --state ",
    );
    assert.equal(
      await complete("omqueue schedules --status ena"),
      "omqueue schedules --status enabled ",
    );
    assert.equal(
      await complete("omqueue logs id --ra"),
      "omqueue logs id --raw ",
    );
    assert.equal(
      await complete("omqueue logs id --raw --js"),
      "omqueue logs id --raw --js",
    );
    assert.equal(
      await complete("omqueue logs --json id --ra"),
      "omqueue logs --json id --ra",
    );
    assert.equal(
      await complete("omqueue logs --raw id --js"),
      "omqueue logs --raw id --js",
    );
    assert.equal(await complete("omqueue output f"), "omqueue output follow ");
    assert.equal(
      await complete("omqueue output read artifact --ra"),
      "omqueue output read artifact --raw ",
    );
    assert.equal(
      await complete("omqueue output follow job-id --ra"),
      "omqueue output follow job-id --raw ",
    );
    assert.equal(
      await complete("omqueue output follow job-id --raw --js"),
      "omqueue output follow job-id --raw --js",
    );
    assert.equal(
      await complete("omqueue trigger definition-id trigger.json --ide"),
      "omqueue trigger definition-id trigger.json --idempotency-key ",
    );
    assert.equal(
      await complete("omqueue trigger definition-id trigger.json --lab"),
      "omqueue trigger definition-id trigger.json --label ",
    );
    assert.equal(
      await complete("omqueue job list --state retry_w"),
      "omqueue job list --state retry_wait ",
    );
    assert.equal(
      await complete("omqueue job list --state queued,cancel_r"),
      "omqueue job list --state queued,cancel_requested ",
    );
    assert.equal(
      await complete("omqueue schedule list --status ena"),
      "omqueue schedule list --status enabled ",
    );
    assert.equal(
      await complete("omqueue schedule list --status enabled,c"),
      "omqueue schedule list --status enabled,completed ",
    );
    assert.equal(
      await complete("omqueue completion z"),
      "omqueue completion zsh ",
    );

    for (const [line, expected] of [
      [
        "omqueue definition apply def",
        "omqueue definition apply definition.json ",
      ],
      ["omqueue schedule apply sch", "omqueue schedule apply schedule.json "],
      [
        "omqueue config validate host",
        "omqueue config validate host-config.json ",
      ],
      [
        "omqueue trigger definition-id tri",
        "omqueue trigger definition-id trigger-input.json ",
      ],
    ] as const) {
      assert.equal(await complete(line), expected);
    }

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
