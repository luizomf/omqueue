import assert from "node:assert/strict";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { spawn } from "node:child_process";
import { after, test } from "node:test";
import { runCli, type CliContext } from "../src/cli.js";
import {
  applyHostConfiguration,
  canonicalHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  parseHostConfiguration,
  type HostConfiguration,
} from "../src/host-config.js";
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

function cloneConfiguration(): HostConfiguration {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as HostConfiguration;
}

const temporaryHomes: string[] = [];

after(async () => {
  await Promise.all(temporaryHomes.map((path) => rm(path, REMOVE_TREE)));
});

async function temporaryHome(): Promise<string> {
  const path = await mkdtemp(join(tmpdir(), "omqueue-test-"));
  temporaryHomes.push(path);
  return path;
}

function commandEnvironment(
  home: string,
  overrides: Readonly<Record<string, string>> = {},
): NodeJS.ProcessEnv {
  return {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: "",
    XDG_STATE_HOME: "",
    XDG_RUNTIME_DIR: "",
    ...overrides,
  };
}

async function runCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
  entrypoint = cliPath,
): Promise<CommandResult> {
  return new Promise((resolveResult, reject) => {
    const child = spawn(process.execPath, [entrypoint, ...args], {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => (stdout += chunk));
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolveResult({ code, stdout, stderr }));
  });
}

async function writeDocument(
  home: string,
  configuration: HostConfiguration = cloneConfiguration(),
  name = "host.json",
): Promise<string> {
  const path = join(home, name);
  await writeFile(path, JSON.stringify(configuration), "utf8");
  return path;
}

function mode(statMode: number): number {
  return statMode & 0o7777;
}

test("CLI writes canonical configuration into private, separate default roots", async () => {
  const home = await temporaryHome();
  const configuration = cloneConfiguration();
  (configuration.pathRoots as Record<string, string>).workspace =
    "../workspace";
  (configuration.pathRoots as Record<string, string>).literalHome = "~/project";
  (configuration.pathRoots as Record<string, string>).literalVariable =
    "$HOME/project";
  const document = await writeDocument(home, configuration);

  const result = await runCommand(
    ["config", "apply", document, "--json"],
    commandEnvironment(home),
  );

  assert.equal(result.code, 0, result.stderr);
  const response = JSON.parse(result.stdout) as {
    changed: boolean;
    configFile: string;
    stateRoot: string;
    runtimeRoot: string;
    runtimeSource: string;
  };
  const configRoot = join(home, ".config", "omqueue");
  const stateRoot = join(home, ".local", "state", "omqueue");
  assert.deepEqual(response, {
    ok: true,
    operation: "apply",
    changed: true,
    configVersion: 1,
    configFile: join(configRoot, "config.json"),
    stateRoot,
    runtimeRoot: join(stateRoot, "run"),
    runtimeSource: "state-fallback",
    nextAction:
      "Restart the installed daemon explicitly before expecting it to load this disk configuration.",
  });
  assert.notEqual(configRoot, stateRoot);
  assert.equal(mode((await lstat(configRoot)).mode), 0o700);
  assert.equal(mode((await lstat(stateRoot)).mode), 0o700);
  assert.equal(mode((await lstat(join(stateRoot, "run"))).mode), 0o700);
  assert.equal(mode((await lstat(response.configFile)).mode), 0o600);

  const written = await readFile(response.configFile, "utf8");
  assert.equal(
    written,
    canonicalHostConfiguration(
      parseHostConfiguration(JSON.stringify(configuration)),
    ),
  );
  const parsed = JSON.parse(written) as HostConfiguration;
  assert.deepEqual(parsed.pathRoots, {
    literalHome: "~/project",
    literalVariable: "$HOME/project",
    workspace: "../workspace",
  });
});

test("identical canonical apply converges without replacing the file", async () => {
  const home = await temporaryHome();
  const document = await writeDocument(home);
  const env = commandEnvironment(home);
  const first = await runCommand(["config", "apply", document, "--json"], env);
  assert.equal(first.code, 0, first.stderr);
  const configFile = join(home, ".config", "omqueue", "config.json");
  const before = await lstat(configFile);

  const second = await runCommand(["config", "apply", document, "--json"], env);
  assert.equal(second.code, 0, second.stderr);
  assert.equal(
    (JSON.parse(second.stdout) as { changed: boolean }).changed,
    false,
  );
  const after = await lstat(configFile);
  assert.equal(after.ino, before.ino);
  assert.equal(after.mtimeMs, before.mtimeMs);
});

test("CLI reports replacement failure and preserves the prior file", async () => {
  const home = await temporaryHome();
  const env = commandEnvironment(home);
  const initial = cloneConfiguration();
  await applyHostConfiguration(JSON.stringify(initial), env);
  const configFile = join(home, ".config", "omqueue", "config.json");
  const prior = await readFile(configFile);

  const replacement = cloneConfiguration();
  (replacement.dispatcher as { capacity: number }).capacity = 3;
  const document = await writeDocument(home, replacement);
  let stdout = "";
  let stderr = "";
  const context: CliContext = {
    env,
    io: {
      stdout: { write: (chunk) => (stdout += chunk) },
      stderr: { write: (chunk) => (stderr += chunk) },
    },
    readDocument: readFile,
    validate: parseHostConfiguration,
    apply: (input, applyEnv) =>
      applyHostConfiguration(input, applyEnv, {
        rename: async () => {
          throw new Error("injected rename failure");
        },
      }),
  };

  const code = await runCli(["config", "apply", document, "--json"], context);

  assert.equal(code, 2);
  assert.equal(stdout, "");
  const response = JSON.parse(stderr) as { error: { code: string } };
  assert.equal(response.error.code, "HOST_CONFIG_REPLACE_FAILED");
  assert.deepEqual(await readFile(configFile), prior);
});

test("validation succeeds without creating XDG roots", async () => {
  const home = await temporaryHome();
  const document = await writeDocument(home);
  const result = await runCommand(
    ["config", "validate", document, "--json"],
    commandEnvironment(home),
  );

  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), {
    ok: true,
    operation: "validate",
    configVersion: 1,
  });
  await assert.rejects(lstat(join(home, ".config", "omqueue")), {
    code: "ENOENT",
  });
});

test("package-style executable symlink invokes the CLI", async () => {
  const home = await temporaryHome();
  const document = await writeDocument(home);
  const linkedCli = join(home, "omqueue");
  await symlink(cliPath, linkedCli);

  const result = await runCommand(
    ["config", "validate", document, "--json"],
    commandEnvironment(home),
    linkedCli,
  );

  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout), {
    ok: true,
    operation: "validate",
    configVersion: 1,
  });
});

test("CLI strictly rejects malformed, unsupported, unknown, and invalid documents", async (t) => {
  const home = await temporaryHome();
  const valid = cloneConfiguration();
  const cases: ReadonlyArray<{
    name: string;
    input: string;
    code: string;
    path?: string;
  }> = [
    {
      name: "malformed JSON",
      input: '{"configVersion": 1,}',
      code: "HOST_CONFIG_MALFORMED",
    },
    {
      name: "duplicate field",
      input: JSON.stringify(valid).replace(
        '"capacity":2',
        '"capacity":2,"capacity":3',
      ),
      code: "HOST_CONFIG_MALFORMED",
    },
    {
      name: "unsupported version with future fields",
      input: JSON.stringify({ configVersion: 2, futureSetting: true }),
      code: "HOST_CONFIG_VERSION_UNSUPPORTED",
      path: "/configVersion",
    },
    {
      name: "unknown field",
      input: JSON.stringify({ ...valid, daemon: {} }),
      code: "HOST_CONFIG_INVALID",
      path: "/daemon",
    },
    {
      name: "missing field",
      input: JSON.stringify({
        configVersion: 1,
        pathRoots: {},
        dispatcher: valid.dispatcher,
        supervision: valid.supervision,
        resources: valid.resources,
      }),
      code: "HOST_CONFIG_INVALID",
      path: "/retention",
    },
    {
      name: "invalid Path root",
      input: JSON.stringify({ ...valid, pathRoots: { work: "" } }),
      code: "HOST_CONFIG_INVALID",
      path: "/pathRoots/work",
    },
    {
      name: "invalid host limit",
      input: JSON.stringify({
        ...valid,
        resources: { ...valid.resources, attemptOutputBytes: 0 },
      }),
      code: "HOST_CONFIG_INVALID",
      path: "/resources/attemptOutputBytes",
    },
  ];

  for (const testCase of cases) {
    await t.test(testCase.name, async () => {
      const document = join(home, `${testCase.name.replaceAll(" ", "-")}.json`);
      await writeFile(document, testCase.input, "utf8");
      const result = await runCommand(
        ["config", "validate", document, "--json"],
        commandEnvironment(home),
      );
      assert.equal(result.code, 2);
      const response = JSON.parse(result.stderr) as {
        ok: boolean;
        error: {
          code: string;
          evidence: { path?: string };
          nextAction: string;
        };
      };
      assert.equal(response.ok, false);
      assert.equal(response.error.code, testCase.code);
      assert.equal(response.error.evidence.path, testCase.path);
      assert.ok(response.error.nextAction.length > 0);
    });
  }
});

test("invalid apply preserves the prior Host configuration", async () => {
  const home = await temporaryHome();
  const env = commandEnvironment(home);
  const validDocument = await writeDocument(home);
  const first = await runCommand(
    ["config", "apply", validDocument, "--json"],
    env,
  );
  assert.equal(first.code, 0, first.stderr);
  const configFile = join(home, ".config", "omqueue", "config.json");
  const prior = await readFile(configFile);
  const invalidDocument = join(home, "invalid.json");
  await writeFile(
    invalidDocument,
    JSON.stringify({ ...cloneConfiguration(), unknown: true }),
  );

  const result = await runCommand(
    ["config", "apply", invalidDocument, "--json"],
    env,
  );

  assert.equal(result.code, 2);
  assert.equal(
    (JSON.parse(result.stderr) as { error: { code: string } }).error.code,
    "HOST_CONFIG_INVALID",
  );
  assert.deepEqual(await readFile(configFile), prior);
});

test("safe XDG runtime is used without changing parent permissions", async () => {
  const home = await temporaryHome();
  const configHome = join(home, "xdg-config");
  const stateHome = join(home, "xdg-state");
  const runtimeHome = join(home, "xdg-runtime");
  await mkdir(configHome, { mode: 0o755 });
  await mkdir(stateHome, { mode: 0o755 });
  await mkdir(runtimeHome, { mode: 0o700 });
  // mkdir modes are masked by the inherited umask; set the fixtures exactly.
  await chmod(configHome, 0o755);
  await chmod(stateHome, 0o755);
  await chmod(runtimeHome, 0o700);
  const document = await writeDocument(home);

  const result = await runCommand(
    ["config", "apply", document, "--json"],
    commandEnvironment(home, {
      XDG_CONFIG_HOME: configHome,
      XDG_STATE_HOME: stateHome,
      XDG_RUNTIME_DIR: runtimeHome,
    }),
  );

  assert.equal(result.code, 0, result.stderr);
  const response = JSON.parse(result.stdout) as {
    runtimeRoot: string;
    runtimeSource: string;
  };
  assert.equal(response.runtimeRoot, join(runtimeHome, "omqueue"));
  assert.equal(response.runtimeSource, "xdg");
  assert.equal(mode((await lstat(runtimeHome)).mode), 0o700);
  assert.equal(mode((await lstat(configHome)).mode), 0o755);
  assert.equal(mode((await lstat(stateHome)).mode), 0o755);
  assert.equal(mode((await lstat(join(configHome, "omqueue"))).mode), 0o700);
  assert.equal(mode((await lstat(join(stateHome, "omqueue"))).mode), 0o700);
  assert.equal(mode((await lstat(join(runtimeHome, "omqueue"))).mode), 0o700);
});

test("unsafe or unavailable XDG runtime falls back to the private state run root", async (t) => {
  for (const setup of ["missing", "broad-permissions"] as const) {
    await t.test(setup, async () => {
      const home = await temporaryHome();
      const runtimeHome = join(home, "runtime");
      if (setup === "broad-permissions") {
        await mkdir(runtimeHome, { mode: 0o755 });
        await chmod(runtimeHome, 0o755);
      }
      const document = await writeDocument(home);
      const result = await runCommand(
        ["config", "apply", document, "--json"],
        commandEnvironment(home, { XDG_RUNTIME_DIR: runtimeHome }),
      );
      assert.equal(result.code, 0, result.stderr);
      const response = JSON.parse(result.stdout) as {
        stateRoot: string;
        runtimeRoot: string;
        runtimeSource: string;
      };
      assert.equal(response.runtimeRoot, join(response.stateRoot, "run"));
      assert.equal(response.runtimeSource, "state-fallback");
      assert.equal(mode((await lstat(response.runtimeRoot)).mode), 0o700);
      if (setup === "broad-permissions") {
        assert.equal(mode((await lstat(runtimeHome)).mode), 0o755);
      }
    });
  }
});

test("unsafe existing XDG runtime root fails even when its parent requires fallback", async () => {
  const home = await temporaryHome();
  const runtimeHome = join(home, "runtime");
  const runtimeRoot = join(runtimeHome, "omqueue");
  await mkdir(runtimeRoot, { recursive: true, mode: 0o755 });
  await chmod(runtimeHome, 0o755);
  await chmod(runtimeRoot, 0o755);
  const document = await writeDocument(home);

  const result = await runCommand(
    ["config", "apply", document, "--json"],
    commandEnvironment(home, { XDG_RUNTIME_DIR: runtimeHome }),
  );

  assert.equal(result.code, 2);
  const error = (
    JSON.parse(result.stderr) as {
      error: { code: string; evidence: { path: string }; nextAction: string };
    }
  ).error;
  assert.equal(error.code, "PRIVATE_PATH_UNSAFE");
  assert.equal(error.evidence.path, runtimeRoot);
  assert.match(error.nextAction, /chmod 700/);
  assert.equal(mode((await lstat(runtimeHome)).mode), 0o755);
  assert.equal(mode((await lstat(runtimeRoot)).mode), 0o755);
});

test(
  "root creation permission failure has an actionable diagnostic",
  { skip: process.getuid?.() === 0 },
  async () => {
    const home = await temporaryHome();
    const configHome = join(home, "locked-config");
    await mkdir(configHome, { mode: 0o500 });
    await chmod(configHome, 0o500);
    const document = await writeDocument(home);

    const result = await runCommand(
      ["config", "apply", document, "--json"],
      commandEnvironment(home, { XDG_CONFIG_HOME: configHome }),
    );

    assert.equal(result.code, 2);
    const error = (
      JSON.parse(result.stderr) as {
        error: {
          code: string;
          evidence: { path: string; parent: string; errorCode: string };
          nextAction: string;
        };
      }
    ).error;
    assert.equal(error.code, "PRIVATE_PATH_CREATE_FAILED");
    assert.equal(error.evidence.path, join(configHome, "omqueue"));
    assert.equal(error.evidence.parent, configHome);
    assert.ok(["EACCES", "EPERM"].includes(error.evidence.errorCode));
    assert.match(error.nextAction, /write and search access/);
    assert.equal(mode((await lstat(configHome)).mode), 0o500);
  },
);

test("unsafe existing OMQueue-owned permissions fail without automatic repair", async () => {
  const home = await temporaryHome();
  const stateRoot = join(home, ".local", "state", "omqueue");
  await mkdir(stateRoot, { recursive: true, mode: 0o755 });
  await chmod(stateRoot, 0o755);
  const document = await writeDocument(home);

  const result = await runCommand(
    ["config", "apply", document, "--json"],
    commandEnvironment(home),
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: {
      code: string;
      evidence: { path: string; actualMode: string; expectedMode: string };
      nextAction: string;
    };
  };
  assert.equal(response.error.code, "PRIVATE_PATH_UNSAFE");
  assert.equal(response.error.evidence.path, stateRoot);
  assert.equal(response.error.evidence.actualMode, "0755");
  assert.equal(response.error.evidence.expectedMode, "0700");
  assert.match(response.error.nextAction, /chmod 700/);
  assert.equal(mode((await lstat(stateRoot)).mode), 0o755);
});

test("unsafe existing Host configuration permissions fail without repair", async () => {
  const home = await temporaryHome();
  const env = commandEnvironment(home);
  const document = await writeDocument(home);
  const first = await runCommand(["config", "apply", document, "--json"], env);
  assert.equal(first.code, 0, first.stderr);
  const configFile = join(home, ".config", "omqueue", "config.json");
  await chmod(configFile, 0o644);

  const result = await runCommand(["config", "apply", document, "--json"], env);

  assert.equal(result.code, 2);
  const error = (
    JSON.parse(result.stderr) as {
      error: {
        code: string;
        evidence: { path: string; actualMode: string };
        nextAction: string;
      };
    }
  ).error;
  assert.equal(error.code, "PRIVATE_PATH_UNSAFE");
  assert.equal(error.evidence.path, configFile);
  assert.equal(error.evidence.actualMode, "0644");
  assert.match(error.nextAction, /chmod 600/);
  assert.equal(mode((await lstat(configFile)).mode), 0o644);
});

test("configuration and state roots must be distinct", async (t) => {
  for (const layout of ["same", "nested"] as const) {
    await t.test(layout, async () => {
      const home = await temporaryHome();
      const shared = join(home, "shared");
      const document = await writeDocument(home);
      const result = await runCommand(
        ["config", "apply", document, "--json"],
        commandEnvironment(home, {
          XDG_CONFIG_HOME: shared,
          XDG_STATE_HOME:
            layout === "same" ? shared : join(shared, "omqueue", "nested"),
        }),
      );

      assert.equal(result.code, 2);
      const response = JSON.parse(result.stderr) as {
        error: { code: string; nextAction: string };
      };
      assert.equal(response.error.code, "XDG_ROOTS_NOT_DISTINCT");
      assert.match(response.error.nextAction, /XDG_CONFIG_HOME/);
    });
  }
});
