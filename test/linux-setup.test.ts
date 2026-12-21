import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  chmod,
  link,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setupLinux, type LinuxSetupContext } from "../src/linux-setup.js";
import { runCli } from "../src/cli.js";
import {
  applyHostConfiguration,
  parseHostConfiguration,
} from "../src/host-config.js";
import { REMOVE_TREE } from "./remove-tree.js";

async function checkResponse(healthy: boolean): Promise<string> {
  let stdout = "";
  const code = await runCli(["check", "--json"], {
    env: {},
    io: {
      stdout: { write: (chunk) => (stdout += chunk) },
      stderr: { write: () => assert.fail("unexpected CLI error") },
    },
    readDocument: readFile,
    validate: parseHostConfiguration,
    apply: applyHostConfiguration,
    check: async () => ({
      healthy,
      checkedAt: "2026-01-01T00:00:00.000Z",
      summary: [],
      sources: [],
      findingCount: healthy ? 0 : 1,
      findings: [],
      hasMore: false,
      limit: 50,
      nextAction: "test observation",
    }),
  });
  assert.equal(code, 0);
  return stdout;
}

async function fixture(t: TestContext) {
  const home = await mkdtemp(join(tmpdir(), "omqueue-setup-"));
  t.after(() => rm(home, REMOVE_TREE));
  const calls: string[][] = [];
  const healthyCheck = await checkResponse(true);
  const context: LinuxSetupContext = {
    env: { HOME: home },
    platform: "linux",
    uid: process.getuid!(),
    home,
    username: "test-owner",
    node: process.execPath,
    cli: join(home, "checkout", "dist", "src", "bin.js"),
    run: (executable, args) => {
      calls.push([executable, ...args]);
      if (args.includes("LoadState")) return "not-found\n";
      if (args.includes("Linger")) return "yes\n";
      if (args[1] === "check") return healthyCheck;
      return "";
    },
  };
  return { home, calls, context };
}

test("Linux setup creates private defaults and a pinned user CLI, then verifies startup", async (t) => {
  const { home, calls, context } = await fixture(t);
  const result = await setupLinux(context);
  const config = join(home, ".config", "omqueue", "config.json");
  assert.equal(
    JSON.parse(await readFile(config, "utf8")).dispatcher.capacity,
    2,
  );
  assert.equal((await lstat(config)).mode & 0o777, 0o600);
  for (const relative of [
    ".config/omqueue",
    ".local/state/omqueue",
    ".local/state/omqueue/run",
    ".local/state/omqueue/attempts",
  ]) {
    assert.equal((await lstat(join(home, relative))).mode & 0o777, 0o700);
  }
  assert.equal(result, join(home, ".local", "bin", "omqueue"));
  assert.match(await readFile(result, "utf8"), /exec .* "\$@"/);
  assert.deepEqual(
    calls.slice(-3).map((call) => call.slice(2)),
    [
      ["startup", "start", "--json"],
      ["status", "--json"],
      ["check", "--json"],
    ],
  );
});

test("repeated Linux setup repairs owned modes without replacing configuration or history", async (t) => {
  const { home, context } = await fixture(t);
  await setupLinux(context);
  const config = join(home, ".config/omqueue/config.json");
  const custom = JSON.parse(await readFile(config, "utf8"));
  custom.dispatcher.capacity = 3;
  const bytes = JSON.stringify(custom);
  await writeFile(config, bytes);
  const state = join(home, ".local/state/omqueue");
  const database = join(state, "queue.sqlite3");
  await writeFile(database, "existing database must not be rewritten");
  await mkdir(join(state, "unrelated"));
  await chmod(join(state, "unrelated"), 0o755);
  const unchanged = await lstat(config);
  for (const path of [
    join(home, ".config/omqueue"),
    state,
    join(state, "run"),
    join(state, "attempts"),
  ])
    await chmod(path, 0o755);
  await chmod(config, 0o644);
  await chmod(database, 0o644);
  await setupLinux(context);
  assert.equal(await readFile(config, "utf8"), bytes);
  assert.equal((await lstat(config)).ino, unchanged.ino);
  assert.equal(
    await readFile(database, "utf8"),
    "existing database must not be rewritten",
  );
  assert.equal((await lstat(database)).mode & 0o777, 0o600);
  assert.equal((await lstat(join(state, "attempts"))).mode & 0o777, 0o700);
  assert.equal((await lstat(join(state, "unrelated"))).mode & 0o777, 0o755);
});

test("Linux setup leaves an unrelated launcher untouched", async (t) => {
  const { home, context } = await fixture(t);
  const bin = join(home, ".local/bin/omqueue");
  await mkdir(join(home, ".local/bin"), { recursive: true });
  await writeFile(bin, "#!/bin/sh\nexit 42\n");
  await chmod(bin, 0o755);
  await assert.rejects(setupLinux(context), /Refusing to overwrite/);
  assert.equal((await lstat(bin)).mode & 0o777, 0o755);
  assert.equal(await readFile(bin, "utf8"), "#!/bin/sh\nexit 42\n");
  await assert.rejects(lstat(join(home, ".config/omqueue/config.json")), {
    code: "ENOENT",
  });
});

test("Linux setup rejects root, non-Linux and a different account HOME before commands", async (t) => {
  const { context, calls } = await fixture(t);
  for (const override of [
    { uid: 0 },
    { platform: "darwin" },
    { home: "/another-owner" },
  ]) {
    await assert.rejects(
      setupLinux({ ...context, ...override }),
      /non-root|HOME/,
    );
  }
  assert.deepEqual(calls, []);
});

test("Linux setup refuses a system service without controlling it", async (t) => {
  const { context, home } = await fixture(t);
  const calls: string[][] = [];
  await assert.rejects(
    setupLinux({
      ...context,
      run(executable, args) {
        calls.push([executable, ...args]);
        return "loaded\n";
      },
    }),
    /system-level/,
  );
  assert.equal(calls.length, 1);
  await assert.rejects(lstat(join(home, ".config")), { code: "ENOENT" });
});

test("Linux setup reports unsafe links together and makes no mode repairs", async (t) => {
  const { context, home } = await fixture(t);
  await setupLinux(context);
  const state = join(home, ".local/state/omqueue");
  const outside = join(home, "outside");
  await writeFile(outside, "untouched");
  await chmod(outside, 0o644);
  await symlink(outside, join(state, "queue.sqlite3"));
  await link(outside, join(state, "queue.pre-migration.sqlite3"));
  await chmod(state, 0o755);
  await assert.rejects(setupLinux(context), (error: Error) => {
    assert.match(error.message, /queue.sqlite3/);
    assert.match(error.message, /queue.pre-migration.sqlite3/);
    assert.match(error.message, /chmod cannot fix ownership/);
    return true;
  });
  assert.equal((await lstat(state)).mode & 0o777, 0o755);
  assert.equal((await lstat(outside)).mode & 0o777, 0o644);
  assert.equal(await readFile(outside, "utf8"), "untouched");
});

test("Linux setup enables and verifies lingering only when absent", async (t) => {
  const { context } = await fixture(t);
  let linger = false;
  const admin: string[][] = [];
  const run: LinuxSetupContext["run"] = (executable, args, interactive) => {
    if (args.includes("Linger")) return linger ? "yes\n" : "no\n";
    if (executable === "/usr/bin/sudo") {
      assert.equal(interactive, true);
      admin.push([...args]);
      linger = true;
      return "";
    }
    return context.run(executable, args);
  };
  await setupLinux({ ...context, run });
  await setupLinux({ ...context, run });
  assert.deepEqual(admin, [
    ["/usr/bin/loginctl", "enable-linger", "test-owner"],
  ]);
});

test("Linux setup never reports a degraded check as verified", async (t) => {
  const { context } = await fixture(t);
  const degradedCheck = await checkResponse(false);
  await assert.rejects(
    setupLinux({
      ...context,
      run(executable, args) {
        if (args[1] === "check") return degradedCheck;
        return context.run(executable, args);
      },
    }),
    /check is not healthy/,
  );
});

test("Linux setup preserves an invalid existing configuration and does not start", async (t) => {
  const { context, home, calls } = await fixture(t);
  await setupLinux(context);
  const config = join(home, ".config/omqueue/config.json");
  await writeFile(config, "invalid existing configuration");
  calls.length = 0;
  await assert.rejects(setupLinux(context), /not valid JSON/);
  assert.equal(
    await readFile(config, "utf8"),
    "invalid existing configuration",
  );
  assert.equal(
    calls.some((args) => args.includes("startup")),
    false,
  );
});

test("installed CLI restores setup's runtime default in a headless environment", async (t) => {
  const { context, home } = await fixture(t);
  const runtime = join(home, "runtime");
  await mkdir(runtime, { mode: 0o700 });
  await mkdir(join(home, "checkout/dist/src"), { recursive: true });
  await writeFile(
    context.cli,
    'console.log(process.env.XDG_RUNTIME_DIR ?? "unset");',
  );
  const bin = await setupLinux({
    ...context,
    env: { ...context.env, XDG_RUNTIME_DIR: runtime },
  });
  const missing = spawnSync(bin, [], { env: { HOME: home }, encoding: "utf8" });
  assert.equal(missing.status, 0);
  assert.equal(missing.stdout.trim(), runtime);
  const explicit = spawnSync(bin, [], {
    env: { HOME: home, XDG_RUNTIME_DIR: "/explicit-runtime" },
    encoding: "utf8",
  });
  assert.equal(explicit.status, 0);
  assert.equal(explicit.stdout.trim(), "/explicit-runtime");
});

test("Linux setup rejects an unsafe runtime candidate before repairing other paths even when its parent is unusable", async (t) => {
  const { context, home } = await fixture(t);
  const state = join(home, ".local/state/omqueue");
  const runtime = join(home, "public-runtime");
  await mkdir(runtime);
  await chmod(runtime, 0o755);
  const configured = {
    ...context,
    env: { ...context.env, XDG_RUNTIME_DIR: runtime },
  };
  await setupLinux(configured);
  await symlink(state, join(runtime, "omqueue"));
  await chmod(state, 0o755);
  await assert.rejects(setupLinux(configured), /Unsafe installation entries/);
  assert.equal((await lstat(state)).mode & 0o777, 0o755);
  assert.equal((await lstat(runtime)).mode & 0o777, 0o755);
});
