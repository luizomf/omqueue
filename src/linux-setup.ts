import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import {
  link,
  lstat,
  mkdir,
  open,
  readFile,
  realpath,
  rm,
} from "node:fs/promises";
import { userInfo } from "node:os";
import {
  basename,
  dirname,
  isAbsolute,
  join,
  relative,
  resolve,
} from "node:path";
import { fileURLToPath } from "node:url";
import {
  canonicalHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  loadHostConfiguration,
  prepareXdgRoots,
} from "./host-config.js";

export interface LinuxSetupContext {
  readonly env: NodeJS.ProcessEnv;
  readonly platform: string;
  readonly uid: number;
  readonly home: string;
  readonly username: string;
  readonly node: string;
  readonly cli: string;
  readonly run: (
    executable: string,
    args: readonly string[],
    interactive?: boolean,
  ) => string;
}

function quote(value: string): string {
  return `'${value.replaceAll("'", `'\\''`)}'`;
}

async function preparePrivateModes(context: LinuxSetupContext): Promise<void> {
  const { env, uid, home } = context;
  const xdg = (value: string | undefined, fallback: string) =>
    value && isAbsolute(value) ? resolve(value) : fallback;
  const configHome = xdg(env.XDG_CONFIG_HOME, join(home, ".config"));
  const config = join(configHome, "omqueue");
  const state = join(
    xdg(env.XDG_STATE_HOME, join(home, ".local/state")),
    "omqueue",
  );
  const within = (a: string, b: string) => {
    const path = relative(a, b);
    return (
      path === "" ||
      (path !== ".." && !path.startsWith("../") && !isAbsolute(path))
    );
  };
  // Resolve existing ancestors too, before changing permissions on either root.
  async function canonical(path: string): Promise<string> {
    try {
      return await realpath(path);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      return join(await canonical(dirname(path)), basename(path));
    }
  }
  const [realConfig, realState] = await Promise.all([
    canonical(config),
    canonical(state),
  ]);
  if (within(realConfig, realState) || within(realState, realConfig)) {
    throw new Error(
      "Configuration and state roots overlap; use distinct XDG roots before setup.",
    );
  }
  const entries: Array<[string, "directory" | "file", number]> = [
    [config, "directory", 0o700],
    [state, "directory", 0o700],
    [join(state, "run"), "directory", 0o700],
    [join(state, "attempts"), "directory", 0o700],
    [join(config, "config.json"), "file", 0o600],
    ...[
      "queue.sqlite3",
      "queue.sqlite3-wal",
      "queue.sqlite3-shm",
      "queue.sqlite3-journal",
      "queue.pre-migration.sqlite3",
    ].map((name): [string, "file", number] => [
      join(state, name),
      "file",
      0o600,
    ]),
    [join(configHome, "systemd/user/omqueue.service"), "file", 0o600],
    [join(home, ".local/bin/omqueue"), "file", 0o700],
  ];
  if (env.XDG_RUNTIME_DIR && isAbsolute(env.XDG_RUNTIME_DIR)) {
    // Root resolution inspects this child even when its parent forces fallback.
    entries.push([join(env.XDG_RUNTIME_DIR, "omqueue"), "directory", 0o700]);
  }
  const unsafe: string[] = [];
  const repairs: Array<{
    path: string;
    mode: number;
    ino: number;
    dev: number;
  }> = [];
  for (const [path, kind, mode] of entries) {
    try {
      const info = await lstat(path);
      if (
        info.uid !== uid ||
        (kind === "directory"
          ? !info.isDirectory()
          : !info.isFile() || info.nlink !== 1)
      ) {
        unsafe.push(
          `${JSON.stringify(path)}: expected owner UID ${uid} and a real ${kind}${kind === "file" ? " with one link" : ""}; observed UID ${info.uid}`,
        );
      } else if ((info.mode & 0o7777) !== mode) {
        repairs.push({ path, mode, ino: info.ino, dev: info.dev });
      }
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== "ENOENT")
        unsafe.push(
          `${JSON.stringify(path)}: inspection failed (${code ?? "unknown"})`,
        );
    }
  }
  if (unsafe.length) {
    throw new Error(
      `Unsafe installation entries; no permission repairs applied:\n${unsafe.join("\n")}\nConfirm the intended non-root owner and stop any conflicting system service. An authorized administrator must back up the Queue and repair only these verified entries; chmod cannot fix ownership. Setup never chowns paths or deletes Queue state.`,
    );
  }
  for (const repair of repairs) {
    const file = await open(
      repair.path,
      constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
    );
    try {
      const info = await file.stat();
      if (
        info.uid !== uid ||
        info.ino !== repair.ino ||
        info.dev !== repair.dev ||
        (info.isFile() && info.nlink !== 1)
      )
        throw new Error(
          "Installation entry changed during setup; inspect it before rerunning.",
        );
      await file.chmod(repair.mode);
    } finally {
      await file.close();
    }
  }
}

/** Prepare one per-user installation; platform commands have a controlled test adapter. */
export async function setupLinux(context: LinuxSetupContext): Promise<string> {
  const { env, run, uid, username } = context;
  if (context.platform !== "linux" || uid === 0) {
    throw new Error(
      "Linux setup must run as the intended non-root Queue owner, without sudo.",
    );
  }
  if (env.HOME !== context.home) {
    throw new Error(
      "HOME must match the operating-system account's home; do not run setup with another user's HOME.",
    );
  }
  const systemUnit = run("/usr/bin/systemctl", [
    "--system",
    "show",
    "omqueue.service",
    "--property",
    "LoadState",
    "--value",
  ]).trim();
  if (systemUnit !== "not-found") {
    throw new Error(
      "A system-level omqueue.service exists. Have an administrator inspect and disable the duplicate system service before setup; do not run the user's Queue as root.",
    );
  }
  run("/usr/bin/systemctl", [
    "--user",
    "show",
    "--property",
    "Version",
    "--value",
  ]);
  const bin = join(context.home, ".local", "bin", "omqueue");
  const runtimeDefault = env.XDG_RUNTIME_DIR || `/run/user/${uid}`;
  const wrapper = `#!/bin/sh\n# OMQueue Linux setup launcher\nif [ -z "\${XDG_RUNTIME_DIR:-}" ]; then\n  export XDG_RUNTIME_DIR=${quote(runtimeDefault)}\nfi\nexec ${quote(context.node)} ${quote(context.cli)} "$@"\n`;
  async function checkLauncher(): Promise<void> {
    try {
      const info = await lstat(bin);
      if (
        !info.isFile() ||
        info.uid !== uid ||
        info.nlink !== 1 ||
        info.size > 64 * 1024 ||
        (await readFile(bin, "utf8")) !== wrapper
      ) {
        throw new Error(
          `Refusing to overwrite an existing launcher at ${JSON.stringify(bin)}. Move it explicitly or keep using the checkout CLI.`,
        );
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
  }
  await checkLauncher();
  if (
    run("/usr/bin/loginctl", [
      "show-user",
      String(uid),
      "--property",
      "Linger",
      "--value",
    ]).trim() !== "yes"
  ) {
    run(
      "/usr/bin/sudo",
      ["/usr/bin/loginctl", "enable-linger", username],
      true,
    );
    if (
      run("/usr/bin/loginctl", [
        "show-user",
        String(uid),
        "--property",
        "Linger",
        "--value",
      ]).trim() !== "yes"
    ) {
      throw new Error(
        "Lingering was not enabled. Ask an administrator to enable it for the Queue owner, then rerun setup.",
      );
    }
  }
  await preparePrivateModes(context);
  const roots = await prepareXdgRoots(env);
  await mkdir(join(roots.stateRoot, "run"), { recursive: true, mode: 0o700 });
  await mkdir(join(roots.stateRoot, "attempts"), {
    recursive: true,
    mode: 0o700,
  });
  const temporaryConfig = join(roots.configRoot, `.setup-${randomUUID()}.tmp`);
  try {
    const file = await open(temporaryConfig, "wx", 0o600);
    try {
      await file.chmod(0o600);
      await file.writeFile(
        canonicalHostConfiguration(DEFAULT_HOST_CONFIGURATION),
      );
      await file.sync();
    } finally {
      await file.close();
    }
    // Atomic create-if-absent: even a concurrent writer's configuration wins.
    await link(temporaryConfig, roots.configFile);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
  } finally {
    await rm(temporaryConfig, { force: true });
  }
  await loadHostConfiguration(env);
  await mkdir(dirname(bin), { recursive: true });
  try {
    const file = await open(bin, "wx", 0o700);
    try {
      await file.chmod(0o700);
      await file.writeFile(wrapper);
    } finally {
      await file.close();
    }
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    await checkLauncher();
  }
  run(context.node, [context.cli, "startup", "start", "--json"]);
  run(context.node, [context.cli, "status", "--json"]);
  const check = JSON.parse(
    run(context.node, [context.cli, "check", "--json"]),
  ) as { ok?: boolean; check?: { healthy?: boolean } };
  if (check.ok !== true || check.check?.healthy !== true) {
    throw new Error(
      "Startup responded, but Queue check is not healthy. Run omqueue check --json and resolve its findings; setup has not deleted or reset Queue state.",
    );
  }
  return bin;
}

if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const account = userInfo();
  const env = { ...process.env };
  try {
    const bin = await setupLinux({
      env,
      platform: process.platform,
      uid: process.getuid!(),
      home: account.homedir,
      username: account.username,
      node: process.execPath,
      cli: join(dirname(fileURLToPath(import.meta.url)), "bin.js"),
      run(executable, args, interactive = false) {
        const result = spawnSync(executable, args, {
          env,
          encoding: "utf8",
          stdio: interactive ? "inherit" : "pipe",
          timeout: interactive ? 120_000 : 90_000,
          maxBuffer: 2 * 1024 * 1024,
        });
        if (result.error || result.status !== 0) {
          throw new Error(
            `Setup command failed: ${JSON.stringify([executable, ...args])}. Inspect that command as the Queue owner before rerunning setup.`,
          );
        }
        return result.stdout ?? "";
      },
    });
    console.log(
      `Linux setup verified: ${bin}\nAdd $HOME/.local/bin to PATH if needed. Keep this checkout and Node executable in place.\nReady Queue and healthy check verified; no test Job was submitted.`,
    );
  } catch (error) {
    console.error(
      error instanceof Error ? error.message : "Linux setup failed.",
    );
    process.exitCode = 1;
  }
}
