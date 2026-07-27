import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { after, test } from "node:test";
import { runCli, type CliContext } from "../src/cli.js";
import { QueueDiagnosticError } from "../src/diagnostic.js";
import {
  generateLaunchdManifest,
  generateSystemdUnit,
  LAUNCHD_LABEL,
  LAUNCHD_MANIFEST_NAME,
  startInstalledQueue,
  SYSTEMD_UNIT_NAME,
  type LaunchdStartupService,
  type PlatformServiceState,
  type StartupStartResult,
  type SystemdStartupService,
} from "../src/startup.js";

interface TestStatus {
  readonly queue: {
    readonly state: "ready" | "recovering";
    readonly retryAfterMs?: number;
  };
  readonly daemon: {
    readonly version: string;
    readonly ownerId: string;
    readonly pid: number;
    readonly startedAt: string;
    readonly processStartEvidence: string;
  };
}

const temporaryInstallations: string[] = [];

after(async () => {
  await Promise.all(
    temporaryInstallations.map((path) =>
      rm(path, { recursive: true, force: true }),
    ),
  );
});

const READY_STATUS: TestStatus = {
  queue: { state: "ready" },
  daemon: {
    version: "0.0.0",
    ownerId: "owner-launchd",
    pid: 4100,
    startedAt: "2026-08-01T00:00:00.000Z",
    processStartEvidence: "darwin:launchd-daemon",
  },
};

function unavailable(): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "QUEUE_DAEMON_UNAVAILABLE",
    message: "Queue daemon is unavailable.",
    evidence: { errorCode: "ENOENT" },
    nextAction: "Start the Queue.",
  });
}

class ControlledLaunchdService implements LaunchdStartupService {
  readonly platform = "launchd" as const;
  readonly label = LAUNCHD_LABEL;
  readonly target = `gui/501/${LAUNCHD_LABEL}`;
  readonly calls: string[] = [];
  current: PlatformServiceState;
  failOperation?: "bootstrap" | "bootout" | "kickstart";

  constructor(
    state: PlatformServiceState = { loaded: false, state: "not_loaded" },
  ) {
    this.current = state;
  }

  async inspect(): Promise<PlatformServiceState> {
    this.calls.push("inspect");
    return this.current;
  }

  async bootstrap(manifestPath: string): Promise<void> {
    this.calls.push(`bootstrap:${manifestPath}`);
    if (this.failOperation === "bootstrap")
      throw new Error("controlled bootstrap failure");
    this.current = {
      loaded: true,
      state: "running",
      pid: READY_STATUS.daemon.pid,
    };
  }

  async bootout(): Promise<void> {
    this.calls.push("bootout");
    if (this.failOperation === "bootout")
      throw new Error("controlled bootout failure");
    this.current = { loaded: false, state: "not_loaded" };
  }

  async kickstart(): Promise<void> {
    this.calls.push("kickstart");
    if (this.failOperation === "kickstart")
      throw new Error("controlled kickstart failure");
    this.current = {
      loaded: true,
      state: "running",
      pid: READY_STATUS.daemon.pid,
    };
  }
}

class ControlledSystemdService implements SystemdStartupService {
  readonly platform = "systemd" as const;
  readonly label = SYSTEMD_UNIT_NAME;
  readonly target = SYSTEMD_UNIT_NAME;
  readonly calls: string[] = [];
  current: PlatformServiceState;
  failOperation?: "reload" | "enableStart" | "restart";

  constructor(
    state: PlatformServiceState = { loaded: false, state: "not_loaded" },
  ) {
    this.current = state;
  }

  async inspect(): Promise<PlatformServiceState> {
    this.calls.push("inspect");
    return this.current;
  }

  async reload(): Promise<void> {
    this.calls.push("reload");
    if (this.failOperation === "reload") {
      this.current = { ...this.current, reloadNeeded: true };
      throw new Error("controlled daemon-reload failure");
    }
    this.current = { ...this.current, reloadNeeded: false };
  }

  async enableStart(): Promise<void> {
    this.calls.push("enableStart");
    if (this.failOperation === "enableStart") {
      throw new Error("controlled enable --now failure");
    }
    this.current = {
      loaded: true,
      enabled: true,
      state: "running",
      pid: 5200,
    };
  }

  async restart(): Promise<void> {
    this.calls.push("restart");
    if (this.failOperation === "restart") {
      throw new Error("controlled restart failure");
    }
    this.current = {
      loaded: true,
      enabled: true,
      state: "running",
      pid: 5200,
    };
  }
}

const SYSTEMD_READY_STATUS: TestStatus = {
  queue: { state: "ready" },
  daemon: {
    version: "0.0.0",
    ownerId: "owner-systemd",
    pid: 5200,
    startedAt: "2026-08-02T00:00:00.000Z",
    processStartEvidence: "linux:systemd-daemon",
  },
};

async function installation(): Promise<{
  readonly root: string;
  readonly home: string;
  readonly env: NodeJS.ProcessEnv;
  readonly manifestPath: string;
}> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-startup-"));
  temporaryInstallations.push(root);
  const home = join(root, "home");
  return {
    root,
    home,
    env: {
      HOME: home,
      USER: "ignored-client-user",
      LOGNAME: "ignored-client-logname",
      XDG_CONFIG_HOME: join(root, "config"),
      XDG_STATE_HOME: join(root, "state"),
      UNRELATED_SECRET: "must-not-enter-manifest",
    },
    manifestPath: join(home, "Library", "LaunchAgents", LAUNCHD_MANIFEST_NAME),
  };
}

function systemdManifestPath(install: { readonly root: string }): string {
  return join(install.root, "config", "systemd", "user", SYSTEMD_UNIT_NAME);
}

function sequencedStatus(
  values: readonly (TestStatus | QueueDiagnosticError)[],
): (env: NodeJS.ProcessEnv) => Promise<TestStatus> {
  let index = 0;
  return async () => {
    const value = values[Math.min(index, values.length - 1)];
    index += 1;
    if (value instanceof QueueDiagnosticError) throw value;
    if (value === undefined) throw new Error("status sequence is empty");
    return value;
  };
}

test("launchd manifests preserve valid supplementary Unicode paths", () => {
  const manifest = generateLaunchdManifest(
    {
      executable: "/Applications/OM😀/node",
      arguments: ["/Users/operator/OMQueue😀/bin.js", "daemon", "run"],
    },
    { HOME: "/Users/operator😀" },
  );

  assert.match(manifest, /\/Applications\/OM😀\/node/u);
  assert.match(manifest, /\/Users\/operator\/OMQueue😀\/bin\.js/u);
  assert.match(manifest, /\/Users\/operator😀/u);
  assert.throws(
    () =>
      generateLaunchdManifest(
        { executable: "/Applications/OM\ud800/node", arguments: [] },
        {},
      ),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_MANIFEST_INVALID");
      return true;
    },
  );
});

test("startup start writes a deterministic private launchd manifest and converges repeated starts", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
  } as const;
  const first = await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([
      unavailable(),
      { ...READY_STATUS, queue: { state: "recovering", retryAfterMs: 25 } },
      READY_STATUS,
    ]),
    readinessTimeoutMs: 10,
    readinessPollMs: 1,
    monotonicNow: (() => {
      let now = 0;
      return () => now++;
    })(),
    sleep: async () => undefined,
  });

  assert.equal(first.manifestPath, install.manifestPath);
  assert.equal(first.manifestChanged, true);
  assert.equal(first.queue.state, "ready");
  assert.deepEqual(service.calls, [
    "inspect",
    `bootstrap:${install.manifestPath}`,
    "inspect",
    "inspect",
  ]);
  const manifest = await readFile(install.manifestPath, "utf8");
  assert.match(manifest, /<string>com\.omqueue\.daemon<\/string>/u);
  assert.match(manifest, /<string>\/absolute\/node<\/string>/u);
  assert.match(manifest, /<string>\/absolute\/omqueue\.js<\/string>/u);
  assert.match(manifest, /<string>daemon<\/string>\s*<string>run<\/string>/u);
  assert.doesNotMatch(
    manifest,
    /ignored-client-user|ignored-client-logname|UNRELATED_SECRET|must-not-enter-manifest/u,
  );
  assert.match(manifest, /<key>USER<\/key>\s*<string>operator<\/string>/u);
  assert.equal((await stat(install.manifestPath)).mode & 0o7777, 0o600);
  assert.ok(
    !install.manifestPath.startsWith(install.env.XDG_CONFIG_HOME ?? ""),
  );
  const firstInode = (await stat(install.manifestPath)).ino;

  service.calls.length = 0;
  const second = await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([READY_STATUS, READY_STATUS]),
  });
  assert.equal(second.manifestChanged, false);
  assert.equal((await stat(install.manifestPath)).ino, firstInode);
  assert.deepEqual(service.calls, ["inspect", "inspect"]);
});

test("changed manifest is installed before controlled bootout and bootstrap", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService({
    loaded: true,
    state: "running",
    pid: 4100,
  });
  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command: {
      executable: "/absolute/node-v1",
      arguments: ["/omqueue.js", "daemon", "run"],
    },
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([READY_STATUS, READY_STATUS]),
  });
  service.calls.length = 0;

  const result = await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command: {
      executable: "/absolute/node-v2",
      arguments: ["/omqueue.js", "daemon", "run"],
    },
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([READY_STATUS, READY_STATUS]),
  });

  assert.equal(result.manifestChanged, true);
  assert.deepEqual(service.calls, [
    "inspect",
    "bootout",
    `bootstrap:${install.manifestPath}`,
    "inspect",
  ]);
  assert.match(
    await readFile(install.manifestPath, "utf8"),
    /\/absolute\/node-v2/u,
  );
});

test("an unchanged loaded but stopped service is kick-started without direct daemon launch", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/omqueue.js", "daemon", "run"],
  } as const;
  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  service.current = { loaded: true, state: "exited", lastExitCode: 0 };
  service.calls.length = 0;

  const result = await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });

  assert.equal(result.manifestChanged, false);
  assert.deepEqual(service.calls, ["inspect", "kickstart", "inspect"]);
});

test("a ready foreground daemon is preserved and rejected before adapter mutation", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();

  await assert.rejects(
    startInstalledQueue({
      env: install.env,
      platform: "darwin",
      service,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run"],
      },
      installationUser: { uid: 501, username: "operator" },
      status: async () => ({
        ...READY_STATUS,
        daemon: {
          ...READY_STATUS.daemon,
          pid: 9001,
          ownerId: "foreground-owner",
        },
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_FOREGROUND_DAEMON_RUNNING");
      assert.equal(error.diagnostic.evidence.daemonPid, 9001);
      assert.match(error.diagnostic.nextAction, /kill -TERM 9001/u);
      return true;
    },
  );
  assert.deepEqual(service.calls, ["inspect"]);
  await assert.rejects(readFile(install.manifestPath), { code: "ENOENT" });
});

test("unsupported platforms refuse before inspection or manifest mutation", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  await assert.rejects(
    startInstalledQueue({ env: install.env, platform: "win32", service }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_PLATFORM_UNSUPPORTED");
      assert.match(error.diagnostic.nextAction, /daemon run/u);
      return true;
    },
  );
  assert.deepEqual(service.calls, []);
  await assert.rejects(readFile(install.manifestPath), { code: "ENOENT" });
});

test("atomic manifest replacement failure preserves both the prior and generated adapters for inspection", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command: {
      executable: "/absolute/node-v1",
      arguments: ["/omqueue.js", "daemon", "run"],
    },
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  service.calls.length = 0;

  let generatedPath = "";
  await assert.rejects(
    startInstalledQueue({
      env: install.env,
      platform: "darwin",
      service,
      command: {
        executable: "/absolute/node-v2",
        arguments: ["/omqueue.js", "daemon", "run"],
      },
      installationUser: { uid: 501, username: "operator" },
      status: async () => READY_STATUS,
      manifestFileOperations: {
        rename: async (oldPath) => {
          generatedPath = oldPath;
          throw Object.assign(new Error("controlled rename failure"), {
            code: "EIO",
          });
        },
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_MANIFEST_REPLACE_FAILED");
      assert.equal(
        error.diagnostic.evidence.manifestPath,
        install.manifestPath,
      );
      assert.equal(
        error.diagnostic.evidence.inspectableGeneratedPath,
        generatedPath,
      );
      assert.equal(error.diagnostic.evidence.priorManifestPreserved, true);
      assert.equal(error.diagnostic.evidence.errorCode, "EIO");
      return true;
    },
  );
  assert.match(await readFile(install.manifestPath, "utf8"), /node-v1/u);
  assert.match(await readFile(generatedPath, "utf8"), /node-v2/u);
  assert.deepEqual(service.calls, ["inspect"]);
});

test("readiness deadline bounds hanging preflight and protocol observations", async () => {
  const preflightInstall = await installation();
  const preflightService = new ControlledLaunchdService();
  const never = new Promise<TestStatus>(() => undefined);
  const preflightStarted = performance.now();
  await assert.rejects(
    startInstalledQueue({
      env: preflightInstall.env,
      platform: "darwin",
      service: preflightService,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run"],
      },
      installationUser: { uid: 501, username: "operator" },
      status: async () => await never,
      readinessTimeoutMs: 5,
      readinessPollMs: 1,
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_READINESS_TIMEOUT");
      assert.equal(error.diagnostic.evidence.serviceState, "not_loaded");
      return true;
    },
  );
  assert.ok(performance.now() - preflightStarted < 250);
  await assert.rejects(readFile(preflightInstall.manifestPath), {
    code: "ENOENT",
  });

  const readinessInstall = await installation();
  const readinessService = new ControlledLaunchdService();
  let statusCalls = 0;
  const readinessStarted = performance.now();
  await assert.rejects(
    startInstalledQueue({
      env: readinessInstall.env,
      platform: "darwin",
      service: readinessService,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run"],
      },
      installationUser: { uid: 501, username: "operator" },
      status: async () => {
        statusCalls += 1;
        if (statusCalls === 1) throw unavailable();
        return await never;
      },
      readinessTimeoutMs: 50,
      readinessPollMs: 1,
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_READINESS_TIMEOUT");
      assert.equal(
        error.diagnostic.evidence.queueErrorCode,
        "STARTUP_READINESS_TIMEOUT",
      );
      return true;
    },
  );
  assert.ok(performance.now() - readinessStarted < 250);
  assert.match(
    await readFile(readinessInstall.manifestPath, "utf8"),
    /com\.omqueue\.daemon/u,
  );
});

test("service-control and readiness failures preserve an inspectable generated manifest", async () => {
  const controlInstall = await installation();
  const failedService = new ControlledLaunchdService();
  failedService.failOperation = "bootstrap";
  await assert.rejects(
    startInstalledQueue({
      env: controlInstall.env,
      platform: "darwin",
      service: failedService,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run"],
      },
      installationUser: { uid: 501, username: "operator" },
      status: async () => {
        throw unavailable();
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
      assert.equal(error.diagnostic.evidence.operation, "bootstrap");
      return true;
    },
  );
  assert.match(
    await readFile(controlInstall.manifestPath, "utf8"),
    /com\.omqueue\.daemon/u,
  );

  const timeoutInstall = await installation();
  const stoppedService = new ControlledLaunchdService();
  stoppedService.bootstrap = async function (
    manifestPath: string,
  ): Promise<void> {
    this.calls.push(`bootstrap:${manifestPath}`);
    this.current = { loaded: true, state: "exited", lastExitCode: 2 };
  };
  let now = 0;
  await assert.rejects(
    startInstalledQueue({
      env: timeoutInstall.env,
      platform: "darwin",
      service: stoppedService,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run"],
      },
      installationUser: { uid: 501, username: "operator" },
      status: async () => {
        throw unavailable();
      },
      readinessTimeoutMs: 2,
      readinessPollMs: 1,
      monotonicNow: () => now,
      sleep: async (milliseconds) => {
        now += milliseconds;
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_READINESS_TIMEOUT");
      assert.equal(error.diagnostic.evidence.serviceState, "exited");
      assert.equal(error.diagnostic.evidence.serviceLastExitCode, 2);
      assert.equal(
        error.diagnostic.evidence.manifestPath,
        timeoutInstall.manifestPath,
      );
      return true;
    },
  );
  assert.match(
    await readFile(timeoutInstall.manifestPath, "utf8"),
    /<key>KeepAlive<\/key>/u,
  );
});

test("readiness never accepts a ready Queue owned by a different process", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  await assert.rejects(
    startInstalledQueue({
      env: install.env,
      platform: "darwin",
      service,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run"],
      },
      installationUser: { uid: 501, username: "operator" },
      status: sequencedStatus([
        unavailable(),
        { ...READY_STATUS, daemon: { ...READY_STATUS.daemon, pid: 8123 } },
      ]),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_FOREGROUND_DAEMON_RUNNING");
      assert.equal(
        error.diagnostic.evidence.servicePid,
        READY_STATUS.daemon.pid,
      );
      assert.equal(error.diagnostic.evidence.daemonPid, 8123);
      return true;
    },
  );
  assert.match(
    await readFile(install.manifestPath, "utf8"),
    /com\.omqueue\.daemon/u,
  );
});

test("systemd unit generation safely escapes arguments and environment", () => {
  const unit = generateSystemdUnit(
    {
      executable: "/opt/OM Queue/node",
      arguments: [
        '/opt/omqueue/%i/$HOME/"quoted"/line\nbin.js',
        "daemon",
        "run",
        "--json",
      ],
    },
    {
      HOME: "/home/operator with spaces/%h",
      LOGNAME: "operator",
      PATH: "/usr/bin:/bin",
      USER: "operator",
    },
  );

  assert.match(
    unit,
    /^ExecStart="\/opt\/OM Queue\/node" "\/opt\/omqueue\/%%i\/\$\$HOME\/\\"quoted\\"\/line\\nbin\.js" "daemon" "run" "--json"$/mu,
  );
  assert.match(
    unit,
    /^Environment="HOME=\/home\/operator with spaces\/%%h"$/mu,
  );
  assert.match(unit, /^KillMode=process$/mu);
  assert.match(unit, /^WantedBy=default\.target$/mu);
  assert.doesNotMatch(unit, /\/bin\/(?:ba)?sh|ExecStart=.*-[lc]\b/u);
  assert.throws(
    () =>
      generateSystemdUnit(
        { executable: "/absolute/node", arguments: ["bad\0argument"] },
        {},
      ),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_MANIFEST_INVALID");
      return true;
    },
  );
});

test("startup start writes a deterministic private systemd unit and converges unchanged running service", async () => {
  const install = await installation();
  const manifestPath = systemdManifestPath(install);
  const service = new ControlledSystemdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
  } as const;

  const first = await startInstalledQueue({
    env: {
      ...install.env,
      XDG_RUNTIME_DIR: join(install.root, "runtime"),
    },
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([
      unavailable(),
      { ...SYSTEMD_READY_STATUS, queue: { state: "recovering" } },
      SYSTEMD_READY_STATUS,
    ]),
    readinessTimeoutMs: 10,
    readinessPollMs: 1,
    monotonicNow: (() => {
      let now = 0;
      return () => now++;
    })(),
    sleep: async () => undefined,
  });

  assert.equal(first.platform, "systemd");
  assert.equal(first.label, SYSTEMD_UNIT_NAME);
  assert.equal(first.manifestPath, manifestPath);
  assert.equal(first.manifestChanged, true);
  assert.deepEqual(service.calls, [
    "inspect",
    "reload",
    "enableStart",
    "inspect",
    "inspect",
  ]);
  const unit = await readFile(manifestPath, "utf8");
  assert.match(
    unit,
    /^ExecStart="\/absolute\/node" "\/absolute\/omqueue\.js" "daemon" "run" "--json"$/mu,
  );
  assert.match(unit, /^Environment="USER=operator"$/mu);
  assert.match(unit, /^Environment="LOGNAME=operator"$/mu);
  assert.match(
    unit,
    new RegExp(
      `^Environment="XDG_RUNTIME_DIR=${join(install.root, "runtime").replace(/[.*+?^${}()|[\]\\]/gu, "\\$&")}"$`,
      "mu",
    ),
  );
  assert.doesNotMatch(
    unit,
    /ignored-client-user|ignored-client-logname|UNRELATED_SECRET|must-not-enter-manifest/u,
  );
  assert.equal((await stat(manifestPath)).mode & 0o7777, 0o600);
  const inode = (await stat(manifestPath)).ino;

  service.calls.length = 0;
  const second = await startInstalledQueue({
    env: {
      ...install.env,
      XDG_RUNTIME_DIR: join(install.root, "runtime"),
    },
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([SYSTEMD_READY_STATUS, SYSTEMD_READY_STATUS]),
  });

  assert.equal(second.manifestChanged, false);
  assert.equal((await stat(manifestPath)).ino, inode);
  assert.deepEqual(service.calls, ["inspect", "inspect"]);
});

test("systemd ignores relative XDG overrides in its unit path and service environment", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  const result = await startInstalledQueue({
    env: {
      HOME: install.home,
      XDG_CONFIG_HOME: "relative-config",
      XDG_STATE_HOME: "relative-state",
      XDG_RUNTIME_DIR: "relative-runtime",
    },
    platform: "linux",
    service,
    command: {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });

  assert.equal(
    result.manifestPath,
    join(install.home, ".config", "systemd", "user", SYSTEMD_UNIT_NAME),
  );
  const unit = await readFile(result.manifestPath, "utf8");
  assert.doesNotMatch(unit, /relative-(?:config|state|runtime)|XDG_/u);
});

test("changed systemd unit reloads, enables, and restarts the running owned service", async () => {
  const install = await installation();
  const service = new ControlledSystemdService({
    loaded: true,
    state: "running",
    pid: SYSTEMD_READY_STATUS.daemon.pid,
  });
  await startInstalledQueue({
    env: install.env,
    platform: "linux",
    service,
    command: {
      executable: "/absolute/node-v1",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([SYSTEMD_READY_STATUS, SYSTEMD_READY_STATUS]),
  });
  service.calls.length = 0;

  const result = await startInstalledQueue({
    env: install.env,
    platform: "linux",
    service,
    command: {
      executable: "/absolute/node-v2",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([SYSTEMD_READY_STATUS, SYSTEMD_READY_STATUS]),
  });

  assert.equal(result.manifestChanged, true);
  assert.deepEqual(service.calls, [
    "inspect",
    "reload",
    "enableStart",
    "restart",
    "inspect",
  ]);
  assert.match(
    await readFile(systemdManifestPath(install), "utf8"),
    /\/absolute\/node-v2/u,
  );
});

test("systemd retries a pending daemon reload before accepting unchanged unit content", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  const options = {
    env: install.env,
    platform: "linux",
    service,
    installationUser: { uid: 1000, username: "operator" },
  } as const;
  await startInstalledQueue({
    ...options,
    command: {
      executable: "/absolute/node-v1",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });
  service.calls.length = 0;
  service.failOperation = "reload";

  await assert.rejects(
    startInstalledQueue({
      ...options,
      command: {
        executable: "/absolute/node-v2",
        arguments: ["/omqueue.js", "daemon", "run", "--json"],
      },
      status: async () => SYSTEMD_READY_STATUS,
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
      assert.equal(error.diagnostic.evidence.operation, "reload");
      return true;
    },
  );
  assert.deepEqual(service.calls, ["inspect", "reload"]);
  assert.equal(service.current.reloadNeeded, true);
  assert.match(
    await readFile(systemdManifestPath(install), "utf8"),
    /\/absolute\/node-v2/u,
  );

  service.calls.length = 0;
  delete service.failOperation;
  const retried = await startInstalledQueue({
    ...options,
    command: {
      executable: "/absolute/node-v2",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    status: sequencedStatus([SYSTEMD_READY_STATUS, SYSTEMD_READY_STATUS]),
  });

  assert.equal(retried.manifestChanged, false);
  assert.deepEqual(service.calls, [
    "inspect",
    "reload",
    "enableStart",
    "restart",
    "inspect",
  ]);
  assert.equal(service.current.reloadNeeded, undefined);
});

test("unchanged stopped or disabled systemd units converge without a restart", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/omqueue.js", "daemon", "run", "--json"],
  } as const;
  await startInstalledQueue({
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });
  service.current = { loaded: true, state: "dead", lastExitCode: 0 };
  service.calls.length = 0;

  const result = await startInstalledQueue({
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });

  assert.equal(result.manifestChanged, false);
  assert.deepEqual(service.calls, ["inspect", "enableStart", "inspect"]);

  service.current = {
    loaded: true,
    enabled: false,
    state: "running",
    pid: SYSTEMD_READY_STATUS.daemon.pid,
  };
  service.calls.length = 0;
  const enabled = await startInstalledQueue({
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([SYSTEMD_READY_STATUS, SYSTEMD_READY_STATUS]),
  });
  assert.equal(enabled.manifestChanged, false);
  assert.deepEqual(service.calls, ["inspect", "enableStart", "inspect"]);
});

test("systemd preserves and rejects a foreground Queue owner before unit mutation", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();

  await assert.rejects(
    startInstalledQueue({
      env: install.env,
      platform: "linux",
      service,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run", "--json"],
      },
      installationUser: { uid: 1000, username: "operator" },
      status: async () => ({
        ...SYSTEMD_READY_STATUS,
        daemon: {
          ...SYSTEMD_READY_STATUS.daemon,
          pid: 9002,
          ownerId: "foreground-owner",
        },
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_FOREGROUND_DAEMON_RUNNING");
      assert.equal(error.diagnostic.evidence.unit, SYSTEMD_UNIT_NAME);
      assert.equal(error.diagnostic.evidence.daemonPid, 9002);
      assert.equal(
        error.diagnostic.evidence.manifestPath,
        systemdManifestPath(install),
      );
      assert.match(error.diagnostic.nextAction, /kill -TERM 9002/u);
      return true;
    },
  );
  assert.deepEqual(service.calls, ["inspect"]);
  await assert.rejects(readFile(systemdManifestPath(install)), {
    code: "ENOENT",
  });
});

test("systemd readiness requires active running service PID and ready Queue PID agreement", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();

  await assert.rejects(
    startInstalledQueue({
      env: install.env,
      platform: "linux",
      service,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run", "--json"],
      },
      installationUser: { uid: 1000, username: "operator" },
      status: sequencedStatus([
        unavailable(),
        {
          ...SYSTEMD_READY_STATUS,
          daemon: { ...SYSTEMD_READY_STATUS.daemon, pid: 8124 },
        },
      ]),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_FOREGROUND_DAEMON_RUNNING");
      assert.equal(error.diagnostic.evidence.servicePid, 5200);
      assert.equal(error.diagnostic.evidence.daemonPid, 8124);
      return true;
    },
  );
  assert.match(
    await readFile(systemdManifestPath(install), "utf8"),
    /WantedBy=default\.target/u,
  );
});

test("systemd observations remain bounded by the startup deadline", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  service.inspect = async () => await new Promise(() => undefined);
  const started = performance.now();

  await assert.rejects(
    startInstalledQueue({
      env: install.env,
      platform: "linux",
      service,
      installationUser: { uid: 1000, username: "operator" },
      readinessTimeoutMs: 5,
      readinessPollMs: 1,
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_READINESS_TIMEOUT");
      assert.equal(error.diagnostic.evidence.unit, SYSTEMD_UNIT_NAME);
      assert.equal(error.diagnostic.evidence.serviceState, "not_inspected");
      return true;
    },
  );
  assert.ok(performance.now() - started < 250);
  await assert.rejects(readFile(systemdManifestPath(install)), {
    code: "ENOENT",
  });
});

test("systemd control and readiness failures preserve inspectable unit evidence", async () => {
  const controlInstall = await installation();
  const failedService = new ControlledSystemdService();
  failedService.failOperation = "enableStart";

  await assert.rejects(
    startInstalledQueue({
      env: controlInstall.env,
      platform: "linux",
      service: failedService,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run", "--json"],
      },
      installationUser: { uid: 1000, username: "operator" },
      status: async () => {
        throw unavailable();
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
      assert.equal(error.diagnostic.evidence.operation, "enableStart");
      assert.equal(error.diagnostic.evidence.unit, SYSTEMD_UNIT_NAME);
      assert.equal(
        error.diagnostic.evidence.manifestPath,
        systemdManifestPath(controlInstall),
      );
      assert.equal(error.diagnostic.evidence.serviceState, "not_loaded");
      return true;
    },
  );
  assert.match(
    await readFile(systemdManifestPath(controlInstall), "utf8"),
    /WantedBy=default\.target/u,
  );

  const timeoutInstall = await installation();
  const stoppedService = new ControlledSystemdService();
  stoppedService.enableStart = async function (): Promise<void> {
    this.calls.push("enableStart");
    this.current = { loaded: true, state: "failed", lastExitCode: 2 };
  };
  let now = 0;
  await assert.rejects(
    startInstalledQueue({
      env: timeoutInstall.env,
      platform: "linux",
      service: stoppedService,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run", "--json"],
      },
      installationUser: { uid: 1000, username: "operator" },
      status: async () => {
        throw unavailable();
      },
      readinessTimeoutMs: 2,
      readinessPollMs: 1,
      monotonicNow: () => now,
      sleep: async (milliseconds) => {
        now += milliseconds;
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_READINESS_TIMEOUT");
      assert.equal(error.diagnostic.evidence.serviceState, "failed");
      assert.equal(error.diagnostic.evidence.serviceLastExitCode, 2);
      assert.equal(
        error.diagnostic.evidence.manifestPath,
        systemdManifestPath(timeoutInstall),
      );
      assert.match(error.diagnostic.nextAction, /systemctl --user status/u);
      return true;
    },
  );
});

test("real CLI startup start human and JSON modes present equivalent evidence", async () => {
  const install = await installation();
  const launchdResult: StartupStartResult = {
    platform: "launchd",
    label: LAUNCHD_LABEL,
    target: `gui/501/${LAUNCHD_LABEL}`,
    manifestPath: install.manifestPath,
    manifestChanged: true,
    service: { state: "running", pid: 4100 },
    queue: {
      state: "ready",
      ownerId: "owner-launchd",
      pid: 4100,
      startedAt: "2026-08-01T00:00:00.000Z",
      processStartEvidence: "darwin:launchd-daemon",
    },
  };
  const systemdResult: StartupStartResult = {
    platform: "systemd",
    label: SYSTEMD_UNIT_NAME,
    target: SYSTEMD_UNIT_NAME,
    manifestPath: systemdManifestPath(install),
    manifestChanged: false,
    service: { state: "running", pid: 5200 },
    queue: {
      state: "ready",
      ownerId: "owner-systemd",
      pid: 5200,
      startedAt: "2026-08-02T00:00:00.000Z",
      processStartEvidence: "linux:systemd-daemon",
    },
  };
  const run = async (
    result: StartupStartResult,
    json: boolean,
  ): Promise<{ code: number; stdout: string; stderr: string }> => {
    let stdout = "";
    let stderr = "";
    const context: CliContext = {
      env: install.env,
      io: {
        stdout: { write: (chunk) => (stdout += chunk.toString()) },
        stderr: { write: (chunk) => (stderr += chunk.toString()) },
      },
      readDocument: async () => new Uint8Array(),
      validate: () => {
        throw new Error("not used");
      },
      apply: async () => {
        throw new Error("not used");
      },
      startupStart: async () => result,
    };
    const code = await runCli(
      ["startup", "start", ...(json ? ["--json"] : [])],
      context,
    );
    return { code, stdout, stderr };
  };

  for (const result of [launchdResult, systemdResult]) {
    const human = await run(result, false);
    const json = await run(result, true);
    assert.equal(human.code, 0);
    assert.equal(json.code, 0);
    assert.equal(human.stderr, "");
    assert.equal(json.stderr, "");
    for (const evidence of [
      result.label,
      result.manifestPath,
      String(result.service.pid),
      result.queue.ownerId,
      "ready",
    ]) {
      assert.match(
        human.stdout,
        new RegExp(evidence.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&"), "u"),
      );
    }
    assert.deepEqual(JSON.parse(json.stdout), {
      ok: true,
      operation: "startup start",
      result,
    });
  }
});
