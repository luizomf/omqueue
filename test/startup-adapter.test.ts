import assert from "node:assert/strict";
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
import { performance } from "node:perf_hooks";
import { after, test } from "node:test";
import { runCli, type CliContext } from "../src/cli.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "../src/diagnostic.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
} from "../src/host-config.js";
import {
  requestQueueDefinitionApply,
  requestQueueDefinitionEnable,
  requestQueueEventCatchUp,
  requestQueueJobInspect,
  requestQueueOutputRead,
  requestQueueTrigger,
  type QueueStatus,
} from "../src/protocol.js";
import {
  generateLaunchdManifest,
  generateSystemdUnit,
  LAUNCHD_LABEL,
  LAUNCHD_MANIFEST_NAME,
  LaunchdUserService,
  observeStartupStatus,
  removeInstalledQueue,
  restartInstalledQueue,
  startInstalledQueue,
  stopInstalledQueue,
  SYSTEMD_UNIT_NAME,
  type LaunchctlRunner,
  type LaunchdStartupService,
  type PlatformServiceState,
  type StartupRemoveResult,
  type StartupStartResult,
  type StartupStopResult,
  type StartupStatusResult,
  type SystemdStartupService,
} from "../src/startup.js";
import { REMOVE_TREE } from "./remove-tree.js";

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
    temporaryInstallations.map((path) => rm(path, REMOVE_TREE)),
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

class InProcessLaunchdService implements LaunchdStartupService {
  readonly platform = "launchd" as const;
  readonly label = LAUNCHD_LABEL;
  readonly target = `gui/${process.getuid?.() ?? 501}/${LAUNCHD_LABEL}`;
  current: PlatformServiceState = { loaded: false, state: "not_loaded" };
  #controller: AbortController | undefined;
  #completion: Promise<void> | undefined;

  constructor(private readonly env: NodeJS.ProcessEnv) {}

  async inspect(): Promise<PlatformServiceState> {
    return this.current;
  }

  async bootstrap(_manifestPath: string): Promise<void> {
    const controller = new AbortController();
    let ready!: (status: QueueStatus) => void;
    const readyStatus = new Promise<QueueStatus>(
      (resolve) => (ready = resolve),
    );
    const completion = runForegroundDaemon({
      env: { ...this.env, OMQUEUE_STARTUP_ADAPTER: "launchd" },
      stopSignal: controller.signal,
      onReady: ({ status }) => ready(status),
    });
    const status = await Promise.race([
      readyStatus,
      completion.then(() => {
        throw new Error("in-process Queue daemon stopped before readiness");
      }),
    ]);
    this.#controller = controller;
    this.#completion = completion;
    this.current = {
      loaded: true,
      state: "running",
      pid: status.daemon.pid,
    };
  }

  async bootout(): Promise<void> {
    this.#controller?.abort();
    await this.#completion;
    this.#controller = undefined;
    this.#completion = undefined;
    this.current = { loaded: false, state: "not_loaded" };
  }

  async kickstart(): Promise<void> {
    await this.bootstrap("");
  }

  async close(): Promise<void> {
    if (this.#completion !== undefined) await this.bootout();
  }
}

class ControlledSystemdService implements SystemdStartupService {
  readonly platform = "systemd" as const;
  readonly label = SYSTEMD_UNIT_NAME;
  readonly target = SYSTEMD_UNIT_NAME;
  readonly calls: string[] = [];
  current: PlatformServiceState;
  failOperation?: "reload" | "enableStart" | "restart" | "disableStop";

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

  async disableStop(): Promise<void> {
    this.calls.push("disableStop");
    if (this.failOperation === "disableStop") {
      throw new Error("controlled disable --now failure");
    }
    this.current = {
      loaded: true,
      enabled: false,
      state: "dead",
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
  assert.match(
    manifest,
    /<key>ProcessType<\/key>\s*<string>Standard<\/string>/u,
  );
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

// Scripted launchctl: bootout succeeds at once, but `print` keeps finding
// the service for `listedAfterBootout` more calls, as launchd does while it
// finishes unloading asynchronously.
function scriptedLaunchctl(listedAfterBootout: number): {
  readonly runner: LaunchctlRunner;
  readonly calls: string[];
} {
  const calls: string[] = [];
  let bootedOut = false;
  let listed = listedAfterBootout;
  const runner: LaunchctlRunner = async ([operation]) => {
    calls.push(operation ?? "");
    if (operation === "bootout") {
      bootedOut = true;
      return { exitCode: 0, stdout: "", stderr: "" };
    }
    if (operation === "bootstrap") {
      return bootedOut && listed > 0
        ? {
            exitCode: 5,
            stdout: "",
            stderr: "Bootstrap failed: 5: Input/output error",
          }
        : { exitCode: 0, stdout: "", stderr: "" };
    }
    if (bootedOut && listed <= 0) {
      return {
        exitCode: 113,
        stdout: "",
        stderr: `Could not find service "${LAUNCHD_LABEL}" in domain`,
      };
    }
    listed -= 1;
    return {
      exitCode: 0,
      stdout: "\tstate = running\n\tpid = 4242\n",
      stderr: "",
    };
  };
  return { runner, calls };
}

test("launchd bootout waits until launchd stops listing the service, so bootstrap does not race it", async () => {
  const launchctl = scriptedLaunchctl(3);
  const service = new LaunchdUserService(
    501,
    {},
    { launchctl: launchctl.runner, bootoutPollMs: 1 },
  );
  await service.bootout();
  assert.deepEqual(launchctl.calls, [
    "bootout",
    "print",
    "print",
    "print",
    "print",
  ]);
  assert.deepEqual(await service.inspect(), {
    loaded: false,
    state: "not_loaded",
  });
  await service.bootstrap("/manifest.plist");
});

test("launchd bootout reports a service that is still listed after the bounded wait", async () => {
  const launchctl = scriptedLaunchctl(Number.POSITIVE_INFINITY);
  const service = new LaunchdUserService(
    501,
    {},
    { launchctl: launchctl.runner, bootoutSettleMs: 30, bootoutPollMs: 5 },
  );
  await assert.rejects(service.bootout(), (error: unknown) => {
    assert.ok(error instanceof QueueDiagnosticError);
    assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
    assert.equal(error.diagnostic.evidence.operation, "boot out");
    assert.match(error.diagnostic.nextAction, /startup start/u);
    return true;
  });
  assert.equal(launchctl.calls.includes("bootstrap"), false);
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
      // A frozen clock keeps slow I/O from spending the budget before the
      // observation under test starts; the timer still bounds the hang.
      monotonicNow: () => 0,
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
  // Unbounded setup work slower than the whole budget (a loaded host) must not
  // change which observation the deadline reports (#211).
  const bootstrap = readinessService.bootstrap.bind(readinessService);
  readinessService.bootstrap = async (manifestPath: string) => {
    await bootstrap(manifestPath);
    await new Promise((resolve) => setTimeout(resolve, 25));
  };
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
      readinessTimeoutMs: 20,
      readinessPollMs: 1,
      monotonicNow: () => 0,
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

test("daemon-independent Startup status keeps installation, platform, Queue, and ownership states independent", async () => {
  const command = {
    executable: "/absolute/node",
    arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
  } as const;
  const owner = { uid: process.getuid?.() ?? 1000, username: "operator" };

  const writeExpected = async (
    install: Awaited<ReturnType<typeof installation>>,
    platform: "darwin" | "linux",
    drift = false,
  ): Promise<void> => {
    const path =
      platform === "darwin"
        ? install.manifestPath
        : systemdManifestPath(install);
    const environment = {
      HOME: install.home,
      LOGNAME: owner.username,
      OMQUEUE_STARTUP_ADAPTER: platform === "darwin" ? "launchd" : "systemd",
      PATH: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
      USER: owner.username,
      XDG_CONFIG_HOME: install.env.XDG_CONFIG_HOME as string,
      XDG_STATE_HOME: install.env.XDG_STATE_HOME as string,
    };
    const content =
      platform === "darwin"
        ? generateLaunchdManifest(command, environment)
        : generateSystemdUnit(command, environment);
    await mkdir(dirname(path), { recursive: true, mode: 0o700 });
    await writeFile(path, drift ? `${content}# drift\n` : content, {
      mode: 0o600,
    });
  };

  for (const platform of ["darwin", "linux"] as const) {
    const install = await installation();
    const ready = platform === "darwin" ? READY_STATUS : SYSTEMD_READY_STATUS;
    const service =
      platform === "darwin"
        ? new ControlledLaunchdService({
            loaded: true,
            state: "running",
            pid: ready.daemon.pid,
          })
        : new ControlledSystemdService({
            loaded: true,
            enabled: true,
            reloadNeeded: false,
            state: "running",
            pid: ready.daemon.pid,
          });

    const absent = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => {
        throw unavailable();
      },
    });
    assert.equal(absent.installation.state, "not_installed");
    assert.equal(absent.platformService.state, "running");
    assert.equal(absent.queue.state, "unavailable");
    assert.equal(absent.ownership.state, "unavailable");
    assert.deepEqual(service.calls, ["inspect"]);

    const absentRunning = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => ready,
    });
    assert.equal(absentRunning.installation.state, "not_installed");
    assert.equal(absentRunning.platformService.state, "running");
    assert.equal(absentRunning.ownership.state, "service");
    assert.equal(absentRunning.ownership.servicePid, ready.daemon.pid);

    await writeExpected(install, platform);
    service.current = {
      loaded: platform === "linux",
      ...(platform === "linux" ? { enabled: false } : {}),
      state: platform === "linux" ? "dead" : "not_loaded",
    };
    const stopped = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => {
        throw unavailable();
      },
    });
    assert.equal(stopped.installation.state, "installed");
    assert.equal(stopped.platformService.state, "stopped");
    assert.equal(stopped.queue.state, "unavailable");

    const foreground = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => ready,
    });
    assert.equal(foreground.ownership.state, "foreground");
    assert.equal(
      foreground.ownership.diagnostic?.code,
      "STARTUP_FOREGROUND_DAEMON_RUNNING",
    );

    service.current = {
      loaded: true,
      ...(platform === "linux" ? { enabled: true, reloadNeeded: false } : {}),
      state: "running",
      pid: ready.daemon.pid,
    };
    const matching = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => ready,
    });
    assert.equal(matching.platformService.state, "running");
    assert.equal(matching.queue.state, "available");
    assert.equal(matching.ownership.state, "service");
    assert.equal(matching.ownership.servicePid, ready.daemon.pid);
    assert.equal(matching.ownership.queuePid, ready.daemon.pid);

    service.current = { ...service.current, pid: ready.daemon.pid + 1 };
    const mismatch = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => ready,
    });
    assert.equal(mismatch.ownership.state, "mismatch");
    assert.equal(
      mismatch.ownership.diagnostic?.code,
      "STARTUP_SERVICE_OWNER_MISMATCH",
    );

    await writeExpected(install, platform, true);
    const drift = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => ready,
    });
    assert.equal(drift.installation.state, "manifest_drift");
    assert.ok(drift.installation.observedSha256 !== null);
    assert.notEqual(
      drift.installation.observedSha256,
      drift.installation.expectedSha256,
    );

    const manifestPath =
      platform === "darwin"
        ? install.manifestPath
        : systemdManifestPath(install);
    await chmod(manifestPath, 0o644);
    service.current = {
      loaded: true,
      ...(platform === "linux" ? { enabled: true, reloadNeeded: false } : {}),
      state: "running",
      pid: ready.daemon.pid,
    };
    const unsafe = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser: owner,
      status: async () => ready,
    });
    assert.equal(unsafe.installation.state, "observation_failed");
    assert.equal(
      unsafe.installation.diagnostic?.code,
      "STARTUP_MANIFEST_UNSAFE",
    );
    assert.equal(unsafe.platformService.state, "running");
    assert.equal(unsafe.queue.state, "available");
    assert.equal(unsafe.ownership.state, "service");
  }
});

test("Startup status bounds failed platform observation without copying raw output", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
  } as const;
  const environment = {
    HOME: install.home,
    LOGNAME: "operator",
    OMQUEUE_STARTUP_ADAPTER: "systemd",
    PATH: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    USER: "operator",
    XDG_CONFIG_HOME: install.env.XDG_CONFIG_HOME as string,
    XDG_STATE_HOME: install.env.XDG_STATE_HOME as string,
  };
  const path = systemdManifestPath(install);
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, generateSystemdUnit(command, environment), {
    mode: 0o600,
  });
  service.inspect = async () => {
    throw new QueueDiagnosticError({
      code: "STARTUP_SERVICE_CONTROL_FAILED",
      message: "controlled platform failure",
      evidence: { output: "RAW_MANAGER_OUTPUT_MUST_NOT_APPEAR" },
      nextAction: "controlled action",
    });
  };
  const failed = await observeStartupStatus({
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: {
      uid: process.getuid?.() ?? 1000,
      username: "operator",
    },
    status: async () => SYSTEMD_READY_STATUS,
  });
  assert.equal(failed.platformService.state, "observation_failed");
  assert.equal(
    failed.platformService.diagnostic?.code,
    "STARTUP_SERVICE_INSPECTION_FAILED",
  );
  assert.equal(failed.ownership.state, "unavailable");
  assert.doesNotMatch(JSON.stringify(failed), /RAW_MANAGER_OUTPUT/u);

  service.inspect = async () => await new Promise(() => undefined);
  const started = performance.now();
  const status = await observeStartupStatus({
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: {
      uid: process.getuid?.() ?? 1000,
      username: "operator",
    },
    observationTimeoutMs: 5,
    status: async () => SYSTEMD_READY_STATUS,
  });
  assert.ok(performance.now() - started < 250);
  assert.equal(status.platformService.state, "observation_failed");
  assert.equal(
    status.platformService.diagnostic?.code,
    "STARTUP_SERVICE_INSPECTION_TIMEOUT",
  );
  assert.equal(status.ownership.state, "unavailable");
  assert.doesNotMatch(JSON.stringify(status), /RAW|stdout|stderr|SECRET/u);
});

test(
  "real platform Startup observation is opt-in, read-only, and uses temporary roots",
  { skip: process.env.OMQUEUE_REAL_PLATFORM_SMOKE !== "1" },
  async (t) => {
    if (process.platform !== "darwin" && process.platform !== "linux") {
      t.skip("launchd/systemd smoke supports macOS and Linux only");
      return;
    }
    const install = await installation();
    const platform = process.platform;
    const adapter = platform === "darwin" ? "launchd" : "systemd";
    const owner = {
      uid: process.getuid?.() ?? -1,
      username: process.env.USER ?? "operator",
    };
    const command = {
      executable: "/absolute/node",
      arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
    } as const;
    const environment = {
      HOME: install.home,
      LOGNAME: owner.username,
      OMQUEUE_STARTUP_ADAPTER: adapter,
      PATH: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
      USER: owner.username,
      XDG_CONFIG_HOME: install.env.XDG_CONFIG_HOME as string,
      XDG_STATE_HOME: install.env.XDG_STATE_HOME as string,
    };
    const path =
      platform === "darwin"
        ? install.manifestPath
        : systemdManifestPath(install);
    await mkdir(dirname(path), { recursive: true, mode: 0o700 });
    await writeFile(
      path,
      platform === "darwin"
        ? generateLaunchdManifest(command, environment)
        : generateSystemdUnit(command, environment),
      { mode: 0o600 },
    );

    const observation = await observeStartupStatus({
      env: install.env,
      platform,
      command,
      installationUser: owner,
      observationTimeoutMs: 5_000,
      status: async () => {
        throw unavailable();
      },
    });
    assert.equal(observation.installation.state, "installed");
    assert.equal(observation.queue.state, "unavailable");
    assert.ok(
      observation.platformService.state === "running" ||
        observation.platformService.state === "stopped" ||
        observation.platformService.state === "observation_failed",
    );
    assert.doesNotMatch(JSON.stringify(observation), /stdout|stderr/u);
  },
);

test("real CLI startup status human and JSON modes carry equivalent independent evidence", async () => {
  const install = await installation();
  const result: StartupStatusResult = {
    observedAt: "2026-08-22T12:00:00.000Z",
    adapter: {
      platform: "systemd",
      label: SYSTEMD_UNIT_NAME,
      target: SYSTEMD_UNIT_NAME,
      manifestPath: systemdManifestPath(install),
    },
    installation: {
      state: "manifest_drift",
      expectedSha256: "expected-digest",
      observedSha256: "observed-digest",
      diagnostic: null,
      nextAction: "Converge the manifest.",
    },
    platformService: {
      state: "running",
      evidence: {
        loaded: true,
        enabled: true,
        reloadNeeded: false,
        state: "running",
        pid: 5200,
      },
      diagnostic: null,
      nextAction: "No platform action.",
    },
    queue: {
      state: "available",
      queueState: "ready",
      ownerId: "owner-systemd",
      pid: 5201,
      startedAt: "2026-08-22T11:00:00.000Z",
      processStartEvidence: "linux:queue-owner",
      diagnostic: null,
      nextAction: "No Queue action.",
    },
    ownership: {
      state: "mismatch",
      servicePid: 5200,
      queuePid: 5201,
      diagnostic: {
        code: "STARTUP_SERVICE_OWNER_MISMATCH",
        message: "PIDs disagree.",
        evidence: { servicePid: 5200, queuePid: 5201 },
        nextAction: "Inspect both PIDs.",
      },
      nextAction: "Inspect both PIDs.",
    },
  };
  const diagnostic = (code: string, nextAction: string): QueueDiagnostic => ({
    code,
    message: `${code} message`,
    evidence: { code },
    nextAction,
  });
  const results: readonly StartupStatusResult[] = [
    result,
    {
      ...result,
      installation: {
        ...result.installation,
        state: "not_installed",
        observedSha256: null,
        nextAction: "Install integration.",
      },
      platformService: {
        state: "stopped",
        evidence: { loaded: false, state: "not_loaded" },
        diagnostic: null,
        nextAction: "Start integration.",
      },
      queue: {
        state: "unavailable",
        queueState: null,
        ownerId: null,
        pid: null,
        startedAt: null,
        processStartEvidence: null,
        diagnostic: diagnostic("QUEUE_DAEMON_UNAVAILABLE", "Start the Queue."),
        nextAction: "Start the Queue.",
      },
      ownership: {
        state: "unavailable",
        servicePid: null,
        queuePid: null,
        diagnostic: null,
        nextAction: "Start the Queue.",
      },
    },
    {
      ...result,
      installation: {
        ...result.installation,
        state: "installed",
        diagnostic: null,
        nextAction: "No manifest action.",
      },
      queue: { ...result.queue, pid: 5200 },
      ownership: {
        state: "service",
        servicePid: 5200,
        queuePid: 5200,
        diagnostic: null,
        nextAction: "No ownership action.",
      },
    },
    {
      ...result,
      installation: { ...result.installation, state: "installed" },
      platformService: {
        state: "stopped",
        evidence: { loaded: true, state: "dead" },
        diagnostic: null,
        nextAction: "Start the service.",
      },
      ownership: {
        state: "foreground",
        servicePid: null,
        queuePid: 5201,
        diagnostic: diagnostic(
          "STARTUP_FOREGROUND_DAEMON_RUNNING",
          "Keep foreground operation attached.",
        ),
        nextAction: "Keep foreground operation attached.",
      },
    },
    {
      ...result,
      installation: {
        ...result.installation,
        state: "observation_failed",
        diagnostic: diagnostic(
          "STARTUP_MANIFEST_UNSAFE",
          "Repair manifest ownership.",
        ),
        nextAction: "Repair manifest ownership.",
      },
      platformService: {
        state: "observation_failed",
        evidence: null,
        diagnostic: diagnostic(
          "STARTUP_SERVICE_INSPECTION_TIMEOUT",
          "Retry bounded observation.",
        ),
        nextAction: "Retry bounded observation.",
      },
      ownership: {
        state: "unavailable",
        servicePid: null,
        queuePid: 5201,
        diagnostic: diagnostic(
          "STARTUP_OWNERSHIP_UNAVAILABLE",
          "Retry bounded observation.",
        ),
        nextAction: "Retry bounded observation.",
      },
    },
    {
      ...result,
      platformService: {
        state: "observation_failed",
        evidence: null,
        diagnostic: diagnostic(
          "STARTUP_SERVICE_INSPECTION_FAILED",
          "Repair platform observation.",
        ),
        nextAction: "Repair platform observation.",
      },
      ownership: {
        state: "unavailable",
        servicePid: null,
        queuePid: 5201,
        diagnostic: diagnostic(
          "STARTUP_OWNERSHIP_UNAVAILABLE",
          "Repair platform observation.",
        ),
        nextAction: "Repair platform observation.",
      },
    },
  ];
  const run = async (observed: StartupStatusResult, json: boolean) => {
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
      startupStatus: async () => observed,
    };
    const code = await runCli(
      ["startup", "status", ...(json ? ["--json"] : [])],
      context,
    );
    return { code, stdout, stderr };
  };
  for (const observed of results) {
    const human = await run(observed, false);
    const json = await run(observed, true);
    assert.equal(human.code, 0);
    assert.equal(human.stderr, "");
    for (const evidence of [
      observed.adapter.manifestPath,
      observed.installation.state,
      observed.platformService.state,
      observed.queue.state,
      observed.ownership.state,
      observed.installation.nextAction,
      observed.platformService.nextAction,
      observed.queue.nextAction,
      observed.ownership.nextAction,
      ...[
        observed.installation.diagnostic,
        observed.platformService.diagnostic,
        observed.queue.diagnostic,
        observed.ownership.diagnostic,
      ].flatMap((finding) => (finding === null ? [] : [finding.code])),
    ]) {
      assert.match(human.stdout, new RegExp(evidence, "u"));
    }
    assert.deepEqual(JSON.parse(json.stdout), {
      ok: true,
      operation: "startup status",
      result: observed,
    });
  }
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

test("startup restart reports launchd and systemd manifest drift before service or Host-configuration effects", async () => {
  for (const platform of ["darwin", "linux"] as const) {
    const install = await installation();
    const service =
      platform === "darwin"
        ? new ControlledLaunchdService()
        : new ControlledSystemdService();
    const ready = platform === "darwin" ? READY_STATUS : SYSTEMD_READY_STATUS;
    const command = {
      executable: "/absolute/node",
      arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
    } as const;
    await startInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser: {
        uid: platform === "darwin" ? 501 : 1000,
        username: "operator",
      },
      status: sequencedStatus([unavailable(), ready]),
    });
    service.calls.length = 0;
    const manifestPath =
      platform === "darwin"
        ? install.manifestPath
        : systemdManifestPath(install);
    const hostConfigurationPath = join(
      install.root,
      "config",
      "omqueue",
      "config.json",
    );
    await writeFile(hostConfigurationPath, "host-configuration-sentinel", {
      mode: 0o600,
    }).catch(async (error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error;
      const { mkdir } = await import("node:fs/promises");
      await mkdir(join(install.root, "config", "omqueue"), {
        recursive: true,
      });
      await writeFile(hostConfigurationPath, "host-configuration-sentinel", {
        mode: 0o600,
      });
    });
    await writeFile(manifestPath, "operator manifest drift\n", { mode: 0o600 });

    await assert.rejects(
      restartInstalledQueue({
        env: install.env,
        platform,
        service,
        command,
        installationUser: {
          uid: platform === "darwin" ? 501 : 1000,
          username: "operator",
        },
        status: async () => ready,
      }),
      (error: unknown) => {
        assert.ok(error instanceof QueueDiagnosticError);
        assert.equal(error.diagnostic.code, "STARTUP_MANIFEST_DRIFT");
        assert.equal(error.diagnostic.evidence.manifestPath, manifestPath);
        assert.match(error.diagnostic.nextAction, /startup start/u);
        return true;
      },
    );
    assert.deepEqual(service.calls, []);
    assert.equal(
      await readFile(hostConfigurationPath, "utf8"),
      "host-configuration-sentinel",
    );
    assert.equal(
      await readFile(manifestPath, "utf8"),
      "operator manifest drift\n",
    );
  }
});

test("startup restart explicitly restarts matching launchd and systemd services and verifies the replacement Queue owner", async () => {
  for (const platform of ["darwin", "linux"] as const) {
    const install = await installation();
    const service =
      platform === "darwin"
        ? new ControlledLaunchdService()
        : new ControlledSystemdService();
    const ready = platform === "darwin" ? READY_STATUS : SYSTEMD_READY_STATUS;
    const command = {
      executable: "/absolute/node",
      arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
    } as const;
    await startInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser: {
        uid: platform === "darwin" ? 501 : 1000,
        username: "operator",
      },
      status: sequencedStatus([unavailable(), ready]),
    });
    service.calls.length = 0;

    const restarted = await restartInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser: {
        uid: platform === "darwin" ? 501 : 1000,
        username: "operator",
      },
      status: sequencedStatus([ready, ready]),
    });

    assert.equal(restarted.manifestChanged, false);
    assert.equal(restarted.queue.pid, ready.daemon.pid);
    assert.deepEqual(
      service.calls,
      platform === "darwin"
        ? [
            "inspect",
            "inspect",
            "bootout",
            `bootstrap:${install.manifestPath}`,
            "inspect",
          ]
        : ["inspect", "inspect", "restart", "inspect"],
    );
  }
});

test("startup restart rejects stopped, unavailable, and changed service ownership before platform effects", async () => {
  for (const failure of ["stopped", "unavailable", "changed"] as const) {
    const install = await installation();
    const service = new ControlledSystemdService();
    const command = {
      executable: "/absolute/node",
      arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
    } as const;
    await startInstalledQueue({
      env: install.env,
      platform: "linux",
      service,
      command,
      installationUser: { uid: 1000, username: "operator" },
      status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
    });
    service.calls.length = 0;
    if (failure === "stopped") {
      service.current = {
        loaded: true,
        enabled: true,
        state: "stopped",
      };
    }
    await assert.rejects(
      restartInstalledQueue({
        env: install.env,
        platform: "linux",
        service,
        command,
        installationUser: { uid: 1000, username: "operator" },
        status: async () => {
          if (failure === "unavailable") throw unavailable();
          if (failure === "changed") {
            service.current = {
              loaded: true,
              enabled: true,
              state: "running",
              pid: SYSTEMD_READY_STATUS.daemon.pid + 1,
            };
          }
          return SYSTEMD_READY_STATUS;
        },
      }),
      (error: unknown) => {
        assert.ok(error instanceof QueueDiagnosticError);
        assert.equal(
          error.diagnostic.code,
          failure === "stopped"
            ? "STARTUP_RESTART_INVALID_STATE"
            : failure === "unavailable"
              ? "STARTUP_RESTART_QUEUE_UNAVAILABLE"
              : "STARTUP_DAEMON_CHANGED",
        );
        return true;
      },
    );
    assert.doesNotMatch(service.calls.join(","), /restart|enableStart|reload/u);
  }
});

test("startup restart control failure reports the exact restart recovery action", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
  } as const;
  await startInstalledQueue({
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });
  service.calls.length = 0;
  service.failOperation = "restart";

  await assert.rejects(
    restartInstalledQueue({
      env: install.env,
      platform: "linux",
      service,
      command,
      installationUser: { uid: 1000, username: "operator" },
      status: async () => SYSTEMD_READY_STATUS,
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
      assert.match(error.diagnostic.nextAction, /startup restart/u);
      assert.doesNotMatch(error.diagnostic.nextAction, /startup start/u);
      return true;
    },
  );
});

test("startup restart rejects duplicate foreground ownership with stop-and-rerun daemon guidance", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
  } as const;
  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  service.calls.length = 0;

  await assert.rejects(
    restartInstalledQueue({
      env: install.env,
      platform: "darwin",
      service,
      command,
      installationUser: { uid: 501, username: "operator" },
      status: async () => ({
        ...READY_STATUS,
        daemon: {
          ...READY_STATUS.daemon,
          ownerId: "foreground-owner",
          pid: 9003,
        },
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_FOREGROUND_DAEMON_RUNNING");
      assert.equal(error.diagnostic.evidence.servicePid, 4100);
      assert.equal(error.diagnostic.evidence.daemonPid, 9003);
      assert.match(error.diagnostic.nextAction, /rerun 'omqueue daemon run'/u);
      assert.doesNotMatch(error.diagnostic.nextAction, /startup restart/u);
      return true;
    },
  );
  assert.deepEqual(service.calls, ["inspect"]);
});

test("Startup stop retains launchd and systemd integration and durable state until explicit Start", async () => {
  for (const platform of ["darwin", "linux"] as const) {
    const install = await installation();
    const service =
      platform === "darwin"
        ? new ControlledLaunchdService()
        : new ControlledSystemdService();
    const ready = platform === "darwin" ? READY_STATUS : SYSTEMD_READY_STATUS;
    const command = {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    } as const;
    const installationUser = {
      uid: platform === "darwin" ? 501 : 1000,
      username: "operator",
    };
    await startInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser,
      status: sequencedStatus([unavailable(), ready]),
    });
    const manifestPath =
      platform === "darwin"
        ? install.manifestPath
        : systemdManifestPath(install);
    const durableFiles = [
      join(install.root, "config", "omqueue", "config.json"),
      join(install.root, "state", "omqueue", "queue.sqlite3"),
      join(install.root, "state", "omqueue", "artifacts", "output"),
      join(install.root, "state", "omqueue", "history"),
    ];
    for (const path of durableFiles) {
      await mkdir(dirname(path), { recursive: true });
      await writeFile(path, `retained:${path}`, { mode: 0o600 });
    }
    service.calls.length = 0;

    const stopped = await stopInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser,
      status: async () => ready,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        executionHoldCount: 0,
        blockerCount: 0,
        limit,
        activeAttempts: [],
        executionHolds: [],
        blockers: [],
        admissionPaused: true,
        hasMore: false,
      }),
    });
    assert.equal(stopped.manifestRetained, true);
    assert.equal(stopped.service.state, "stopped");
    assert.match(stopped.nextAction, /startup start/u);
    assert.ok((await readFile(manifestPath)).length > 0);
    assert.deepEqual(
      service.calls,
      platform === "darwin"
        ? ["inspect", "inspect", "bootout", "inspect"]
        : ["inspect", "inspect", "disableStop", "inspect"],
    );
    for (const path of durableFiles) {
      assert.equal(await readFile(path, "utf8"), `retained:${path}`);
    }
    const observed = await observeStartupStatus({
      env: install.env,
      platform,
      service,
      command,
      installationUser,
      status: async () => {
        throw unavailable();
      },
    });
    assert.equal(observed.installation.state, "installed");
    assert.equal(observed.platformService.state, "stopped");

    await startInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser,
      status: sequencedStatus([unavailable(), ready]),
    });
    assert.ok((await readFile(manifestPath)).length > 0);
    for (const path of durableFiles) {
      assert.equal(await readFile(path, "utf8"), `retained:${path}`);
    }
  }
});

async function installedLaunchdStopFixture() {
  const install = await installation();
  const service = new ControlledLaunchdService();
  const clock = { now: 0 };
  const options = {
    env: install.env,
    platform: "darwin",
    service,
    command: {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 501, username: "operator" },
    status: async () => READY_STATUS,
    monotonicNow: () => clock.now,
    sleep: async (milliseconds: number) => {
      clock.now += milliseconds;
    },
    blockers: async () => ({
      activeAttemptCount: 0,
      activeAttempts: [],
      hasMore: false,
      admissionPaused: true,
      limit: 50,
    }),
    cancelPreparation: async () => {
      throw new Error("post-control observation must not resume admission");
    },
  };
  await startInstalledQueue({
    ...options,
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  service.calls.length = 0;
  return { install, service, clock, options };
}

test("Startup stop waits for launchd termination to settle without repeating platform control", async () => {
  const { install, service, clock, options } =
    await installedLaunchdStopFixture();
  const manifest = await readFile(install.manifestPath);
  let stopping = false;
  service.bootout = async () => {
    service.calls.push("bootout");
    stopping = true;
  };
  service.inspect = async () =>
    !stopping
      ? service.current
      : clock.now >= 200
        ? { loaded: false, state: "not_loaded" }
        : clock.now >= 100
          ? { loaded: true, state: "stopped" }
          : { loaded: true, state: "SIGTERMed", pid: READY_STATUS.daemon.pid };
  const result = await stopInstalledQueue(options);
  assert.equal(result.service.state, "stopped");
  assert.equal(result.service.previousPid, READY_STATUS.daemon.pid);
  assert.equal(result.manifestRetained, true);
  assert.deepEqual(
    service.calls,
    ["bootout"],
    "termination is observed, never requested twice",
  );
  assert.ok(clock.now >= 200 && clock.now <= 5000);
  assert.deepEqual(await readFile(install.manifestPath), manifest);
});

test("Startup stop waits for systemd to have neither a PID nor enabled background startup", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  let now = 0;
  let stopping = false;
  const options = {
    env: install.env,
    platform: "linux",
    service,
    command: {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 1000, username: "operator" },
    status: async () => SYSTEMD_READY_STATUS,
    monotonicNow: () => now,
    sleep: async (milliseconds: number) => {
      now += milliseconds;
    },
    blockers: async () => ({
      activeAttemptCount: 0,
      activeAttempts: [],
      admissionPaused: true,
      hasMore: false,
      limit: 50,
    }),
  };
  await startInstalledQueue({
    ...options,
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });
  const manifest = await readFile(systemdManifestPath(install));
  service.calls.length = 0;
  service.disableStop = async () => {
    service.calls.push("disableStop");
    stopping = true;
  };
  service.inspect = async () =>
    !stopping
      ? service.current
      : now >= 100
        ? { loaded: true, enabled: now < 200, state: "stopped" }
        : {
            loaded: true,
            enabled: true,
            state: "deactivating",
            pid: SYSTEMD_READY_STATUS.daemon.pid,
          };
  const result = await stopInstalledQueue(options);
  assert.equal(result.service.state, "stopped");
  assert.ok(now >= 200 && now <= 5000);
  assert.deepEqual(service.calls, ["disableStop"]);
  assert.deepEqual(await readFile(systemdManifestPath(install)), manifest);
});

test(
  "Startup stop bounds post-control observation and preserves last evidence on failure",
  { timeout: 5000 },
  async () => {
    for (const scenario of [
      "persistent",
      "inspection-fails",
      "inspection-hangs",
      "sleep-hangs",
    ] as const) {
      const { service, clock, options } = await installedLaunchdStopFixture();
      service.bootout = async () => {
        service.calls.push("bootout");
        service.current = {
          loaded: true,
          state: "SIGTERMed",
          pid: READY_STATUS.daemon.pid,
        };
      };
      service.inspect = async () => {
        if (scenario === "inspection-fails" && clock.now >= 100)
          throw new Error("inspection failed after termination began");
        if (
          service.current.state === "SIGTERMed" &&
          scenario === "inspection-hangs"
        ) {
          clock.now = 4999;
          return await new Promise<PlatformServiceState>(() => undefined);
        }
        return service.current;
      };
      const sleep =
        scenario === "sleep-hangs"
          ? async () => {
              clock.now = 4999;
              await new Promise<void>(() => undefined);
            }
          : options.sleep;
      await assert.rejects(
        stopInstalledQueue({ ...options, sleep }),
        (error: unknown) => {
          assert.ok(error instanceof QueueDiagnosticError);
          assert.equal(
            error.diagnostic.code,
            "STARTUP_STOP_VERIFICATION_FAILED",
          );
          if (scenario === "inspection-fails") {
            assert.ok(error.cause instanceof QueueDiagnosticError);
            assert.equal(
              error.cause.diagnostic.code,
              "STARTUP_SERVICE_INSPECTION_FAILED",
            );
          } else assert.equal(error.diagnostic.evidence.timeoutMs, 5000);
          assert.equal(
            error.diagnostic.evidence.servicePid,
            READY_STATUS.daemon.pid,
          );
          assert.equal(
            error.diagnostic.evidence.serviceState,
            scenario === "inspection-hangs" ? "running" : "SIGTERMed",
          );
          assert.match(error.diagnostic.nextAction, /startup start/u);
          return true;
        },
      );
      assert.deepEqual(service.calls, ["bootout"]);
      if (scenario === "persistent") assert.equal(clock.now, 5000);
    }
  },
);

test("Startup stop handles rejections when inspection or sleep invocation crosses the deadline", async () => {
  for (const scenario of ["inspection", "sleep"] as const) {
    const { service, clock, options } = await installedLaunchdStopFixture();
    service.bootout = async () => {
      service.calls.push("bootout");
      service.current = {
        loaded: true,
        state: "SIGTERMed",
        pid: READY_STATUS.daemon.pid,
      };
    };
    const lateFailure = async (): Promise<never> => {
      clock.now = 5001;
      await Promise.resolve();
      throw new Error("controlled deadline-crossing failure");
    };
    service.inspect = async () =>
      scenario === "inspection" && service.current.state === "SIGTERMed"
        ? await lateFailure()
        : service.current;
    await assert.rejects(
      stopInstalledQueue({
        ...options,
        sleep: scenario === "sleep" ? lateFailure : options.sleep,
      }),
      (error: unknown) => {
        assert.ok(error instanceof QueueDiagnosticError);
        assert.equal(error.diagnostic.code, "STARTUP_STOP_VERIFICATION_FAILED");
        assert.equal(error.diagnostic.evidence.timeoutMs, 5000);
        return true;
      },
    );
    // Let Node report any leaked rejection while this test still owns the turn.
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(service.calls, ["bootout"]);
  }
});

test("Startup stop does not accept stopped evidence delivered after its monotonic deadline", async () => {
  const { service, clock, options } = await installedLaunchdStopFixture();
  service.bootout = async () => {
    service.calls.push("bootout");
    service.current = {
      loaded: true,
      state: "SIGTERMed",
      pid: READY_STATUS.daemon.pid,
    };
  };
  service.inspect = async () => {
    if (service.current.state !== "SIGTERMed") return service.current;
    await Promise.resolve();
    clock.now = 5001;
    return { loaded: false, state: "not_loaded" };
  };
  await assert.rejects(stopInstalledQueue(options), (error: unknown) => {
    assert.ok(error instanceof QueueDiagnosticError);
    assert.equal(error.diagnostic.code, "STARTUP_STOP_VERIFICATION_FAILED");
    assert.equal(error.diagnostic.evidence.timeoutMs, 5000);
    return true;
  });
  assert.deepEqual(service.calls, ["bootout"]);
});

test("Startup stop refuses a replacement service observed during termination without controlling it", async () => {
  const { service, clock, options } = await installedLaunchdStopFixture();
  service.bootout = async () => {
    service.calls.push("bootout");
    service.current = {
      loaded: true,
      state: "SIGTERMed",
      pid: READY_STATUS.daemon.pid,
    };
  };
  service.inspect = async () =>
    clock.now >= 200
      ? { loaded: false, state: "not_loaded" }
      : clock.now >= 100
        ? { loaded: true, state: "running", pid: 4200 }
        : service.current;
  await assert.rejects(stopInstalledQueue(options), (error: unknown) => {
    assert.ok(error instanceof QueueDiagnosticError);
    assert.equal(error.diagnostic.code, "STARTUP_STOP_VERIFICATION_FAILED");
    assert.equal(error.diagnostic.evidence.servicePid, 4200);
    assert.equal(
      error.diagnostic.evidence.expectedServicePid,
      READY_STATUS.daemon.pid,
    );
    return true;
  });
  assert.ok(
    clock.now < 200,
    "replacement ownership is not waited out into apparent success",
  );
  assert.deepEqual(service.calls, ["bootout"]);
});

test("Startup stop rejects manifest drift encountered while termination settles", async () => {
  const { install, service, clock, options } =
    await installedLaunchdStopFixture();
  service.bootout = async () => {
    service.calls.push("bootout");
    service.current = {
      loaded: true,
      state: "SIGTERMed",
      pid: READY_STATUS.daemon.pid,
    };
  };
  service.inspect = async () => {
    if (clock.now >= 100) {
      await writeFile(install.manifestPath, "changed manifest", {
        mode: 0o600,
      });
      return { loaded: false, state: "not_loaded" };
    }
    return service.current;
  };
  await assert.rejects(stopInstalledQueue(options), (error: unknown) => {
    assert.ok(error instanceof QueueDiagnosticError);
    assert.equal(error.diagnostic.code, "STARTUP_STOP_VERIFICATION_FAILED");
    assert.equal(
      error.diagnostic.evidence.manifestErrorCode,
      "STARTUP_MANIFEST_DRIFT",
    );
    assert.equal(
      JSON.stringify(error.diagnostic).includes("changed manifest"),
      false,
    );
    return true;
  });
  assert.deepEqual(service.calls, ["bootout"]);
  assert.equal(
    await readFile(install.manifestPath, "utf8"),
    "changed manifest",
  );
});

test("Startup stop reports active Attempt and Execution-hold pages without pausing or Cancelling work", async () => {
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
  service.calls.length = 0;
  await assert.rejects(
    stopInstalledQueue({
      env: install.env,
      platform: "linux",
      service,
      command,
      installationUser: { uid: 1000, username: "operator" },
      status: async () => SYSTEMD_READY_STATUS,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 1,
        executionHoldCount: 1,
        blockerCount: 2,
        limit,
        activeAttempts: [{ attemptId: "attempt-active", jobId: "job-active" }],
        executionHolds: [{ attemptId: "attempt-hold", jobId: "job-hold" }],
        blockers: [
          {
            kind: "active_attempt",
            attemptId: "attempt-active",
            jobId: "job-active",
          },
          {
            kind: "execution_hold",
            attemptId: "attempt-hold",
            jobId: "job-hold",
          },
        ],
        admissionPaused: false,
        hasMore: true,
        nextCursor: "next-blockers",
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_STOP_BLOCKED");
      assert.equal(error.diagnostic.evidence.activeAttemptCount, 1);
      assert.equal(error.diagnostic.evidence.executionHoldCount, 1);
      assert.match(
        String(error.diagnostic.evidence.blockers),
        /attempt-active/u,
      );
      assert.match(String(error.diagnostic.evidence.blockers), /attempt-hold/u);
      assert.match(error.diagnostic.nextAction, /--cursor next-blockers/u);
      assert.match(error.diagnostic.nextAction, /no platform integration/u);
      return true;
    },
  );
  assert.deepEqual(service.calls, ["inspect"]);
  assert.equal(service.current.state, "running");
});

test("Startup stop rejects drift, unavailable or foreground ownership and resumes admission on pre-stop races", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/omqueue.js", "daemon", "run", "--json"],
  } as const;
  const options = {
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
  } as const;
  await startInstalledQueue({
    ...options,
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });
  const path = systemdManifestPath(install);
  await writeFile(path, "drift", { mode: 0o600 });
  await assert.rejects(stopInstalledQueue(options), (error: unknown) => {
    assert.ok(error instanceof QueueDiagnosticError);
    assert.equal(error.diagnostic.code, "STARTUP_MANIFEST_DRIFT");
    return true;
  });
  await startInstalledQueue({
    ...options,
    status: async () => SYSTEMD_READY_STATUS,
  });
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      status: async () => {
        throw unavailable();
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_STOP_QUEUE_UNAVAILABLE");
      return true;
    },
  );
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      status: async () => ({
        ...SYSTEMD_READY_STATUS,
        daemon: { ...SYSTEMD_READY_STATUS.daemon, pid: 9008 },
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_FOREGROUND_DAEMON_RUNNING");
      assert.match(error.diagnostic.nextAction, /never signals a foreground/u);
      return true;
    },
  );

  let resumed = false;
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      status: async () => SYSTEMD_READY_STATUS,
      blockers: async (_env, _ownerId, _pid, limit) => {
        service.current = {
          loaded: true,
          enabled: true,
          state: "running",
          pid: 9999,
        };
        return {
          activeAttemptCount: 0,
          executionHoldCount: 0,
          blockerCount: 0,
          limit,
          activeAttempts: [],
          executionHolds: [],
          blockers: [],
          admissionPaused: true,
          hasMore: false,
        };
      },
      cancelPreparation: async () => {
        resumed = true;
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_DAEMON_CHANGED");
      return true;
    },
  );
  assert.equal(resumed, true);

  service.current = {
    loaded: true,
    enabled: true,
    state: "running",
    pid: SYSTEMD_READY_STATUS.daemon.pid,
  };
  service.failOperation = "disableStop";
  resumed = false;
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      status: async () => SYSTEMD_READY_STATUS,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        executionHoldCount: 0,
        blockerCount: 0,
        limit,
        activeAttempts: [],
        executionHolds: [],
        blockers: [],
        admissionPaused: true,
        hasMore: false,
      }),
      cancelPreparation: async () => {
        resumed = true;
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
      assert.match(error.diagnostic.nextAction, /startup stop/u);
      return true;
    },
  );
  assert.equal(resumed, true);
  assert.equal(service.current.state, "running");
});

test("Startup stop rechecks manifest drift after admission pause and reports failed resumption", async () => {
  const install = await installation();
  const service = new ControlledSystemdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/omqueue.js", "daemon", "run", "--json"],
  } as const;
  const options = {
    env: install.env,
    platform: "linux",
    service,
    command,
    installationUser: { uid: 1000, username: "operator" },
    status: async () => SYSTEMD_READY_STATUS,
  } as const;
  await startInstalledQueue({
    ...options,
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });
  service.calls.length = 0;
  let resumed = false;
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      blockers: async (_env, _ownerId, _pid, limit) => {
        await writeFile(systemdManifestPath(install), "late drift", {
          mode: 0o600,
        });
        return {
          activeAttemptCount: 0,
          executionHoldCount: 0,
          blockerCount: 0,
          limit,
          activeAttempts: [],
          executionHolds: [],
          blockers: [],
          admissionPaused: true,
          hasMore: false,
        };
      },
      cancelPreparation: async () => {
        resumed = true;
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_MANIFEST_DRIFT");
      return true;
    },
  );
  assert.equal(resumed, true);
  assert.deepEqual(service.calls, ["inspect", "inspect"]);

  await startInstalledQueue(options);
  service.calls.length = 0;
  service.failOperation = "disableStop";
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        executionHoldCount: 0,
        blockerCount: 0,
        limit,
        activeAttempts: [],
        executionHolds: [],
        blockers: [],
        admissionPaused: true,
        hasMore: false,
      }),
      cancelPreparation: async () => {
        throw unavailable();
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(
        error.diagnostic.code,
        "STARTUP_STOP_ADMISSION_RESUME_FAILED",
      );
      assert.equal(
        error.diagnostic.evidence.stopErrorCode,
        "STARTUP_SERVICE_CONTROL_FAILED",
      );
      assert.equal(
        error.diagnostic.evidence.resumeErrorCode,
        "QUEUE_DAEMON_UNAVAILABLE",
      );
      assert.match(error.diagnostic.nextAction, /verify admission/u);
      return true;
    },
  );
});

test("Startup stop reports post-control verification as partial with exact retained-installation recovery", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/omqueue.js", "daemon", "run", "--json"],
  } as const;
  const options = {
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
  } as const;
  await startInstalledQueue({
    ...options,
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  let inspections = 0;
  service.inspect = async () => {
    inspections += 1;
    if (inspections === 3) throw new Error("controlled post-stop inspection");
    return service.current;
  };
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      status: async () => READY_STATUS,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        executionHoldCount: 0,
        blockerCount: 0,
        limit,
        activeAttempts: [],
        executionHolds: [],
        blockers: [],
        admissionPaused: true,
        hasMore: false,
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_STOP_VERIFICATION_FAILED");
      assert.match(error.diagnostic.nextAction, /startup start/u);
      assert.match(error.diagnostic.nextAction, /startup stop/u);
      return true;
    },
  );
  assert.ok((await readFile(install.manifestPath)).length > 0);
  assert.equal(service.current.state, "not_loaded");
});

test("Startup stop rejects a launchd service that remains loaded without a PID", async () => {
  const { service, clock, options } = await installedLaunchdStopFixture();
  service.bootout = async () => {
    service.calls.push("bootout");
    service.current = { loaded: true, state: "stopped" };
  };
  await assert.rejects(stopInstalledQueue(options), (error: unknown) => {
    assert.ok(error instanceof QueueDiagnosticError);
    assert.equal(error.diagnostic.code, "STARTUP_STOP_VERIFICATION_FAILED");
    assert.equal(error.diagnostic.evidence.serviceLoaded, true);
    return true;
  });
  assert.equal(clock.now, 5000);
});

test("Startup stop treats a missing post-control manifest as partial verification", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/omqueue.js", "daemon", "run", "--json"],
  } as const;
  const options = {
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
    status: async () => READY_STATUS,
  } as const;
  await startInstalledQueue({
    ...options,
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  const originalInspect = service.inspect.bind(service);
  let inspections = 0;
  service.inspect = async () => {
    inspections += 1;
    const state = await originalInspect();
    if (inspections === 3) {
      await rm(install.manifestPath, { force: true });
    }
    return state;
  };
  await assert.rejects(
    stopInstalledQueue({
      ...options,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        executionHoldCount: 0,
        blockerCount: 0,
        limit,
        activeAttempts: [],
        executionHolds: [],
        blockers: [],
        admissionPaused: true,
        hasMore: false,
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_STOP_VERIFICATION_FAILED");
      assert.equal(
        error.diagnostic.evidence.manifestErrorCode,
        "STARTUP_ADAPTER_NOT_INSTALLED",
      );
      assert.match(error.diagnostic.nextAction, /startup start/u);
      return true;
    },
  );
});

test("startup remove rejects foreground ownership before pausing Attempt admission", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  const command = {
    executable: "/absolute/node",
    arguments: ["/absolute/omqueue.js", "daemon", "run", "--json"],
  } as const;
  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command,
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  service.calls.length = 0;
  let admissionPaused = false;

  await assert.rejects(
    removeInstalledQueue({
      env: install.env,
      platform: "darwin",
      service,
      installationUser: { uid: 501, username: "operator" },
      status: async () => ({
        ...READY_STATUS,
        daemon: {
          ...READY_STATUS.daemon,
          ownerId: "foreground-owner",
          pid: 9004,
        },
      }),
      blockers: async () => {
        admissionPaused = true;
        return {
          activeAttemptCount: 0,
          limit: 50,
          activeAttempts: [],
          admissionPaused: true,
          hasMore: false,
        };
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_FOREGROUND_DAEMON_RUNNING");
      assert.equal(error.diagnostic.evidence.servicePid, 4100);
      assert.equal(error.diagnostic.evidence.daemonPid, 9004);
      assert.match(error.diagnostic.nextAction, /startup remove/u);
      return true;
    },
  );
  assert.equal(admissionPaused, false);
  assert.deepEqual(service.calls, ["inspect"]);
  assert.ok((await readFile(install.manifestPath)).length > 0);
});

test("startup remove refuses launchd and systemd before effects with every active Attempt and relevant identity", async () => {
  for (const platform of ["darwin", "linux"] as const) {
    const install = await installation();
    const service =
      platform === "darwin"
        ? new ControlledLaunchdService()
        : new ControlledSystemdService();
    const ready = platform === "darwin" ? READY_STATUS : SYSTEMD_READY_STATUS;
    await startInstalledQueue({
      env: install.env,
      platform,
      service,
      command: {
        executable: "/absolute/node",
        arguments: ["/omqueue.js", "daemon", "run", "--json"],
      },
      installationUser: {
        uid: platform === "darwin" ? 501 : 1000,
        username: "operator",
      },
      status: sequencedStatus([unavailable(), ready]),
    });
    service.calls.length = 0;
    const activeAttempts = [
      { attemptId: "attempt-one", jobId: "job-one" },
      { attemptId: "attempt-two", jobId: "job-two" },
    ];

    await assert.rejects(
      removeInstalledQueue({
        env: install.env,
        platform,
        service,
        installationUser: {
          uid: platform === "darwin" ? 501 : 1000,
          username: "operator",
        },
        status: async () => ({
          ...ready,
          daemon: { ...ready.daemon, ownerId: `${platform}-owner` },
        }),
        blockers: async (_env, _ownerId, _pid, limit) => ({
          activeAttemptCount: activeAttempts.length,
          limit,
          activeAttempts,
          admissionPaused: false,
          hasMore: false,
        }),
      }),
      (error: unknown) => {
        assert.ok(error instanceof QueueDiagnosticError);
        assert.equal(error.diagnostic.code, "STARTUP_ACTIVE_ATTEMPTS");
        assert.equal(error.diagnostic.evidence.activeAttemptCount, 2);
        assert.deepEqual(
          JSON.parse(String(error.diagnostic.evidence.activeAttempts)),
          activeAttempts,
        );
        assert.equal(
          error.diagnostic.evidence.daemonOwnerId,
          `${platform}-owner`,
        );
        assert.equal(error.diagnostic.evidence.daemonPid, ready.daemon.pid);
        assert.equal(
          error.diagnostic.evidence.manifestPath,
          platform === "darwin"
            ? install.manifestPath
            : systemdManifestPath(install),
        );
        assert.match(
          error.diagnostic.nextAction,
          /wait for every active Attempt/u,
        );
        return true;
      },
    );
    assert.deepEqual(service.calls, ["inspect"]);
    assert.ok(
      (
        await readFile(
          platform === "darwin"
            ? install.manifestPath
            : systemdManifestPath(install),
        )
      ).length > 0,
    );
  }
});

test("startup removal control failure resumes admission and reports the exact retry operation", async () => {
  const install = await installation();
  const service = new ControlledLaunchdService();
  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    command: {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  service.calls.length = 0;
  service.failOperation = "bootout";
  let preparationCancelled = false;

  await assert.rejects(
    removeInstalledQueue({
      env: install.env,
      platform: "darwin",
      service,
      installationUser: { uid: 501, username: "operator" },
      status: async () => READY_STATUS,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        limit,
        activeAttempts: [],
        admissionPaused: true,
        hasMore: false,
      }),
      cancelPreparation: async () => {
        preparationCancelled = true;
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
      assert.match(error.diagnostic.nextAction, /startup remove/u);
      assert.doesNotMatch(error.diagnostic.nextAction, /startup start/u);
      return true;
    },
  );
  assert.equal(preparationCancelled, true);
  assert.deepEqual(service.calls, ["inspect", "bootout"]);
  assert.ok((await readFile(install.manifestPath)).length > 0);
});

test("post-stop removal failures preserve exact convergent recovery actions", async () => {
  const launchdInstall = await installation();
  const launchdService = new ControlledLaunchdService();
  await startInstalledQueue({
    env: launchdInstall.env,
    platform: "darwin",
    service: launchdService,
    command: {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 501, username: "operator" },
    status: sequencedStatus([unavailable(), READY_STATUS]),
  });
  await assert.rejects(
    removeInstalledQueue({
      env: launchdInstall.env,
      platform: "darwin",
      service: launchdService,
      installationUser: { uid: 501, username: "operator" },
      status: async () => READY_STATUS,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        limit,
        activeAttempts: [],
        admissionPaused: true,
        hasMore: false,
      }),
      manifestFileOperations: {
        unlink: async () => {
          throw Object.assign(new Error("controlled unlink failure"), {
            code: "EACCES",
          });
        },
      },
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_MANIFEST_REMOVE_FAILED");
      assert.match(error.diagnostic.nextAction, /startup start/u);
      assert.match(error.diagnostic.nextAction, /startup remove/u);
      return true;
    },
  );
  assert.ok((await readFile(launchdInstall.manifestPath)).length > 0);

  const systemdInstall = await installation();
  const systemdService = new ControlledSystemdService();
  await startInstalledQueue({
    env: systemdInstall.env,
    platform: "linux",
    service: systemdService,
    command: {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    },
    installationUser: { uid: 1000, username: "operator" },
    status: sequencedStatus([unavailable(), SYSTEMD_READY_STATUS]),
  });
  systemdService.failOperation = "reload";
  await assert.rejects(
    removeInstalledQueue({
      env: systemdInstall.env,
      platform: "linux",
      service: systemdService,
      installationUser: { uid: 1000, username: "operator" },
      status: async () => SYSTEMD_READY_STATUS,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        limit,
        activeAttempts: [],
        admissionPaused: true,
        hasMore: false,
      }),
    }),
    (error: unknown) => {
      assert.ok(error instanceof QueueDiagnosticError);
      assert.equal(error.diagnostic.code, "STARTUP_SERVICE_CONTROL_FAILED");
      assert.match(error.diagnostic.nextAction, /daemon-reload/u);
      assert.match(error.diagnostic.nextAction, /startup start/u);
      assert.match(error.diagnostic.nextAction, /startup remove/u);
      return true;
    },
  );
  await assert.rejects(readFile(systemdManifestPath(systemdInstall)), {
    code: "ENOENT",
  });
});

test("safe launchd and systemd removal stops only startup integration and reinstall preserves durable history", async () => {
  for (const platform of ["darwin", "linux"] as const) {
    const install = await installation();
    const service =
      platform === "darwin"
        ? new ControlledLaunchdService()
        : new ControlledSystemdService();
    const ready = platform === "darwin" ? READY_STATUS : SYSTEMD_READY_STATUS;
    const command = {
      executable: "/absolute/node",
      arguments: ["/omqueue.js", "daemon", "run", "--json"],
    } as const;
    const installationUser = {
      uid: platform === "darwin" ? 501 : 1000,
      username: "operator",
    };
    await startInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser,
      status: sequencedStatus([unavailable(), ready]),
    });
    const durableFiles = [
      join(install.root, "state", "omqueue", "queue.sqlite3"),
      join(install.root, "state", "omqueue", "artifacts", "attempt-output"),
      join(install.root, "state", "omqueue", "structured-history"),
      join(install.root, "config", "omqueue", "config.json"),
    ];
    const { mkdir } = await import("node:fs/promises");
    for (const path of durableFiles) {
      await mkdir(join(path, ".."), { recursive: true });
      await writeFile(path, `preserved:${path}`, { mode: 0o600 });
    }
    service.calls.length = 0;

    const removed = await removeInstalledQueue({
      env: install.env,
      platform,
      service,
      installationUser,
      status: async () => ready,
      blockers: async (_env, _ownerId, _pid, limit) => ({
        activeAttemptCount: 0,
        limit,
        activeAttempts: [],
        admissionPaused: true,
        hasMore: false,
      }),
    });
    assert.equal(removed.manifestRemoved, true);
    assert.equal(removed.service.state, "stopped");
    assert.deepEqual(
      service.calls,
      platform === "darwin"
        ? ["inspect", "bootout", "inspect"]
        : ["inspect", "disableStop", "inspect", "reload"],
    );
    const manifestPath =
      platform === "darwin"
        ? install.manifestPath
        : systemdManifestPath(install);
    await assert.rejects(readFile(manifestPath), { code: "ENOENT" });
    for (const path of durableFiles) {
      assert.equal(await readFile(path, "utf8"), `preserved:${path}`);
    }

    service.calls.length = 0;
    await startInstalledQueue({
      env: install.env,
      platform,
      service,
      command,
      installationUser,
      status: sequencedStatus([unavailable(), ready]),
    });
    assert.ok((await readFile(manifestPath)).length > 0);
    for (const path of durableFiles) {
      assert.equal(await readFile(path, "utf8"), `preserved:${path}`);
    }
  }
});

test("real CLI startup restart and remove human and JSON modes carry equivalent evidence", async () => {
  const install = await installation();
  const restartResult: StartupStartResult = {
    platform: "launchd",
    label: LAUNCHD_LABEL,
    target: `gui/501/${LAUNCHD_LABEL}`,
    manifestPath: install.manifestPath,
    manifestChanged: false,
    service: { state: "running", pid: 4101 },
    queue: {
      state: "ready",
      ownerId: "restarted-owner",
      pid: 4101,
      startedAt: "2026-08-03T00:00:00.000Z",
      processStartEvidence: "darwin:restarted-daemon",
    },
  };
  const stopResult: StartupStopResult = {
    platform: "launchd",
    label: LAUNCHD_LABEL,
    target: `gui/501/${LAUNCHD_LABEL}`,
    manifestPath: install.manifestPath,
    manifestRetained: true,
    service: { state: "stopped", previousPid: 4101 },
    queue: {
      state: "stopped",
      ownerId: "restarted-owner",
      pid: 4101,
      startedAt: "2026-08-03T00:00:00.000Z",
      processStartEvidence: "darwin:restarted-daemon",
    },
    nextAction: "Run 'omqueue startup start' later.",
  };
  const removeResult: StartupRemoveResult = {
    platform: "launchd",
    label: LAUNCHD_LABEL,
    target: `gui/501/${LAUNCHD_LABEL}`,
    manifestPath: install.manifestPath,
    manifestRemoved: true,
    service: { state: "stopped", previousPid: 4101 },
    queue: {
      state: "stopped",
      ownerId: "restarted-owner",
      pid: 4101,
      startedAt: "2026-08-03T00:00:00.000Z",
      processStartEvidence: "darwin:restarted-daemon",
    },
  };
  const run = async (
    operation: "restart" | "stop" | "remove",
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
      startupRestart: async () => restartResult,
      startupStop: async () => stopResult,
      startupRemove: async () => removeResult,
    };
    const code = await runCli(
      ["startup", operation, ...(json ? ["--json"] : [])],
      context,
    );
    return { code, stdout, stderr };
  };

  for (const operation of ["restart", "stop", "remove"] as const) {
    const human = await run(operation, false);
    const json = await run(operation, true);
    assert.equal(human.code, 0);
    assert.equal(json.code, 0);
    assert.equal(human.stderr, "");
    assert.equal(json.stderr, "");
    const expected =
      operation === "restart"
        ? restartResult
        : operation === "stop"
          ? stopResult
          : removeResult;
    for (const evidence of [
      expected.label,
      expected.manifestPath,
      expected.queue.ownerId,
      String(expected.queue.pid),
    ]) {
      assert.match(
        human.stdout,
        new RegExp(evidence.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&"), "u"),
      );
    }
    assert.deepEqual(JSON.parse(json.stdout), {
      ok: true,
      operation: `startup ${operation}`,
      result: expected,
    });
  }
});

test("settling CLI Stop, removal and reinstall preserve real Job, Attempt, artifact, and Queue-event history", async (t) => {
  const install = await installation();
  await applyHostConfiguration(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
    install.env,
  );
  const service = new InProcessLaunchdService(install.env);
  t.after(async () => {
    await service.close().catch(() => undefined);
  });
  const installationUser = {
    uid: process.getuid?.() ?? 501,
    username: "operator",
  };

  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    installationUser,
  });
  const applied = await requestQueueDefinitionApply(
    install.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.stdout.write('preserved-output')"],
        workingDirectory: install.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(install.env, applied.definitionId);
  const job = await requestQueueTrigger(
    install.env,
    applied.definitionId,
    "startup-removal-history",
    { history: "preserved" },
  );
  let beforeRemoval!: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  for (let attempt = 0; attempt < 200; attempt += 1) {
    beforeRemoval = await requestQueueJobInspect(install.env, job.jobId);
    if (beforeRemoval.job.state === "succeeded") break;
    if (attempt === 199) throw new Error("history fixture Job did not finish");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.equal(beforeRemoval.job.state, "succeeded");
  assert.equal(beforeRemoval.attempts.length, 1);
  assert.equal(beforeRemoval.attempts[0]?.state, "succeeded");
  const stdoutArtifactId = beforeRemoval.attempts[0]?.output.stdout.artifactId;
  assert.ok(stdoutArtifactId !== undefined);
  const outputBeforeRemoval = await requestQueueOutputRead(
    install.env,
    stdoutArtifactId,
  );
  assert.deepEqual(outputBeforeRemoval.payload, {
    encoding: "utf8",
    text: "preserved-output",
  });
  const eventsBeforeRemoval = await requestQueueEventCatchUp(install.env, 200);
  const configPath = join(install.root, "config", "omqueue", "config.json");
  const configBeforeRemoval = await readFile(configPath);
  const manifestBeforeStop = await readFile(install.manifestPath);
  const bootout = service.bootout.bind(service);
  const inspect = service.inspect.bind(service);
  const running = service.current;
  let stopping = false;
  let elapsed = 0;
  let stopEffects = 0;
  service.bootout = async () => {
    stopEffects += 1;
    await bootout();
    stopping = true;
  };
  service.inspect = async () =>
    stopping && elapsed < 200
      ? { ...running, state: "SIGTERMed" }
      : await inspect();
  let stdout = "";
  let stderr = "";
  const code = await runCli(["startup", "stop", "--json"], {
    env: install.env,
    io: {
      stdout: { write: (chunk) => (stdout += chunk.toString()) },
      stderr: { write: (chunk) => (stderr += chunk.toString()) },
    },
    readDocument: readFile,
    validate: () => {
      throw new Error("not used");
    },
    apply: applyHostConfiguration,
    startupStop: (env) =>
      stopInstalledQueue({
        env,
        platform: "darwin",
        service,
        installationUser,
        monotonicNow: () => elapsed,
        sleep: async (milliseconds) => {
          elapsed += milliseconds;
        },
      }),
  });
  assert.equal(code, 0, stderr);
  assert.equal(stderr, "");
  const stopped = JSON.parse(stdout) as {
    ok: boolean;
    result: StartupStopResult;
  };
  assert.equal(stopped.ok, true);
  assert.equal(stopped.result.service.state, "stopped");
  assert.equal(stopEffects, 1);
  assert.ok(elapsed >= 200);
  assert.deepEqual(await readFile(install.manifestPath), manifestBeforeStop);
  assert.deepEqual(await readFile(configPath), configBeforeRemoval);
  service.bootout = bootout;
  service.inspect = inspect;
  const stoppedStatus = await observeStartupStatus({
    env: install.env,
    platform: "darwin",
    service,
    installationUser,
  });
  assert.equal(stoppedStatus.platformService.state, "stopped");
  assert.equal(stoppedStatus.queue.state, "unavailable");
  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    installationUser,
  });
  assert.deepEqual(
    await requestQueueJobInspect(install.env, job.jobId),
    beforeRemoval,
  );
  assert.deepEqual(
    await requestQueueOutputRead(install.env, stdoutArtifactId),
    outputBeforeRemoval,
  );
  assert.deepEqual(
    (await requestQueueEventCatchUp(install.env, 200)).events,
    eventsBeforeRemoval.events,
  );

  const removed = await removeInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    installationUser,
  });
  assert.equal(removed.manifestRemoved, true);
  await assert.rejects(readFile(install.manifestPath), { code: "ENOENT" });
  assert.deepEqual(await readFile(configPath), configBeforeRemoval);

  await startInstalledQueue({
    env: install.env,
    platform: "darwin",
    service,
    installationUser,
  });
  const afterReinstall = await requestQueueJobInspect(install.env, job.jobId);
  assert.deepEqual(afterReinstall, beforeRemoval);
  const outputAfterReinstall = await requestQueueOutputRead(
    install.env,
    stdoutArtifactId,
  );
  assert.deepEqual(outputAfterReinstall, outputBeforeRemoval);
  const eventsAfterReinstall = await requestQueueEventCatchUp(install.env, 200);
  assert.deepEqual(eventsAfterReinstall.events, eventsBeforeRemoval.events);
  assert.equal(
    afterReinstall.attempts[0]?.output.stdout.artifactId,
    beforeRemoval.attempts[0]?.output.stdout.artifactId,
  );
  assert.equal(
    afterReinstall.attempts[0]?.output.stderr.artifactId,
    beforeRemoval.attempts[0]?.output.stderr.artifactId,
  );
});
