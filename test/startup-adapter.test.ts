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
  LAUNCHD_LABEL,
  LAUNCHD_MANIFEST_NAME,
  startInstalledQueue,
  type PlatformServiceState,
  type PlatformStartupService,
  type StartupStartResult,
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

class ControlledLaunchdService implements PlatformStartupService {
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
    startInstalledQueue({ env: install.env, platform: "linux", service }),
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

test("real CLI startup start human and JSON modes present equivalent evidence", async () => {
  const install = await installation();
  const result: StartupStartResult = {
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
  const run = async (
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

  const human = await run(false);
  const json = await run(true);
  assert.equal(human.code, 0);
  assert.equal(json.code, 0);
  assert.equal(human.stderr, "");
  assert.equal(json.stderr, "");
  for (const evidence of [
    LAUNCHD_LABEL,
    install.manifestPath,
    "4100",
    "owner-launchd",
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
});
