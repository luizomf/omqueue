import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { lstatSync } from "node:fs";
import { connect } from "node:net";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir, userInfo } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import { DatabaseSync } from "node:sqlite";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { QueueDiagnosticError } from "../src/diagnostic.js";
import { openQueueState } from "../src/definition-store.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import { requestQueueCheck } from "../src/protocol.js";
import { runQueueMigrationGate } from "../src/sqlite-state.js";
import {
  generateSystemdUnit,
  type SystemdStartupService,
} from "../src/startup.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly configuration: HostConfiguration;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly socketPath: string;
}

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

class ControlledService implements SystemdStartupService {
  readonly platform = "systemd" as const;
  readonly label = "omqueue.service";
  readonly target = "omqueue.service";
  inspectCount = 0;
  controlCount = 0;

  constructor(
    private readonly inspection:
      | {
          readonly loaded: boolean;
          readonly enabled?: boolean;
          readonly reloadNeeded?: boolean;
          readonly state: string;
          readonly pid?: number;
        }
      | Error,
  ) {}

  async inspect() {
    this.inspectCount += 1;
    if (this.inspection instanceof Error) throw this.inspection;
    return this.inspection;
  }

  async reload(): Promise<void> {
    this.controlCount += 1;
    throw new Error("check must not reload services");
  }

  async enableStart(): Promise<void> {
    this.controlCount += 1;
    throw new Error("check must not start services");
  }

  async restart(): Promise<void> {
    this.controlCount += 1;
    throw new Error("check must not restart services");
  }

  async disableStop(): Promise<void> {
    this.controlCount += 1;
    throw new Error("check must not stop services");
  }
}

function cloneConfiguration(): HostConfiguration {
  return structuredClone(DEFAULT_HOST_CONFIGURATION);
}

async function createInstallation(
  mutate?: (configuration: HostConfiguration) => void,
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-check-"));
  const home = join(root, "home");
  const configHome = join(root, "config");
  const stateHome = join(root, "state");
  const runtimeHome = join(root, "runtime");
  await Promise.all([
    mkdir(home, { mode: 0o700 }),
    mkdir(configHome, { mode: 0o755 }),
    mkdir(stateHome, { mode: 0o755 }),
    mkdir(runtimeHome, { mode: 0o700 }),
  ]);
  await chmod(runtimeHome, 0o700);
  const configuration = cloneConfiguration();
  mutate?.(configuration);
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  await applyHostConfiguration(JSON.stringify(configuration), env);
  const stateRoot = join(stateHome, "omqueue");
  return {
    root,
    env,
    configuration,
    stateRoot,
    databasePath: join(stateRoot, "queue.sqlite3"),
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
  };
}

function unreadyDefinition(rootName: string, suffix: string) {
  return parseDefinitionApplyPayload({
    command: {
      executable: `@${rootName}/bin/${suffix}`,
      arguments: [],
      workingDirectory: `@${rootName}/work/${suffix}`,
    },
    triggerInputSchema: true,
    resourceLimits: {
      triggerInputBytes: 1024,
      attemptOutputBytes: 1024,
      resultArtifactBytes: 1024,
    },
    retryPolicy: { maxAttempts: 1 },
  });
}

async function seedDefinitions(
  installation: Installation,
  count: number,
  rootName: string,
): Promise<void> {
  const migration = await runQueueMigrationGate(installation.stateRoot);
  const state = openQueueState(migration.databasePath, {
    hostConfiguration: installation.configuration,
    hostConfigurationFile: join(
      installation.root,
      "config",
      "omqueue",
      "config.json",
    ),
  });
  try {
    for (let index = 0; index < count; index += 1) {
      state.applyDefinition(unreadyDefinition(rootName, String(index)));
    }
  } finally {
    state.close();
  }
}

async function runCommand(
  arguments_: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...arguments_], {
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
    child.once("close", (code) => resolve({ code, stdout, stderr }));
  });
}

type CheckPage = Awaited<ReturnType<typeof requestQueueCheck>>;

function parseCliCheck(result: CommandResult): CheckPage {
  assert.equal(result.code, 0, result.stderr);
  const envelope = JSON.parse(result.stdout) as {
    readonly ok: true;
    readonly operation: "check";
    readonly check: CheckPage;
  };
  assert.equal(envelope.ok, true);
  assert.equal(envelope.operation, "check");
  return envelope.check;
}

function parseCliDiagnostic(result: CommandResult): {
  readonly code: string;
  readonly nextAction: string;
} {
  assert.equal(result.code, 2, result.stdout);
  return (
    JSON.parse(result.stderr) as {
      readonly error: { readonly code: string; readonly nextAction: string };
    }
  ).error;
}

async function requestRawCheck(
  installation: Installation,
  request: Readonly<Record<string, unknown>>,
): Promise<{ readonly bytes: Buffer; readonly check: CheckPage }> {
  const bytes = await new Promise<Buffer>((resolve, reject) => {
    const socket = connect({ path: installation.socketPath });
    const chunks: Buffer[] = [];
    socket.once("connect", () =>
      socket.end(`${JSON.stringify(request)}\n`, "utf8"),
    );
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.once("error", reject);
    socket.once("close", () => resolve(Buffer.concat(chunks)));
  });
  const envelope = JSON.parse(bytes.toString("utf8")) as {
    readonly ok: true;
    readonly result: CheckPage;
  };
  assert.equal(envelope.ok, true);
  return { bytes, check: envelope.result };
}

async function startDaemon(
  installation: Installation,
  options: Omit<
    Parameters<typeof runForegroundDaemon>[0],
    "env" | "stopSignal" | "onReady"
  > = {},
): Promise<{ readonly stop: () => Promise<void> }> {
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const stopped = runForegroundDaemon({
    ...options,
    env: installation.env,
    stopSignal: controller.signal,
    onReady: () => ready(),
  });
  await Promise.race([
    readyPromise,
    stopped.then(() => {
      throw new Error("Queue daemon stopped before becoming ready");
    }),
  ]);
  return {
    stop: async () => {
      controller.abort();
      await stopped;
    },
  };
}

async function installExpectedManifest(
  installation: Installation,
  command: {
    readonly executable: string;
    readonly arguments: readonly string[];
  },
): Promise<string> {
  const username = userInfo().username;
  const environment = {
    HOME: installation.env.HOME as string,
    USER: username,
    LOGNAME: username,
    PATH: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    XDG_CONFIG_HOME: installation.env.XDG_CONFIG_HOME as string,
    XDG_STATE_HOME: installation.env.XDG_STATE_HOME as string,
    XDG_RUNTIME_DIR: installation.env.XDG_RUNTIME_DIR as string,
    OMQUEUE_STARTUP_ADAPTER: "systemd",
  };
  const path = join(
    installation.env.XDG_CONFIG_HOME as string,
    "systemd",
    "user",
    "omqueue.service",
  );
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, generateSystemdUnit(command, environment), {
    mode: 0o600,
  });
  await chmod(path, 0o600);
  return path;
}

function durableCounts(databasePath: string): Readonly<Record<string, number>> {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const counts: Record<string, number> = {};
    for (const table of [
      "definitions",
      "definition_revisions",
      "jobs",
      "attempts",
      "queue_events",
    ]) {
      counts[table] = (
        database.prepare(`SELECT count(*) AS count FROM ${table}`).get() as {
          readonly count: number;
        }
      ).count;
    }
    return counts;
  } finally {
    database.close();
  }
}

test("healthy Queue check evaluates every source through the real daemon and CLI", async (t) => {
  const installation = await createInstallation();
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const check = await requestQueueCheck(installation.env);
  assert.equal(check.healthy, true);
  assert.equal(check.findingCount, 0);
  assert.deepEqual(
    check.sources.map((source) => source.source),
    [
      "host_configuration",
      "startup_adapter",
      "socket",
      "storage",
      "path_root",
      "definition",
    ],
  );
  assert.ok(check.sources.every((source) => source.health === "healthy"));

  const human = await runCommand(["check"], installation.env);
  const json = await runCommand(["check", "--json"], installation.env);
  assert.equal(human.code, 0, human.stderr);
  assert.equal(json.code, 0, json.stderr);
  const structured = JSON.parse(json.stdout) as {
    readonly operation: string;
    readonly check: typeof check;
  };
  assert.equal(structured.operation, "check");
  assert.equal(structured.check.healthy, true);
  assert.match(human.stdout, /^Check: healthy /u);
  for (const source of structured.check.sources) {
    assert.ok(human.stdout.includes(`Source ${source.source}:`));
  }
});

test("archived Definition readiness findings are informational and keep the Queue check healthy", async (t) => {
  const installation = await createInstallation();
  const migration = await runQueueMigrationGate(installation.stateRoot);
  const state = openQueueState(migration.databasePath, {
    hostConfiguration: installation.configuration,
    hostConfigurationFile: join(
      installation.root,
      "config",
      "omqueue",
      "config.json",
    ),
  });
  try {
    const archived = state.applyDefinition(
      unreadyDefinition("missing", "archived"),
    );
    state.archiveDefinition(archived.definitionId);
  } finally {
    state.close();
  }
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const check = await requestQueueCheck(installation.env);
  assert.equal(check.healthy, true);
  assert.ok(check.findingCount > 0);
  assert.ok(check.findings.every((finding) => finding.severity === "info"));
  assert.ok(
    check.findings.every(
      (finding) => finding.evidence.definitionStatus === "archived",
    ),
  );
  assert.ok(check.summary.every((entry) => entry.severity === "info"));
  assert.ok(check.sources.every((source) => source.health === "healthy"));

  const human = await runCommand(["check"], installation.env);
  assert.equal(human.code, 0, human.stderr);
  assert.match(human.stdout, /^Check: healthy /u);
  assert.match(human.stdout, / \[info\] source=definition:/u);
});

test("an unready disabled Definition stays an error alongside informational archived findings", async (t) => {
  const installation = await createInstallation();
  const migration = await runQueueMigrationGate(installation.stateRoot);
  const state = openQueueState(migration.databasePath, {
    hostConfiguration: installation.configuration,
    hostConfigurationFile: join(
      installation.root,
      "config",
      "omqueue",
      "config.json",
    ),
  });
  try {
    const archived = state.applyDefinition(
      unreadyDefinition("missing", "archived"),
    );
    state.archiveDefinition(archived.definitionId);
    state.applyDefinition(unreadyDefinition("missing", "disabled"));
  } finally {
    state.close();
  }
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const check = await requestQueueCheck(installation.env);
  assert.equal(check.healthy, false);
  const severities = new Set(
    check.findings.map(
      (finding) =>
        `${String(finding.evidence.definitionStatus)}:${finding.severity}`,
    ),
  );
  assert.deepEqual([...severities].sort(), ["archived:info", "disabled:error"]);
  assert.equal(
    check.sources.find((source) => source.source === "definition")?.health,
    "degraded",
  );
});

test("Queue check remains available while Startup recovery is in progress", async (t) => {
  const installation = await createInstallation();
  const controller = new AbortController();
  let releaseRecovery!: () => void;
  const recovery = new Promise<void>((resolve) => (releaseRecovery = resolve));
  const stopped = runForegroundDaemon({
    env: installation.env,
    stopSignal: controller.signal,
    recoverAttempts: async () => await recovery,
  });
  t.after(async () => {
    releaseRecovery();
    controller.abort();
    await stopped;
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  let check: Awaited<ReturnType<typeof requestQueueCheck>> | undefined;
  for (let attempt = 0; attempt < 100; attempt += 1) {
    try {
      check = await requestQueueCheck(installation.env);
      break;
    } catch (error) {
      if (
        !(error instanceof QueueDiagnosticError) ||
        error.diagnostic.code !== "QUEUE_DAEMON_UNAVAILABLE"
      ) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  }
  assert.ok(check !== undefined);
  assert.equal(check.sources.length, 6);
});

test("Queue check client does not create Queue roots when the daemon is unavailable", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omqueue-check-unavailable-"));
  const home = join(root, "home");
  await mkdir(home, { mode: 0o700 });
  const configHome = join(root, "absent-config");
  const stateHome = join(root, "absent-state");
  const runtimeHome = join(root, "absent-runtime");
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  t.after(async () => await rm(root, { recursive: true, force: true }));

  const result = await runCommand(["check", "--json"], env);
  assert.equal(result.code, 2);
  const diagnostic = JSON.parse(result.stderr) as {
    readonly error: { readonly code: string; readonly nextAction: string };
  };
  assert.equal(diagnostic.error.code, "QUEUE_DAEMON_UNAVAILABLE");
  assert.ok(diagnostic.error.nextAction.includes("omqueue check"));
  await assert.rejects(readFile(configHome), { code: "ENOENT" });
  await assert.rejects(readFile(stateHome), { code: "ENOENT" });
  await assert.rejects(readFile(runtimeHome), { code: "ENOENT" });
});

test("large multi-source findings continue deterministically and changed source state stales the cursor", async (t) => {
  const missingRoot = join(
    tmpdir(),
    `omqueue-missing-${process.pid}-${Date.now()}`,
  );
  const installation = await createInstallation((configuration) => {
    (configuration.pathRoots as Record<string, string>).missing = missingRoot;
  });
  await seedDefinitions(installation, 30, "missing");
  const daemon = await startDaemon(installation, {
    statusStorageProbe: () => {
      throw Object.assign(new Error("controlled storage probe failure"), {
        code: "EIO",
      });
    },
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
    await rm(missingRoot, { recursive: true, force: true });
  });
  const diskConfiguration = structuredClone(installation.configuration);
  (diskConfiguration.dispatcher as { capacity: number }).capacity = 3;
  await applyHostConfiguration(
    JSON.stringify(diskConfiguration),
    installation.env,
  );
  await chmod(installation.socketPath, 0o666);

  const first = parseCliCheck(
    await runCommand(["check", "--limit", "5", "--json"], installation.env),
  );
  assert.equal(first.limit, 5);
  assert.equal(first.findings.length, 5);
  assert.equal(first.hasMore, true);
  assert.ok(first.nextCursor !== undefined);
  assert.ok(first.nextRequest !== undefined);
  assert.equal(first.nextRequest.cursor, first.nextCursor);
  assert.ok(first.nextAction.includes(first.nextCursor));
  assert.ok(first.findingCount >= 62);
  assert.deepEqual(
    new Set(first.summary.map((entry) => entry.code)),
    new Set([
      "DEFINITION_PATH_ROOT_MISSING",
      "HOST_CONFIGURATION_DRIFT",
      "PATH_ROOT_TARGET_UNAVAILABLE",
      "QUEUE_SOCKET_NOT_PRIVATE",
      "QUEUE_STORAGE_STATUS_UNAVAILABLE",
    ]),
  );

  const second = parseCliCheck(
    await runCommand(
      ["check", "--limit", "5", "--cursor", first.nextCursor, "--json"],
      installation.env,
    ),
  );
  assert.equal(second.findings.length, 5);
  assert.equal(second.checkedAt, first.checkedAt);
  assert.notDeepEqual(second.findings, first.findings);

  const mismatch = parseCliDiagnostic(
    await runCommand(
      ["check", "--limit", "6", "--cursor", first.nextCursor, "--json"],
      installation.env,
    ),
  );
  assert.equal(mismatch.code, "PROTOCOL_CURSOR_MISMATCH");

  await mkdir(missingRoot, { mode: 0o700 });
  const stale = parseCliDiagnostic(
    await runCommand(
      ["check", "--limit", "5", "--cursor", first.nextCursor, "--json"],
      installation.env,
    ),
  );
  assert.equal(stale.code, "PROTOCOL_CURSOR_STALE");
});

test("Queue check fingerprints the private runtime root through the production protocol", async (t) => {
  const installation = await createInstallation((configuration) => {
    (configuration.pathRoots as Record<string, string>).missing = join(
      tmpdir(),
      `omqueue-runtime-root-${process.pid}`,
    );
  });
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const runtimeRoot = dirname(installation.socketPath);
  await chmod(runtimeRoot, 0o777);
  const first = await requestRawCheck(installation, {
    protocolVersion: 1,
    operation: "check",
    limit: 1,
  });
  assert.equal(first.check.findings[0]?.code, "QUEUE_RUNTIME_PATH_UNSAFE");
  assert.equal(first.check.hasMore, true);
  assert.ok(first.check.nextCursor !== undefined);

  await chmod(runtimeRoot, 0o700);
  const stale = parseCliDiagnostic(
    await runCommand(
      ["check", "--limit", "1", "--cursor", first.check.nextCursor, "--json"],
      installation.env,
    ),
  );
  assert.equal(stale.code, "PROTOCOL_CURSOR_STALE");
});

test("systemd check reports disabled and pending-reload integration without controlling it", async (t) => {
  const installation = await createInstallation();
  const command = {
    executable: "/controlled/node",
    arguments: ["/controlled/omqueue", "daemon", "run", "--json"],
  } as const;
  await installExpectedManifest(installation, command);
  const service = new ControlledService({
    loaded: true,
    enabled: false,
    reloadNeeded: true,
    state: "running",
    pid: 12345,
  });
  const daemon = await startDaemon(installation, {
    checkStartupPlatform: "linux",
    checkStartupService: service,
    checkStartupCommand: command,
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const check = parseCliCheck(
    await runCommand(["check", "--json"], installation.env),
  );
  const codes = new Set(check.findings.map((finding) => finding.code));
  assert.ok(codes.has("STARTUP_SERVICE_DISABLED"));
  assert.ok(codes.has("STARTUP_SERVICE_RELOAD_PENDING"));
  assert.equal(service.inspectCount, 1);
  assert.equal(service.controlCount, 0);
});

test("Path-root findings use locale-independent code-unit order through the real CLI", async (t) => {
  const installation = await createInstallation((configuration) => {
    const roots = configuration.pathRoots as Record<string, string>;
    roots["ä-root"] = join(tmpdir(), `omqueue-a-umlaut-${process.pid}`);
    roots["z-root"] = join(tmpdir(), `omqueue-z-${process.pid}`);
  });
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const check = parseCliCheck(
    await runCommand(["check", "--limit", "200", "--json"], installation.env),
  );
  const rootIds = check.findings
    .filter((finding) => finding.code === "PATH_ROOT_TARGET_UNAVAILABLE")
    .map(
      (finding) =>
        finding.references.find((reference) => reference.kind === "path_root")
          ?.id,
    );
  assert.deepEqual(rootIds, ["z-root", "ä-root"]);
});

test("independent Startup probe failure does not hide Path-root or Definition findings and never controls services", async (t) => {
  const secret = "APPLICATION_SECRET_MUST_NOT_APPEAR";
  const outputSecret = "OPAQUE_OUTPUT_MUST_NOT_APPEAR";
  const resultSecret = "OPAQUE_RESULT_MUST_NOT_APPEAR";
  const missingRoot = join(
    tmpdir(),
    `omqueue-probe-${process.pid}-${Date.now()}`,
  );
  const installation = await createInstallation((configuration) => {
    (configuration.pathRoots as Record<string, string>).missing = missingRoot;
  });
  await seedDefinitions(installation, 1, "missing");
  const command = {
    executable: "/controlled/node",
    arguments: ["/controlled/omqueue", "daemon", "run", "--json"],
  } as const;
  const manifestPath = await installExpectedManifest(installation, command);
  const applicationFile = join(installation.root, "application-owned.txt");
  await writeFile(applicationFile, secret, { mode: 0o600 });
  const platformOutput = "RAW_PLATFORM_OUTPUT_MUST_NOT_APPEAR";
  const service = new ControlledService(
    new QueueDiagnosticError({
      code: "STARTUP_SERVICE_CONTROL_FAILED",
      message: "controlled inspect failure",
      evidence: { output: platformOutput },
      nextAction: "controlled action",
    }),
  );
  const daemon = await startDaemon(installation, {
    checkStartupPlatform: "linux",
    checkStartupService: service,
    checkStartupCommand: command,
  });
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const artifactDirectory = join(installation.stateRoot, "artifacts");
  await mkdir(artifactDirectory, { mode: 0o700 });
  const outputFile = join(artifactDirectory, "opaque-output");
  const resultFile = join(artifactDirectory, "opaque-result");
  await writeFile(outputFile, outputSecret, { mode: 0o600 });
  await writeFile(resultFile, resultSecret, { mode: 0o600 });
  const durableBefore = durableCounts(installation.databasePath);
  const databaseModifiedBefore = lstatSync(installation.databasePath).mtimeMs;
  const first = parseCliCheck(
    await runCommand(["check", "--limit", "1", "--json"], installation.env),
  );
  assert.equal(first.hasMore, true);
  assert.ok(first.nextCursor !== undefined);

  const expectedManifest = await readFile(manifestPath);
  await writeFile(
    manifestPath,
    Buffer.concat([expectedManifest, Buffer.from("# controlled drift\n")]),
    { mode: 0o600 },
  );
  await chmod(manifestPath, 0o600);
  const stale = parseCliDiagnostic(
    await runCommand(
      ["check", "--limit", "1", "--cursor", first.nextCursor, "--json"],
      installation.env,
    ),
  );
  assert.equal(stale.code, "PROTOCOL_CURSOR_STALE");

  const manifestBefore = await readFile(manifestPath);
  const manifestModeBefore = lstatSync(manifestPath).mode & 0o7777;
  const check = parseCliCheck(
    await runCommand(["check", "--limit", "200", "--json"], installation.env),
  );
  const codes = new Set(check.findings.map((finding) => finding.code));
  assert.ok(codes.has("STARTUP_MANIFEST_DRIFT"));
  assert.ok(codes.has("STARTUP_SERVICE_INSPECTION_FAILED"));
  assert.ok(codes.has("PATH_ROOT_TARGET_UNAVAILABLE"));
  assert.ok(codes.has("DEFINITION_PATH_ROOT_MISSING"));
  assert.equal(service.inspectCount, 3);
  assert.equal(service.controlCount, 0);
  assert.deepEqual(durableCounts(installation.databasePath), durableBefore);
  assert.equal(
    lstatSync(installation.databasePath).mtimeMs,
    databaseModifiedBefore,
  );
  assert.deepEqual(await readFile(manifestPath), manifestBefore);
  assert.equal(lstatSync(manifestPath).mode & 0o7777, manifestModeBefore);
  assert.equal(await readFile(applicationFile, "utf8"), secret);
  assert.equal(await readFile(outputFile, "utf8"), outputSecret);
  assert.equal(await readFile(resultFile, "utf8"), resultSecret);
  const serializedCheck = JSON.stringify(check);
  assert.ok(!serializedCheck.includes(secret));
  assert.ok(!serializedCheck.includes(outputSecret));
  assert.ok(!serializedCheck.includes(resultSecret));
  assert.ok(!serializedCheck.includes(platformOutput));
});

test("finding and byte limits honor default and absolute Diagnostic page caps", async (t) => {
  const installation = await createInstallation((configuration) => {
    const roots = configuration.pathRoots as Record<string, string>;
    for (let index = 0; index < 260; index += 1) {
      roots[`missing-${String(index).padStart(3, "0")}`] = join(
        installationSafePrefix(index),
        "x".repeat(760),
      );
    }
  });
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const requestId = "r".repeat(256);
  const defaultResponse = await requestRawCheck(installation, {
    protocolVersion: 1,
    requestId,
    operation: "check",
  });
  assert.equal(defaultResponse.check.limit, 50);
  assert.ok(defaultResponse.check.findings.length < 50);
  assert.ok(defaultResponse.bytes.length <= 64 * 1024);
  assert.equal(defaultResponse.bytes.at(-1), 0x0a);
  assert.equal(defaultResponse.check.hasMore, true);

  const defaultCli = await runCommand(["check", "--json"], installation.env);
  const defaultCliPage = parseCliCheck(defaultCli);
  assert.ok(Buffer.byteLength(defaultCli.stdout, "utf8") <= 64 * 1024);
  assert.equal(defaultCliPage.limit, 50);

  const absoluteResponse = await requestRawCheck(installation, {
    protocolVersion: 1,
    requestId,
    operation: "check",
    limit: 500,
  });
  assert.equal(absoluteResponse.check.limit, 200);
  assert.equal(absoluteResponse.check.findings.length, 200);
  assert.ok(absoluteResponse.bytes.length <= 1024 * 1024);
  assert.ok(absoluteResponse.bytes.length > 64 * 1024);
  assert.equal(absoluteResponse.bytes.at(-1), 0x0a);
  assert.equal(absoluteResponse.check.hasMore, true);

  const absoluteCli = await runCommand(
    ["check", "--limit", "500", "--json"],
    installation.env,
  );
  const absoluteCliPage = parseCliCheck(absoluteCli);
  assert.ok(Buffer.byteLength(absoluteCli.stdout, "utf8") <= 1024 * 1024);
  assert.equal(absoluteCliPage.limit, 200);
  assert.equal(absoluteCliPage.findings.length, 200);
});

function installationSafePrefix(index: number): string {
  return join(tmpdir(), `omqueue-byte-bound-${process.pid}-${index}`);
}

test("human and JSON CLI modes expose equivalent finding evidence deterministically without reading application content", async (t) => {
  const missingRoot = join(
    tmpdir(),
    `omqueue-parity-${process.pid}-${Date.now()}`,
  );
  const installation = await createInstallation((configuration) => {
    (configuration.pathRoots as Record<string, string>).missing = missingRoot;
  });
  await seedDefinitions(installation, 1, "missing");
  const daemon = await startDaemon(installation);
  t.after(async () => {
    await daemon.stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const human = await runCommand(["check", "--limit", "200"], installation.env);
  const repeated = await runCommand(
    ["check", "--limit", "200"],
    installation.env,
  );
  const json = await runCommand(
    ["check", "--limit", "200", "--json"],
    installation.env,
  );
  assert.equal(human.code, 0, human.stderr);
  assert.equal(repeated.code, 0, repeated.stderr);
  assert.equal(json.code, 0, json.stderr);
  const structured = JSON.parse(json.stdout) as {
    readonly check: {
      readonly findings: readonly {
        readonly code: string;
        readonly evidence: unknown;
        readonly references: unknown;
        readonly nextAction: string;
      }[];
    };
  };
  for (const finding of structured.check.findings) {
    assert.ok(human.stdout.includes(finding.code));
    assert.ok(human.stdout.includes(JSON.stringify(finding.evidence)));
    assert.ok(human.stdout.includes(JSON.stringify(finding.references)));
    assert.ok(human.stdout.includes(finding.nextAction));
  }
  const normalizeTime = (output: string) =>
    output.replace(/checkedAt=[^ ]+/u, "checkedAt=<time>");
  assert.equal(normalizeTime(human.stdout), normalizeTime(repeated.stdout));
  assert.equal(human.stderr, "");
  assert.equal(json.stderr, "");
});
