import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { connect } from "node:net";
import { chmod, lstat, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";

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

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly socketPath: string;
  readonly ownershipPath: string;
}

function cloneConfiguration(): HostConfiguration {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as HostConfiguration;
}

async function runCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return new Promise((resolveResult, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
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

async function exchangeProtocolFrame(
  socketPath: string,
  input: Uint8Array,
): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const socket = connect(socketPath);
    const chunks: Buffer[] = [];
    let receivedBytes = 0;
    socket.once("connect", () => socket.end(input));
    socket.on("data", (chunk: Buffer) => {
      chunks.push(chunk);
      receivedBytes += chunk.length;
    });
    socket.once("error", reject);
    socket.once("close", () => resolve(Buffer.concat(chunks, receivedBytes)));
  });
}

async function createInstallation(): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-daemon-test-"));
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
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  };
  const document = join(root, "host.json");
  await writeFile(document, JSON.stringify(cloneConfiguration()), "utf8");
  const apply = await runCommand(["config", "apply", document, "--json"], env);
  assert.equal(apply.code, 0, apply.stderr);
  return {
    root,
    env,
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
    ownershipPath: join(stateHome, "omqueue", "run", "daemon.lock"),
  };
}

function startDaemon(installation: Installation): {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
} {
  const child = spawn(process.execPath, [cliPath, "daemon", "run"], {
    env: installation.env,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const output = { stdout: "", stderr: "" };
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => (output.stdout += chunk));
  child.stderr.on("data", (chunk: string) => (output.stderr += chunk));
  return { child, output };
}

async function waitForSocket(
  path: string,
  daemon: ReturnType<typeof startDaemon>,
): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    try {
      if (
        (await lstat(path)).isSocket() &&
        daemon.output.stdout.includes("Queue daemon ready:")
      ) {
        return;
      }
    } catch {
      // The daemon may still be starting.
    }
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(
        `daemon exited before opening its socket: ${daemon.output.stderr}`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`daemon did not open ${path}: ${daemon.output.stderr}`);
}

async function createUnrecordedSocket(
  path: string,
): Promise<() => Promise<void>> {
  const fixture = spawn(
    process.execPath,
    [
      "-e",
      "const net=require('node:net');net.createServer().listen(process.argv[1],()=>process.stdout.write('ready\\n'));",
      path,
    ],
    { stdio: ["pipe", "pipe", "pipe"] },
  );
  fixture.stdout.setEncoding("utf8");
  await new Promise<void>((resolve, reject) => {
    fixture.once("error", reject);
    fixture.stdout.once("data", () => resolve());
    fixture.once("close", (code) =>
      reject(new Error(`socket fixture exited early with ${code ?? "signal"}`)),
    );
  });
  return async () => {
    if (fixture.exitCode !== null || fixture.signalCode !== null) return;
    fixture.kill("SIGKILL");
    await new Promise<void>((resolve) =>
      fixture.once("close", () => resolve()),
    );
  };
}

async function killDaemon(
  daemon: ReturnType<typeof startDaemon>,
): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGKILL");
  await new Promise<void>((resolve) =>
    daemon.child.once("close", () => resolve()),
  );
}

async function stopDaemon(
  daemon: ReturnType<typeof startDaemon>,
): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGTERM");
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      daemon.child.kill("SIGKILL");
      reject(new Error("daemon did not stop after SIGTERM"));
    }, 5_000);
    daemon.child.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

test("protocol returns stable diagnostics for malformed frames, shapes, and operations", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const cases: ReadonlyArray<{
    name: string;
    input: Buffer;
    code: string;
    requestId?: string;
  }> = [
    {
      name: "invalid UTF-8",
      input: Buffer.from([0xff, 0x0a]),
      code: "PROTOCOL_FRAME_MALFORMED",
    },
    {
      name: "invalid JSON",
      input: Buffer.from("{bad json}\n"),
      code: "PROTOCOL_FRAME_MALFORMED",
    },
    {
      name: "non-object shape",
      input: Buffer.from("[]\n"),
      code: "PROTOCOL_REQUEST_INVALID",
    },
    {
      name: "duplicate non-identity field",
      input: Buffer.from(
        '{"protocolVersion":1,"requestId":"duplicate-other","operation":"status","operation":"status"}\n',
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "duplicate-other",
    },
    {
      name: "duplicate request identity",
      input: Buffer.from(
        '{"protocolVersion":1,"requestId":"first","requestId":"second","operation":"status"}\n',
      ),
      code: "PROTOCOL_REQUEST_INVALID",
    },
    {
      name: "unknown request field",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "shape", operation: "status", extra: true })}\n`,
      ),
      code: "PROTOCOL_REQUEST_INVALID",
      requestId: "shape",
    },
    {
      name: "unsupported operation",
      input: Buffer.from(
        `${JSON.stringify({ protocolVersion: 1, requestId: "operation", operation: "submit" })}\n`,
      ),
      code: "PROTOCOL_OPERATION_UNSUPPORTED",
      requestId: "operation",
    },
    {
      name: "missing newline",
      input: Buffer.from(
        JSON.stringify({
          protocolVersion: 1,
          requestId: "missing-newline",
          operation: "status",
        }),
      ),
      code: "PROTOCOL_FRAME_MALFORMED",
      requestId: "missing-newline",
    },
  ];

  for (const testCase of cases) {
    await t.test(testCase.name, async () => {
      const raw = await exchangeProtocolFrame(
        installation.socketPath,
        testCase.input,
      );
      assert.equal(raw.subarray(0, -1).includes(0x0a), false);
      const response = JSON.parse(raw.toString("utf8")) as {
        ok: boolean;
        requestId?: string;
        error: { code: string; nextAction: string };
      };
      assert.equal(response.ok, false);
      assert.equal(response.requestId, testCase.requestId);
      assert.equal(response.error.code, testCase.code);
      assert.ok(response.error.nextAction.length > 0);
    });
  }
});

test("ordinary protocol dispatch waits for the client write-side EOF", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  let pending: ReturnType<typeof connect> | undefined;
  t.after(async () => {
    pending?.destroy();
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  pending = connect(installation.socketPath);
  if (pending.connecting) {
    await new Promise<void>((resolve, reject) => {
      pending.once("connect", () => resolve());
      pending.once("error", reject);
    });
  }
  let receivedResponse = false;
  pending.on("data", () => (receivedResponse = true));
  await new Promise<void>((resolve, reject) => {
    pending.write(
      `${JSON.stringify({ protocolVersion: 1, operation: "status" })}\n`,
      (error) => (error ? reject(error) : resolve()),
    );
  });

  const completedStatus = await runCommand(
    ["status", "--json"],
    installation.env,
  );

  assert.equal(completedStatus.code, 0, completedStatus.stderr);
  assert.equal(receivedResponse, false);
  await stopDaemon(daemon);
});

test("ordinary protocol connection rejects an extra request before status dispatch", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const first = JSON.stringify({
    protocolVersion: 1,
    requestId: "first",
    operation: "status",
  });
  const second = JSON.stringify({
    protocolVersion: 1,
    requestId: "second",
    operation: "status",
  });

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.from(`${first}\n${second}\n`),
  );

  assert.equal(raw.subarray(0, -1).includes(0x0a), false);
  const response = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    requestId?: string;
    error: { code: string; nextAction: string };
    result?: unknown;
  };
  assert.equal(response.ok, false);
  assert.equal(response.requestId, "first");
  assert.equal(response.error.code, "PROTOCOL_EXTRA_REQUEST");
  assert.equal(response.result, undefined);
  assert.match(response.error.nextAction, /new connection/);
});

test("protocol rejects unsupported majors and echoes the request identity", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.from(
      `${JSON.stringify({ protocolVersion: 9, requestId: "major-check", operation: "status" })}\n`,
    ),
  );

  const response = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    protocolVersion: number;
    requestId?: string;
    error: {
      code: string;
      evidence: { receivedMajor: number; supportedMajor: number };
      nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.protocolVersion, 1);
  assert.equal(response.requestId, "major-check");
  assert.equal(response.error.code, "PROTOCOL_VERSION_UNSUPPORTED");
  assert.deepEqual(response.error.evidence, {
    receivedMajor: 9,
    supportedMajor: 1,
  });
  assert.match(response.error.nextAction, /protocolVersion.*1/);
});

test("protocol rejects a frame over 2 MiB with one bounded response", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);
  const oversized = Buffer.alloc(2 * 1024 * 1024 + 1, 0x20);

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.concat([oversized, Buffer.from("\n")]),
  );

  assert.ok(raw.length < 2 * 1024 * 1024);
  assert.equal(raw.subarray(0, -1).includes(0x0a), false);
  const response = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    error: {
      code: string;
      evidence: { maximumBytes: number };
      nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.error.code, "PROTOCOL_FRAME_TOO_LARGE");
  assert.equal(response.error.evidence.maximumBytes, 2 * 1024 * 1024);
  assert.match(response.error.nextAction, /2 MiB/);

  const request = Buffer.from(
    JSON.stringify({ protocolVersion: 1, operation: "status" }),
  );
  const maximumFrame = Buffer.concat([
    Buffer.alloc(2 * 1024 * 1024 - request.length, 0x20),
    request,
    Buffer.from("\n"),
  ]);
  const maximumResponse = JSON.parse(
    (
      await exchangeProtocolFrame(installation.socketPath, maximumFrame)
    ).toString("utf8"),
  ) as { ok: boolean };
  assert.equal(maximumResponse.ok, true);

  const operationPrefix = Buffer.from('{"protocolVersion":1,"operation":"');
  const operationSuffix = Buffer.from('"}');
  const maximumUnsupportedOperation = Buffer.concat([
    operationPrefix,
    Buffer.alloc(
      2 * 1024 * 1024 - operationPrefix.length - operationSuffix.length,
      0x78,
    ),
    operationSuffix,
    Buffer.from("\n"),
  ]);
  const boundedDiagnostic = await exchangeProtocolFrame(
    installation.socketPath,
    maximumUnsupportedOperation,
  );
  assert.ok(boundedDiagnostic.length <= 2 * 1024 * 1024 + 1);
  const diagnostic = JSON.parse(boundedDiagnostic.toString("utf8")) as {
    ok: boolean;
    error: { code: string };
  };
  assert.equal(diagnostic.ok, false);
  assert.equal(diagnostic.error.code, "PROTOCOL_REQUEST_INVALID");
});

test("unavailable status remains read-only and does not create Queue roots", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "omqueue-status-test-"));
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
  t.after(async () => {
    await rm(root, { recursive: true, force: true });
  });

  const result = await runCommand(["status", "--json"], {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configHome,
    XDG_STATE_HOME: stateHome,
    XDG_RUNTIME_DIR: runtimeHome,
  });

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: { code: string; nextAction: string };
  };
  assert.equal(response.error.code, "QUEUE_DAEMON_UNAVAILABLE");
  assert.ok(response.error.nextAction.length > 0);
  await Promise.all(
    [configHome, stateHome, runtimeHome].map((rootPath) =>
      assert.rejects(lstat(join(rootPath, "omqueue")), { code: "ENOENT" }),
    ),
  );
});

test("daemon rejects invalid Host configuration without retaining ownership", async (t) => {
  const installation = await createInstallation();
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });
  const configFile = join(
    installation.root,
    "config",
    "omqueue",
    "config.json",
  );
  await writeFile(configFile, '{"configVersion":1,}', "utf8");

  const result = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: { code: string; nextAction: string };
  };
  assert.equal(response.error.code, "HOST_CONFIG_MALFORMED");
  assert.ok(response.error.nextAction.length > 0);
  await assert.rejects(lstat(installation.socketPath), { code: "ENOENT" });
  await assert.rejects(lstat(installation.ownershipPath), { code: "ENOENT" });
});

test("daemon refuses to replace malformed unverified installation ownership", async (t) => {
  const installation = await createInstallation();
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });
  const lockPath = installation.ownershipPath;
  await mkdir(dirname(lockPath), { recursive: true, mode: 0o700 });
  await chmod(dirname(lockPath), 0o700);
  await mkdir(lockPath, { mode: 0o700 });
  await chmod(lockPath, 0o700);
  const ownerPath = join(lockPath, "owner.json");
  await writeFile(ownerPath, "{}\n", { mode: 0o600 });
  await chmod(ownerPath, 0o600);
  const before = await lstat(ownerPath);

  const result = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: { code: string; evidence: { ownershipPath: string } };
  };
  assert.equal(response.error.code, "DAEMON_OWNERSHIP_UNVERIFIED");
  assert.equal(response.error.evidence.ownershipPath, lockPath);
  const after = await lstat(ownerPath);
  assert.equal(after.isFile(), true);
  assert.equal(after.ino, before.ino);
  await assert.rejects(lstat(installation.socketPath), { code: "ENOENT" });
});

test("daemon refuses to remove an unverified socket", async (t) => {
  const installation = await createInstallation();
  const stopSocket = await createUnrecordedSocket(installation.socketPath);
  t.after(async () => {
    await stopSocket();
    await rm(installation.root, { recursive: true, force: true });
  });
  const before = await lstat(installation.socketPath);

  const result = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    error: {
      code: string;
      evidence: { socketPath: string; ownershipEvidence: string };
      nextAction: string;
    };
  };
  assert.equal(response.error.code, "SOCKET_OWNERSHIP_UNVERIFIED");
  assert.deepEqual(response.error.evidence, {
    socketPath: installation.socketPath,
    ownershipEvidence: "no recorded prior owner",
  });
  assert.match(response.error.nextAction, /Verify that no Queue daemon owns/);
  const after = await lstat(installation.socketPath);
  assert.equal(after.isSocket(), true);
  assert.equal(after.ino, before.ino);
});

test("daemon recovers a stale socket only after proving the recorded owner dead", async (t) => {
  const installation = await createInstallation();
  const crashed = startDaemon(installation);
  await waitForSocket(installation.socketPath, crashed);
  await killDaemon(crashed);
  assert.equal((await lstat(installation.socketPath)).isSocket(), true);

  const recovered = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(recovered);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, recovered);

  const status = await runCommand(["status", "--json"], installation.env);
  assert.equal(status.code, 0, status.stderr);
  const body = JSON.parse(status.stdout) as {
    status: { daemon: { pid: number } };
  };
  assert.equal(body.status.daemon.pid, recovered.child.pid);
  assert.notEqual(body.status.daemon.pid, crashed.child.pid);
});

test("second foreground daemon reports the live owner's identity and recovery action", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const second = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(second.code, 2);
  const response = JSON.parse(second.stderr) as {
    ok: boolean;
    error: {
      code: string;
      evidence: {
        ownerId: string;
        pid: number;
        startedAt: string;
        processStartEvidence: string;
        liveness: string;
        ownershipPath: string;
      };
      nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.error.code, "DAEMON_ALREADY_RUNNING");
  assert.equal(response.error.evidence.pid, daemon.child.pid);
  assert.ok(response.error.evidence.ownerId.length > 0);
  assert.match(response.error.evidence.startedAt, /^\d{4}-\d{2}-\d{2}T/);
  assert.ok(response.error.evidence.processStartEvidence.length > 0);
  assert.match(response.error.evidence.liveness, /matches recorded/);
  assert.equal(
    response.error.evidence.ownershipPath,
    installation.ownershipPath,
  );
  assert.equal(
    response.error.nextAction,
    `Stop daemon PID ${daemon.child.pid} with 'kill -TERM ${daemon.child.pid}', wait for it to exit, then rerun 'omqueue daemon run'.`,
  );
  assert.equal(daemon.child.exitCode, null);

  const differentRuntime = await runCommand(["daemon", "run", "--json"], {
    ...installation.env,
    XDG_RUNTIME_DIR: "",
  });
  assert.equal(differentRuntime.code, 2);
  const differentRuntimeResponse = JSON.parse(differentRuntime.stderr) as {
    error: {
      code: string;
      evidence: { pid: number; ownershipPath: string };
    };
  };
  assert.equal(differentRuntimeResponse.error.code, "DAEMON_ALREADY_RUNNING");
  assert.equal(differentRuntimeResponse.error.evidence.pid, daemon.child.pid);
  assert.equal(
    differentRuntimeResponse.error.evidence.ownershipPath,
    installation.ownershipPath,
  );

  const configFile = join(
    installation.root,
    "config",
    "omqueue",
    "config.json",
  );
  await writeFile(configFile, '{"configVersion":1,}\n', "utf8");
  const changedDiskConfiguration = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );
  assert.equal(changedDiskConfiguration.code, 2);
  const changedDiskResponse = JSON.parse(changedDiskConfiguration.stderr) as {
    error: { code: string; evidence: { pid: number } };
  };
  assert.equal(changedDiskResponse.error.code, "DAEMON_ALREADY_RUNNING");
  assert.equal(changedDiskResponse.error.evidence.pid, daemon.child.pid);

  const status = await runCommand(["status", "--json"], installation.env);
  assert.equal(status.code, 0, status.stderr);
});

test("real CLI reports the foreground daemon status with private socket evidence", async (t) => {
  const installation = await createInstallation();
  const daemon = startDaemon(installation);
  t.after(async () => {
    await stopDaemon(daemon);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForSocket(installation.socketPath, daemon);

  const socketStat = await lstat(installation.socketPath);
  assert.equal(socketStat.mode & 0o7777, 0o600);
  const ownershipPath = installation.ownershipPath;
  assert.equal((await lstat(ownershipPath)).mode & 0o7777, 0o700);
  assert.equal(
    (await lstat(join(ownershipPath, "owner.json"))).mode & 0o7777,
    0o600,
  );
  const result = await runCommand(["status", "--json"], installation.env);

  assert.equal(result.code, 0, result.stderr);
  const response = JSON.parse(result.stdout) as {
    ok: boolean;
    operation: string;
    status: {
      queue: { state: string };
      protocol: { major: number };
      daemon: {
        version: string;
        ownerId: string;
        pid: number;
        startedAt: string;
        processStartEvidence: string;
      };
      hostConfiguration: {
        version: number;
        loadedAt: string;
        file: string;
      };
      socket: { path: string; mode: string };
    };
  };
  assert.equal(response.ok, true);
  assert.equal(response.operation, "status");
  assert.equal(response.status.queue.state, "ready");
  assert.equal(response.status.protocol.major, 1);
  assert.equal(response.status.daemon.version, "0.0.0");
  assert.equal(response.status.daemon.pid, daemon.child.pid);
  assert.match(response.status.daemon.startedAt, /^\d{4}-\d{2}-\d{2}T/);
  assert.ok(response.status.daemon.ownerId.length > 0);
  assert.ok(response.status.daemon.processStartEvidence.length > 0);
  assert.equal(response.status.hostConfiguration.version, 1);
  assert.match(
    response.status.hostConfiguration.loadedAt,
    /^\d{4}-\d{2}-\d{2}T/,
  );
  assert.equal(
    response.status.hostConfiguration.file,
    join(installation.root, "config", "omqueue", "config.json"),
  );
  assert.deepEqual(response.status.socket, {
    path: installation.socketPath,
    mode: "0600",
  });

  const human = await runCommand(["status"], {
    ...installation.env,
    PAGER: "omqueue-test-pager-must-not-run",
  });
  assert.equal(human.code, 0, human.stderr);
  assert.equal(
    human.stdout,
    `Queue state: ready\nProtocol major: 1\nDaemon: version=${response.status.daemon.version} ownerId=${response.status.daemon.ownerId} pid=${response.status.daemon.pid} startedAt=${response.status.daemon.startedAt} processStartEvidence=${JSON.stringify(response.status.daemon.processStartEvidence)}\nHost configuration: version=1 loadedAt=${response.status.hostConfiguration.loadedAt} file=${JSON.stringify(response.status.hostConfiguration.file)}\nSocket: path=${JSON.stringify(installation.socketPath)} mode=0600\n`,
  );
  assert.equal(daemon.output.stdout, `Queue daemon ready:\n${human.stdout}`);

  const raw = await exchangeProtocolFrame(
    installation.socketPath,
    Buffer.from(
      `${JSON.stringify({ protocolVersion: 1, requestId: "status-proof", operation: "status" })}\n`,
    ),
  );
  const protocol = JSON.parse(raw.toString("utf8")) as {
    ok: boolean;
    protocolVersion: number;
    requestId: string;
    result: typeof response.status;
  };
  assert.equal(protocol.ok, true);
  assert.equal(protocol.protocolVersion, 1);
  assert.equal(protocol.requestId, "status-proof");
  assert.deepEqual(protocol.result, response.status);
});
