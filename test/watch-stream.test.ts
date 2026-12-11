import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { EventEmitter } from "node:events";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { connect, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import { runCli, type CliContext } from "../src/cli.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  parseHostConfiguration,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  openQueueEventWatch,
  PROTOCOL_FRAME_BYTES,
  requestQueueDefinitionApply,
  requestQueueEventCatchUp,
} from "../src/protocol.js";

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
}

class ControlledClock {
  #instant: Date;
  #monotonicMilliseconds = 0;

  constructor(instant: string) {
    this.#instant = new Date(instant);
  }

  now(): Date {
    return new Date(this.#instant);
  }

  monotonicNow(): number {
    return this.#monotonicMilliseconds;
  }

  set(instant: string): void {
    const next = new Date(instant);
    this.#monotonicMilliseconds += Math.max(
      0,
      next.getTime() - this.#instant.getTime(),
    );
    this.#instant = next;
  }

  advanceTo(instant: string, elapsedMilliseconds: number): void {
    this.#instant = new Date(instant);
    this.#monotonicMilliseconds += elapsedMilliseconds;
  }
}

function cloneConfiguration(): HostConfiguration {
  return JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as HostConfiguration;
}

function definitionDocument(label: string) {
  return parseDefinitionApplyPayload({
    command: {
      executable: process.execPath,
      arguments: [label],
      workingDirectory: tmpdir(),
    },
    triggerInputSchema: true,
    resourceLimits: {
      triggerInputBytes: 1024,
      attemptOutputBytes: 2048,
      resultArtifactBytes: 4096,
    },
    retryPolicy: { maxAttempts: 1 },
  });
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

async function createInstallation(eventCount = 100): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omqueue-watch-test-"));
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
  const baseConfiguration = cloneConfiguration();
  const configuration: HostConfiguration = {
    ...baseConfiguration,
    retention: {
      ...baseConfiguration.retention,
      eventCount,
    },
  };
  const document = join(root, "host.json");
  await writeFile(document, JSON.stringify(configuration), "utf8");
  const applied = await runCommand(
    ["config", "apply", document, "--json"],
    env,
  );
  assert.equal(applied.code, 0, applied.stderr);
  return {
    root,
    env,
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
  };
}

async function startControlledDaemon(
  installation: Installation,
  clock: ControlledClock,
): Promise<() => Promise<void>> {
  let readyResolve!: () => void;
  const ready = new Promise<void>((resolve) => {
    readyResolve = resolve;
  });
  const running = runForegroundDaemon({
    env: installation.env,
    clock,
    onReady: () => readyResolve(),
  });
  let timeout: NodeJS.Timeout | undefined;
  try {
    await Promise.race([
      ready,
      new Promise<never>((_, reject) => {
        timeout = setTimeout(
          () => reject(new Error("controlled daemon did not start")),
          5_000,
        );
      }),
    ]);
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
  }
  return async () => {
    process.emit("SIGTERM", "SIGTERM");
    await running;
  };
}

async function withTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  message: string,
): Promise<T> {
  let timeout: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<T>((_, reject) => {
        timeout = setTimeout(() => reject(new Error(message)), timeoutMs);
      }),
    ]);
  } finally {
    if (timeout !== undefined) clearTimeout(timeout);
  }
}

interface FrameDelivery {
  readonly bodyBytes?: number;
  readonly fragmentCount?: number;
}

function encodeFrame(
  value: Readonly<Record<string, unknown>>,
  bodyBytes?: number,
): Buffer {
  const json = Buffer.from(JSON.stringify(value));
  const targetBytes = bodyBytes ?? json.length;
  assert.ok(json.length <= targetBytes);
  return Buffer.concat([
    Buffer.alloc(targetBytes - json.length, 0x20),
    json,
    Buffer.from("\n"),
  ]);
}

async function writeFrame(
  socket: Socket,
  frame: Buffer,
  fragmentCount: number,
): Promise<void> {
  for (let index = 0; index < fragmentCount; index += 1) {
    const fragment = frame.subarray(
      Math.floor((frame.length * index) / fragmentCount),
      Math.floor((frame.length * (index + 1)) / fragmentCount),
    );
    await new Promise<void>((resolve, reject) => {
      socket.write(fragment, (error) => (error ? reject(error) : resolve()));
    });
    if (fragmentCount > 1) {
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
  }
}

async function writeJsonFrame(
  socket: Socket,
  value: Readonly<Record<string, unknown>>,
  delivery: FrameDelivery = {},
): Promise<void> {
  await writeFrame(
    socket,
    encodeFrame(value, delivery.bodyBytes),
    delivery.fragmentCount ?? 1,
  );
}

interface RawWatchConnection {
  writeJson(
    value: Readonly<Record<string, unknown>>,
    delivery?: FrameDelivery,
  ): Promise<void>;
  endWithPartialJson(value: Readonly<Record<string, unknown>>): Promise<void>;
  nextJson(timeoutMs?: number): Promise<unknown>;
  close(): Promise<void>;
}

async function openRawWatchConnection(
  socketPath: string,
  cursor?: string,
  requestDelivery?: FrameDelivery,
): Promise<RawWatchConnection> {
  return await new Promise<RawWatchConnection>((resolve, reject) => {
    const socket = connect(socketPath);
    socket.setEncoding("utf8");
    let closed = false;
    let buffered = "";
    let closeError: Error | undefined;
    const queued: string[] = [];
    const waiters: Array<{
      readonly resolve: (line: string) => void;
      readonly reject: (error: unknown) => void;
    }> = [];

    const rejectWaiters = (error: Error): void => {
      while (waiters.length > 0) {
        waiters.shift()?.reject(error);
      }
    };

    socket.on("data", (chunk: string) => {
      buffered += chunk;
      for (;;) {
        const newline = buffered.indexOf("\n");
        if (newline < 0) break;
        const line = buffered.slice(0, newline);
        buffered = buffered.slice(newline + 1);
        const waiter = waiters.shift();
        if (waiter !== undefined) {
          waiter.resolve(line);
        } else {
          queued.push(line);
        }
      }
    });

    socket.once("error", (error) => {
      if (closed) return;
      closed = true;
      closeError = error;
      rejectWaiters(error);
      reject(error);
    });

    socket.once("close", () => {
      closed = true;
      closeError ??= new Error("raw watch socket closed");
      rejectWaiters(closeError);
    });

    socket.once("connect", () => {
      void writeJsonFrame(
        socket,
        {
          protocolVersion: 1,
          operation: "watch",
          ...(cursor === undefined ? {} : { cursor }),
        },
        requestDelivery,
      ).then(() => {
        resolve({
          writeJson(value, delivery) {
            if (closed) {
              return Promise.reject(
                closeError ?? new Error("watch socket closed"),
              );
            }
            return writeJsonFrame(socket, value, delivery);
          },
          endWithPartialJson(value) {
            if (closed) {
              return Promise.reject(
                closeError ?? new Error("watch socket closed"),
              );
            }
            return new Promise<void>((resolveWrite) => {
              socket.end(JSON.stringify(value), () => resolveWrite());
            });
          },
          nextJson(timeoutMs = 2_000) {
            const nextLine = (() => {
              const line = queued.shift();
              if (line !== undefined) return Promise.resolve(line);
              if (closed) {
                return Promise.reject(
                  closeError ?? new Error("watch socket closed"),
                );
              }
              return new Promise<string>((resolveLine, rejectLine) => {
                waiters.push({ resolve: resolveLine, reject: rejectLine });
              });
            })();
            return withTimeout(
              nextLine.then((line) => JSON.parse(line) as unknown),
              timeoutMs,
              "timed out waiting for raw watch frame",
            );
          },
          async close() {
            if (closed) return;
            await new Promise<void>((resolveClose) => {
              socket.once("close", () => resolveClose());
              socket.end();
            });
          },
        });
      }, reject);
    });
  });
}

interface RunningCli {
  readonly output: { stdout: string; stderr: string };
  nextStdoutLine(timeoutMs?: number): Promise<string>;
  stop(): Promise<CommandResult>;
}

class ControlledWatchStdout extends EventEmitter {
  readonly chunks: string[] = [];
  #backpressured = true;

  write(chunk: string | Uint8Array): boolean {
    this.chunks.push(
      typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf8"),
    );
    this.emit("write");
    return !this.#backpressured;
  }

  async waitForWriteCount(count: number, timeoutMs = 2_000): Promise<void> {
    await withTimeout(
      (async () => {
        while (this.chunks.length < count) {
          await new Promise<void>((resolve) => this.once("write", resolve));
        }
      })(),
      timeoutMs,
      `timed out waiting for ${count} controlled stdout writes`,
    );
  }

  release(): void {
    if (!this.#backpressured) return;
    this.#backpressured = false;
    this.emit("drain");
  }
}

interface ControlledWatchCli {
  readonly stdout: ControlledWatchStdout;
  readonly output: { stderr: string };
  stop(): Promise<number>;
}

function startControlledWatchCli(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): ControlledWatchCli {
  const stdout = new ControlledWatchStdout();
  const output = { stderr: "" };
  const context: CliContext = {
    env,
    io: {
      stdout,
      stderr: {
        write: (chunk) => {
          output.stderr += chunk.toString();
        },
      },
    },
    readDocument: readFile,
    validate: parseHostConfiguration,
    apply: applyHostConfiguration,
  };
  const completion = runCli(args, context);
  return {
    stdout,
    output,
    async stop() {
      process.emit("SIGINT", "SIGINT");
      stdout.release();
      return await completion;
    },
  };
}

async function runCliWithClosedStdout(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<Pick<CommandResult, "code" | "stderr">> {
  return await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cliPath, ...args], {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code) => resolve({ code, stderr }));
    child.stdout.destroy();
  });
}

function startCli(args: readonly string[], env: NodeJS.ProcessEnv): RunningCli {
  const child = spawn(process.execPath, [cliPath, ...args], {
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  const output = { stdout: "", stderr: "" };
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  let stdoutBuffered = "";
  let stdoutClosedError: Error | undefined;
  const stdoutQueued: string[] = [];
  const stdoutWaiters: Array<{
    readonly resolve: (line: string) => void;
    readonly reject: (error: unknown) => void;
  }> = [];

  const rejectStdoutWaiters = (error: Error): void => {
    while (stdoutWaiters.length > 0) {
      stdoutWaiters.shift()?.reject(error);
    }
  };

  child.stdout.on("data", (chunk: string) => {
    output.stdout += chunk;
    stdoutBuffered += chunk;
    for (;;) {
      const newline = stdoutBuffered.indexOf("\n");
      if (newline < 0) break;
      const line = stdoutBuffered.slice(0, newline);
      stdoutBuffered = stdoutBuffered.slice(newline + 1);
      const waiter = stdoutWaiters.shift();
      if (waiter !== undefined) {
        waiter.resolve(line);
      } else {
        stdoutQueued.push(line);
      }
    }
  });
  child.stderr.on("data", (chunk: string) => (output.stderr += chunk));
  child.stdout.once("close", () => {
    stdoutClosedError = new Error("watch CLI stdout closed");
    rejectStdoutWaiters(stdoutClosedError);
  });

  return {
    output,
    nextStdoutLine(timeoutMs = 2_000) {
      const nextLine = (() => {
        const line = stdoutQueued.shift();
        if (line !== undefined) return Promise.resolve(line);
        if (stdoutClosedError !== undefined) {
          return Promise.reject(stdoutClosedError);
        }
        return new Promise<string>((resolveLine, rejectLine) => {
          stdoutWaiters.push({ resolve: resolveLine, reject: rejectLine });
        });
      })();
      return withTimeout(
        nextLine,
        timeoutMs,
        "timed out waiting for CLI watch output",
      );
    },
    async stop() {
      if (child.exitCode !== null || child.signalCode !== null) {
        return {
          code: child.exitCode,
          stdout: output.stdout,
          stderr: output.stderr,
        };
      }
      child.kill("SIGTERM");
      const code = await new Promise<number | null>(
        (resolveClose, rejectClose) => {
          const timer = setTimeout(() => {
            child.kill("SIGKILL");
            rejectClose(new Error("watch CLI did not stop after SIGTERM"));
          }, 5_000);
          child.once("close", (closedCode) => {
            clearTimeout(timer);
            resolveClose(closedCode);
          });
        },
      );
      return { code, stdout: output.stdout, stderr: output.stderr };
    },
  };
}

test("watch uses a dedicated stream connection before client EOF and accepts acknowledgements on the same socket", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-01T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  const raw = await openRawWatchConnection(installation.socketPath);
  t.after(async () => {
    await raw.close().catch(() => undefined);
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  const first = (await raw.nextJson()) as {
    ok: boolean;
    type: string;
    event: { sequence: number };
    cursor: string;
  };
  assert.equal(first.ok, true);
  assert.equal(first.type, "event");
  assert.equal(first.event.sequence, 1);

  await raw.writeJson({ type: "ack", cursor: first.cursor });
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );
  const second = (await raw.nextJson()) as {
    ok: boolean;
    type: string;
    event: { sequence: number };
  };
  assert.equal(second.ok, true);
  assert.equal(second.type, "event");
  assert.equal(second.event.sequence, 2);
});

test("watch daemon ingress preserves near-limit fragmented request and acknowledgement outcomes", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-01T12:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  const nearLimitBodyBytes = PROTOCOL_FRAME_BYTES - 1_024;
  const unfragmented = await openRawWatchConnection(
    installation.socketPath,
    undefined,
    { bodyBytes: nearLimitBodyBytes },
  );
  const fragmented = await openRawWatchConnection(
    installation.socketPath,
    undefined,
    { bodyBytes: nearLimitBodyBytes, fragmentCount: 512 },
  );
  t.after(async () => {
    await unfragmented.close().catch(() => undefined);
    await fragmented.close().catch(() => undefined);
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const unfragmentedFirst = (await unfragmented.nextJson()) as {
    readonly type: string;
    readonly event: { readonly sequence: number };
    readonly cursor: string;
  };
  const fragmentedFirst =
    (await fragmented.nextJson()) as typeof unfragmentedFirst;
  assert.deepEqual(fragmentedFirst, unfragmentedFirst);
  assert.equal(fragmentedFirst.event.sequence, 1);

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );
  await unfragmented.writeJson(
    { type: "ack", cursor: unfragmentedFirst.cursor },
    { bodyBytes: nearLimitBodyBytes },
  );
  await fragmented.writeJson(
    { type: "ack", cursor: fragmentedFirst.cursor },
    { bodyBytes: nearLimitBodyBytes, fragmentCount: 512 },
  );

  const unfragmentedSecond = await unfragmented.nextJson();
  const fragmentedSecond = await fragmented.nextJson();
  assert.deepEqual(fragmentedSecond, unfragmentedSecond);
  assert.equal(
    (fragmentedSecond as { readonly event: { readonly sequence: number } })
      .event.sequence,
    2,
  );
});

test("production watch client preserves near-limit fragmented response outcomes", async (t) => {
  const installation = await createInstallation();
  const nearLimitBodyBytes = PROTOCOL_FRAME_BYTES - 1_024;
  const response = {
    ok: true,
    protocolVersion: 1,
    type: "event",
    event: {
      sequence: 1,
      createdAt: "2026-05-01T12:00:00.000Z",
      eventCode: "FIXTURE_EVENT",
      details: { padding: "" },
    },
    cursor: "fixture-cursor",
  };
  const unpaddedBytes = Buffer.byteLength(JSON.stringify(response));
  response.event.details.padding = "x".repeat(
    nearLimitBodyBytes - unpaddedBytes,
  );
  const responseFrame = encodeFrame(response);
  assert.equal(responseFrame.length, nearLimitBodyBytes + 1);

  const fragmentCounts = [1, 512];
  const fixtureWrites: Promise<void>[] = [];
  const fixtureSockets = new Set<Socket>();
  const fixture = createServer((socket) => {
    fixtureSockets.add(socket);
    socket.once("close", () => fixtureSockets.delete(socket));
    const fragmentCount = fragmentCounts.shift();
    if (fragmentCount === undefined) {
      socket.destroy();
      return;
    }
    socket.once("data", () => {
      const write = writeFrame(socket, responseFrame, fragmentCount);
      fixtureWrites.push(write);
      void write.catch(() => socket.destroy());
    });
  });
  await new Promise<void>((resolve, reject) => {
    fixture.once("error", reject);
    fixture.listen(installation.socketPath, () => resolve());
  });
  await chmod(installation.socketPath, 0o600);
  t.after(async () => {
    for (const socket of fixtureSockets) socket.destroy();
    await new Promise<void>((resolve) => fixture.close(() => resolve()));
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const unfragmented = await openQueueEventWatch(installation.env);
  const unfragmentedFrame = await unfragmented.nextFrame();
  await unfragmented.close();
  const fragmented = await openQueueEventWatch(installation.env);
  const fragmentedFrame = await fragmented.nextFrame();
  await fragmented.close();

  await Promise.all(fixtureWrites);
  assert.equal(fragmentCounts.length, 0);
  assert.deepEqual(fragmentedFrame, unfragmentedFrame);
  assert.equal(fragmentedFrame.type, "event");
  assert.equal(
    (fragmentedFrame.event.details.padding as string).length,
    response.event.details.padding.length,
  );
});

test("watch resumes only from acknowledged progress and preserves ordered catch-up into live delivery", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-02T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );

  const watch = await openQueueEventWatch(installation.env);
  const first = await watch.nextFrame();
  assert.equal(first.type, "event");
  assert.equal(first.event.sequence, 1);
  await watch.acknowledge(first.cursor);

  const second = await watch.nextFrame();
  assert.equal(second.type, "event");
  assert.equal(second.event.sequence, 2);
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("concurrent-live"),
  );
  await watch.acknowledge(second.cursor);

  const third = await watch.nextFrame();
  assert.equal(third.type, "event");
  assert.equal(third.event.sequence, 3);
  await assert.rejects(
    requestQueueEventCatchUp(installation.env, 1, third.cursor),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "PROTOCOL_CURSOR_INVALID",
  );
  const confirmedCursor = second.cursor;
  await watch.close();

  const resumed = await openQueueEventWatch(installation.env, confirmedCursor);
  t.after(async () => {
    await resumed.close().catch(() => undefined);
  });
  const replay = await resumed.nextFrame();
  assert.equal(replay.type, "event");
  assert.equal(replay.event.sequence, 3);
  assert.equal(replay.cursor, third.cursor);
  await resumed.acknowledge(replay.cursor);

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("live"),
  );
  const live = await resumed.nextFrame();
  assert.equal(live.type, "event");
  assert.equal(live.event.sequence, 4);
  await resumed.acknowledge(live.cursor);
});

test("watch heartbeats are deterministic under the controlled clock and accept catch-up cursors", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-03T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const empty = await requestQueueEventCatchUp(installation.env);
  const watch = await openQueueEventWatch(installation.env, empty.nextCursor);
  t.after(async () => {
    await watch.close().catch(() => undefined);
  });

  await new Promise((resolve) => setTimeout(resolve, 50));
  clock.set("2026-05-03T00:00:05.000Z");
  const firstHeartbeat = await watch.nextFrame();
  assert.equal(firstHeartbeat.type, "heartbeat");
  assert.equal(firstHeartbeat.sentAt, "2026-05-03T00:00:05.000Z");

  clock.set("2026-05-03T00:00:10.000Z");
  const secondHeartbeat = await watch.nextFrame();
  assert.equal(secondHeartbeat.type, "heartbeat");
  assert.equal(secondHeartbeat.sentAt, "2026-05-03T00:00:10.000Z");
  assert.equal(secondHeartbeat.confirmedCursor, firstHeartbeat.confirmedCursor);

  clock.advanceTo("2026-05-03T00:00:01.000Z", 5_000);
  const regressedUtcHeartbeat = await watch.nextFrame();
  assert.equal(regressedUtcHeartbeat.type, "heartbeat");
  assert.equal(regressedUtcHeartbeat.sentAt, "2026-05-03T00:00:01.000Z");
  assert.equal(
    regressedUtcHeartbeat.confirmedCursor,
    secondHeartbeat.confirmedCursor,
  );

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("event"),
  );
  const event = await watch.nextFrame();
  assert.equal(event.type, "event");
  assert.equal(event.event.sequence, 1);
  await watch.acknowledge(event.cursor);
});

test("watch reports expired starting positions and invalid acknowledgements with stable diagnostics", async (t) => {
  const installation = await createInstallation(1);
  const clock = new ControlledClock("2026-05-04T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const empty = await requestQueueEventCatchUp(installation.env);
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );

  const expired = await runCommand(
    ["watch", "--cursor", empty.nextCursor, "--json"],
    installation.env,
  );
  assert.equal(expired.code, 2);
  const expiredBody = JSON.parse(expired.stderr) as {
    error: { code: string; nextAction: string };
  };
  assert.equal(expiredBody.error.code, "EVENT_CURSOR_EXPIRED");
  assert.match(expiredBody.error.nextAction, /without --cursor/u);

  const raw = await openRawWatchConnection(installation.socketPath);
  t.after(async () => {
    await raw.close().catch(() => undefined);
  });
  const event = (await raw.nextJson()) as {
    type: string;
    cursor: string;
  };
  assert.equal(event.type, "event");
  void event.cursor;
  await raw.writeJson({ type: "ack", cursor: "not-base64" });
  const invalidAck = (await raw.nextJson()) as {
    ok: boolean;
    error: {
      code: string;
      evidence: Record<string, string | number>;
      nextAction: string;
    };
  };
  assert.equal(invalidAck.ok, false);
  assert.equal(invalidAck.error.code, "WATCH_ACK_INVALID");
  assert.deepEqual(invalidAck.error.evidence, {
    path: "/cursor",
    reason: "invalid base64 JSON cursor",
  });
  assert.match(invalidAck.error.nextAction, /previously returned/u);

  const partial = await openRawWatchConnection(installation.socketPath);
  t.after(async () => {
    await partial.close().catch(() => undefined);
  });
  const partialEvent = (await partial.nextJson()) as {
    type: string;
    cursor: string;
  };
  assert.equal(partialEvent.type, "event");
  await partial.endWithPartialJson({
    type: "ack",
    cursor: partialEvent.cursor,
  });
  const partialAck = (await partial.nextJson()) as {
    ok: boolean;
    error: {
      code: string;
      evidence: Record<string, string | number>;
      nextAction: string;
    };
  };
  assert.equal(partialAck.ok, false);
  assert.equal(partialAck.error.code, "WATCH_ACK_INVALID");
  assert.deepEqual(partialAck.error.evidence, {
    path: "/",
    reason: "missing NDJSON newline",
  });
  assert.match(partialAck.error.nextAction, /newline-terminated/u);
});

test("watch CLI exits quietly when its stdout consumer disconnects", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-05T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("stdout-disconnect"),
  );
  const result = await withTimeout(
    runCliWithClosedStdout(["watch", "--json"], installation.env),
    2_000,
    "watch CLI did not stop after its stdout consumer disconnected",
  );
  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stderr, "");
});

test("watch CLI pauses acknowledged JSON replay until stdout drains", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-05T00:00:00.000Z");
  const stopDaemon = await startControlledDaemon(installation, clock);
  let cli: ControlledWatchCli | undefined;
  t.after(async () => {
    await cli?.stop().catch(() => undefined);
    await stopDaemon();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("three"),
  );
  cli = startControlledWatchCli(["watch", "--json"], installation.env);

  await cli.stdout.waitForWriteCount(1);
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(
    cli.stdout.chunks.length,
    1,
    "watch replay advanced while stdout was backpressured",
  );

  cli.stdout.release();
  await cli.stdout.waitForWriteCount(3);
  const sequences = cli.stdout.chunks.slice(0, 3).map((line) => {
    const frame = JSON.parse(line) as {
      readonly type: string;
      readonly event: { readonly sequence: number };
    };
    assert.equal(frame.type, "event");
    assert.equal(line.endsWith("\n"), true);
    assert.equal(line.slice(0, -1).includes("\n"), false);
    return frame.event.sequence;
  });
  assert.deepEqual(sequences, [1, 2, 3]);
  assert.equal(await cli.stop(), 0);
  assert.equal(cli.output.stderr, "");
});

test("watch CLI treats each human event as one backpressured acknowledgement unit", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-05T00:00:00.000Z");
  const stopDaemon = await startControlledDaemon(installation, clock);
  let cli: ControlledWatchCli | undefined;
  t.after(async () => {
    await cli?.stop().catch(() => undefined);
    await stopDaemon();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("one"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("two"),
  );
  cli = startControlledWatchCli(["watch"], installation.env);

  await cli.stdout.waitForWriteCount(1);
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(
    cli.stdout.chunks.length,
    1,
    "human watch evidence was split or replay advanced before drain",
  );
  assert.match(cli.stdout.chunks[0] ?? "", /^Event 1 DEFINITION_APPLIED at /u);
  assert.match(cli.stdout.chunks[0] ?? "", /\nResume cursor: [^\n]+\n$/u);

  cli.stdout.release();
  await cli.stdout.waitForWriteCount(2);
  assert.match(cli.stdout.chunks[1] ?? "", /^Event 2 DEFINITION_APPLIED at /u);
  assert.match(cli.stdout.chunks[1] ?? "", /\nResume cursor: [^\n]+\n$/u);
  assert.equal(await cli.stop(), 0);
  assert.equal(cli.output.stderr, "");
});

test("watch CLI waits for backpressured heartbeat output before reading the next frame", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-05T00:00:00.000Z");
  const stopDaemon = await startControlledDaemon(installation, clock);
  let cli: ControlledWatchCli | undefined;
  t.after(async () => {
    await cli?.stop().catch(() => undefined);
    await stopDaemon();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const position = await requestQueueEventCatchUp(installation.env);
  cli = startControlledWatchCli(
    ["watch", "--cursor", position.nextCursor, "--json"],
    installation.env,
  );

  await new Promise((resolve) => setTimeout(resolve, 50));
  clock.set("2026-05-05T00:00:05.000Z");
  await cli.stdout.waitForWriteCount(1);
  clock.set("2026-05-05T00:00:10.000Z");
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(
    cli.stdout.chunks.length,
    1,
    "watch read another heartbeat while stdout was backpressured",
  );

  cli.stdout.release();
  await cli.stdout.waitForWriteCount(2);
  const heartbeatInstants = cli.stdout.chunks.map((line) => {
    const frame = JSON.parse(line) as {
      readonly type: string;
      readonly sentAt: string;
    };
    assert.equal(frame.type, "heartbeat");
    return frame.sentAt;
  });
  assert.deepEqual(heartbeatInstants, [
    "2026-05-05T00:00:05.000Z",
    "2026-05-05T00:00:10.000Z",
  ]);
  assert.equal(await cli.stop(), 0);
  assert.equal(cli.output.stderr, "");
});

test("watch CLI exposes matching event evidence in JSON and human modes without a pager", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock("2026-05-05T00:00:00.000Z");
  const stop = await startControlledDaemon(installation, clock);
  t.after(async () => {
    await stop();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("seed"),
  );
  const firstPage = await requestQueueEventCatchUp(installation.env);
  const cursor = firstPage.nextCursor;
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("watched"),
  );

  const jsonCli = startCli(["watch", "--cursor", cursor, "--json"], {
    ...installation.env,
    PAGER: "omqueue-test-pager-must-not-run",
  });
  const jsonLine = await jsonCli.nextStdoutLine();
  const jsonFrame = JSON.parse(jsonLine) as {
    ok: boolean;
    operation: string;
    type: string;
    event: { sequence: number; eventCode: string; createdAt: string };
    cursor: string;
  };
  const jsonStopped = await jsonCli.stop();
  assert.equal(jsonStopped.code, 0, jsonStopped.stderr);
  assert.equal(jsonFrame.ok, true);
  assert.equal(jsonFrame.operation, "watch");
  assert.equal(jsonFrame.type, "event");
  assert.equal(jsonFrame.event.sequence, 2);

  const humanCli = startCli(["watch", "--cursor", cursor], {
    ...installation.env,
    PAGER: "omqueue-test-pager-must-not-run",
  });
  const eventLine = await humanCli.nextStdoutLine();
  const cursorLine = await humanCli.nextStdoutLine();
  const humanStopped = await humanCli.stop();
  assert.equal(humanStopped.code, 0, humanStopped.stderr);
  assert.match(eventLine, /Event 2 DEFINITION_APPLIED at /u);
  assert.match(
    eventLine,
    new RegExp(
      jsonFrame.event.createdAt.replaceAll(/[.*+?^${}()|[\]\\]/gu, "\\$&"),
      "u",
    ),
  );
  assert.match(
    cursorLine,
    new RegExp(
      `^Resume cursor: ${jsonFrame.cursor.replaceAll(/[.*+?^${}()|[\]\\]/gu, "\\$&")}$`,
      "u",
    ),
  );
});
