import { spawn } from "node:child_process";
import { readdir, unlink } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import {
  COMMAND_PATH,
  ensureAttemptRuntimeDirectory,
  isTerminalPacketFileName,
  readTerminalAttemptPacket,
  writeAttemptLaunch,
  type AttemptCommandIdentity,
} from "./attempt-protocol.js";
import {
  resolveDefinitionCommand,
  type DefinitionReadinessContext,
} from "./definition-readiness.js";
import type { QueueState } from "./definition-store.js";

const SUPERVISOR_PATH = fileURLToPath(
  new URL("./attempt-supervisor.js", import.meta.url),
);
const POLL_INTERVAL_MS = 100;

export interface AttemptRunner {
  stop(): void;
}

export function startAttemptRunner(
  state: QueueState,
  stateRoot: string,
  commandIdentity: AttemptCommandIdentity,
  readinessContext: DefinitionReadinessContext,
): AttemptRunner {
  let stopped = false;
  let ticking = false;

  const collectTerminalPackets = async (): Promise<void> => {
    const runtimeDirectory = await ensureAttemptRuntimeDirectory(stateRoot);
    const names = await readdir(runtimeDirectory);
    for (const name of names) {
      if (!isTerminalPacketFileName(name)) continue;
      const path = `${runtimeDirectory}/${name}`;
      const packet = await readTerminalAttemptPacket(path);
      if (packet === undefined) continue;
      if (state.finalizeAttempt(packet) === "finalized") {
        await unlink(path).catch(() => undefined);
      }
    }
  };

  const launchOne = async (): Promise<void> => {
    const claimed = state.claimNextQueuedJob();
    if (claimed === undefined) return;
    const resolution = resolveDefinitionCommand(
      claimed.command,
      readinessContext,
    );
    const { launchPath } = await writeAttemptLaunch(
      stateRoot,
      {
        ...claimed,
        command: resolution.resolved ? resolution.command : null,
        startFailureDiagnostic: resolution.resolved
          ? null
          : resolution.diagnostic,
      },
      commandIdentity,
    );
    await new Promise<void>((resolve, reject) => {
      const supervisor = spawn(
        process.execPath,
        [SUPERVISOR_PATH, launchPath],
        {
          detached: true,
          env: { PATH: COMMAND_PATH },
          stdio: "ignore",
        },
      );
      supervisor.once("error", reject);
      supervisor.once("spawn", () => {
        supervisor.unref();
        resolve();
      });
    });
  };

  const tick = async (): Promise<void> => {
    if (stopped || ticking) return;
    ticking = true;
    try {
      await collectTerminalPackets();
      await launchOne();
    } catch {
      // Durable launch and recovery diagnostics are introduced with reconciliation.
    } finally {
      ticking = false;
    }
  };

  void tick();
  const timer = setInterval(() => {
    void tick();
  }, POLL_INTERVAL_MS);
  timer.unref();

  return {
    stop(): void {
      stopped = true;
      clearInterval(timer);
    },
  };
}
