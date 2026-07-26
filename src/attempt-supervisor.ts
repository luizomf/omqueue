import { spawn } from "node:child_process";
import { readFile, unlink } from "node:fs/promises";
import {
  parseAttemptLaunch,
  publishTerminalAttemptPacket,
  type AttemptOutcomeCode,
  type TerminalAttemptPacket,
} from "./attempt-protocol.js";
import {
  captureExclusiveProcessGroup,
  waitForExclusiveProcessGroupCompletion,
} from "./process-identity.js";

interface CommandExit {
  readonly outcomeCode: AttemptOutcomeCode;
  readonly exitCode: number | null;
  readonly exitSignal: string | null;
  readonly diagnostic: string;
}

function commandExit(
  exitCode: number | null,
  exitSignal: NodeJS.Signals | null,
): CommandExit {
  if (exitCode === 0 && exitSignal === null) {
    return {
      outcomeCode: "COMMAND_SUCCEEDED",
      exitCode,
      exitSignal,
      diagnostic: "Command exited successfully.",
    };
  }
  if (exitSignal !== null) {
    return {
      outcomeCode: "COMMAND_TERMINATED_BY_SIGNAL",
      exitCode,
      exitSignal,
      diagnostic: `Command terminated by ${exitSignal}.`,
    };
  }
  return {
    outcomeCode: "COMMAND_EXITED_NONZERO",
    exitCode,
    exitSignal,
    diagnostic: `Command exited with status ${exitCode ?? "unavailable"}.`,
  };
}

async function execute(
  launch: NonNullable<ReturnType<typeof parseAttemptLaunch>>,
): Promise<CommandExit> {
  if (launch.command === null) {
    return {
      outcomeCode: "COMMAND_START_FAILED",
      exitCode: null,
      exitSignal: null,
      diagnostic:
        launch.startFailureDiagnostic ?? "Command paths could not be resolved.",
    };
  }
  const command = launch.command;
  return await new Promise<CommandExit>((resolve) => {
    const child = spawn(command.executable, command.arguments, {
      cwd: command.workingDirectory,
      env: launch.environment,
      detached: false,
      stdio: ["pipe", "ignore", "ignore"],
    });
    let settled = false;
    const finish = (result: CommandExit): void => {
      if (settled) return;
      settled = true;
      resolve(result);
    };
    child.stdin.once("error", () => undefined);
    child.once("error", (error: NodeJS.ErrnoException) => {
      finish({
        outcomeCode: "COMMAND_START_FAILED",
        exitCode: null,
        exitSignal: null,
        diagnostic: `Command could not start (${error.code ?? "UNKNOWN"}).`,
      });
    });
    child.once("close", (exitCode, exitSignal) => {
      finish(commandExit(exitCode, exitSignal));
    });
    child.stdin.end(launch.canonicalTriggerInput, "utf8");
  });
}

async function main(): Promise<void> {
  const launchPath = process.argv[2];
  if (launchPath === undefined || process.argv.length !== 3) {
    process.exitCode = 64;
    return;
  }
  const launch = parseAttemptLaunch(
    JSON.parse(await readFile(launchPath, "utf8")),
  );
  if (launch === undefined) {
    process.exitCode = 65;
    return;
  }
  await unlink(launchPath).catch(() => undefined);
  const processGroup = await captureExclusiveProcessGroup();
  const result = await execute(launch);
  await waitForExclusiveProcessGroupCompletion(processGroup);
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: launch.attemptId,
    jobId: launch.jobId,
    ownershipFence: launch.ownershipFence,
    finishedAt: new Date().toISOString(),
    ...result,
  };
  await publishTerminalAttemptPacket(launch.terminalPacketPath, packet);
}

void main().catch(() => {
  process.exitCode = 70;
});
