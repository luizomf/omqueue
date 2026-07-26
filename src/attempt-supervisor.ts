import { spawn } from "node:child_process";
import { readFile, unlink } from "node:fs/promises";
import { finished } from "node:stream/promises";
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
import { createPrivateOutputCapture, outputFileByteLength } from "./output.js";
import {
  removeAbsentResultPublication,
  validateResultPublication,
} from "./result.js";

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
  processGroup: Awaited<ReturnType<typeof captureExclusiveProcessGroup>>,
): Promise<CommandExit> {
  const stdoutCapture = await createPrivateOutputCapture(
    launch.output.stdout.path,
  );
  let stderrCapture: Awaited<ReturnType<typeof createPrivateOutputCapture>>;
  try {
    stderrCapture = await createPrivateOutputCapture(launch.output.stderr.path);
  } catch (error) {
    stdoutCapture.destroy();
    throw error;
  }
  if (launch.command === null) {
    stdoutCapture.end();
    stderrCapture.end();
    await Promise.all([finished(stdoutCapture), finished(stderrCapture)]);
    return {
      outcomeCode: "COMMAND_START_FAILED",
      exitCode: null,
      exitSignal: null,
      diagnostic:
        launch.startFailureDiagnostic ?? "Command paths could not be resolved.",
    };
  }
  const command = launch.command;
  const child = spawn(command.executable, command.arguments, {
    cwd: command.workingDirectory,
    env: launch.environment,
    detached: false,
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stoppingOutput = false;
  let outputError: unknown;
  let rejectOutput: (error: unknown) => void = () => undefined;
  const outputFailure = new Promise<never>((_resolve, reject) => {
    rejectOutput = reject;
  });
  const captureCompletion = (capture: typeof stdoutCapture): Promise<void> =>
    finished(capture).catch((error: unknown) => {
      outputError ??= error;
      rejectOutput(error);
    });
  const stdoutCompletion = captureCompletion(stdoutCapture);
  const stderrCompletion = captureCompletion(stderrCapture);
  child.stdout.once("error", (error) => {
    if (!stoppingOutput) rejectOutput(error);
  });
  child.stderr.once("error", (error) => {
    if (!stoppingOutput) rejectOutput(error);
  });
  child.stdout.pipe(stdoutCapture);
  child.stderr.pipe(stderrCapture);

  const completion = new Promise<CommandExit>((resolve) => {
    let settled = false;
    const finish = (result: CommandExit): void => {
      if (settled) return;
      settled = true;
      resolve(result);
    };
    child.once("error", (error: NodeJS.ErrnoException) => {
      finish({
        outcomeCode: "COMMAND_START_FAILED",
        exitCode: null,
        exitSignal: null,
        diagnostic: `Command could not start (${error.code ?? "UNKNOWN"}).`,
      });
    });
    child.once("exit", (exitCode, exitSignal) => {
      finish(commandExit(exitCode, exitSignal));
    });
  });
  child.stdin.once("error", () => undefined);
  child.stdin.end(launch.canonicalTriggerInput, "utf8");

  const result = await Promise.race([completion, outputFailure]);
  await Promise.race([
    waitForExclusiveProcessGroupCompletion(processGroup),
    outputFailure,
  ]);

  stoppingOutput = true;
  child.stdout.unpipe(stdoutCapture);
  child.stderr.unpipe(stderrCapture);
  stdoutCapture.end();
  stderrCapture.end();
  await Promise.all([stdoutCompletion, stderrCompletion]);
  child.stdout.destroy();
  child.stderr.destroy();
  if (outputError !== undefined) throw outputError;
  return result;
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
  const commandResult = await execute(launch, processGroup);
  const publication = await validateResultPublication(launch.result);
  if (publication.valid && publication.result === null) {
    await removeAbsentResultPublication(launch.result).catch(() => undefined);
  }
  const result = publication.valid
    ? commandResult
    : {
        ...commandResult,
        outcomeCode: "RESULT_PUBLICATION_INVALID" as const,
        diagnostic: publication.diagnostic,
      };
  const packet: TerminalAttemptPacket = {
    formatVersion: 1,
    attemptId: launch.attemptId,
    jobId: launch.jobId,
    ownershipFence: launch.ownershipFence,
    finishedAt: new Date().toISOString(),
    ...result,
    output: {
      stdout: {
        artifactId: launch.output.stdout.artifactId,
        totalBytes: await outputFileByteLength(launch.output.stdout.path),
      },
      stderr: {
        artifactId: launch.output.stderr.artifactId,
        totalBytes: await outputFileByteLength(launch.output.stderr.path),
      },
    },
    result: publication.valid ? publication.result : null,
  };
  await publishTerminalAttemptPacket(launch.terminalPacketPath, packet);
}

void main().catch(() => {
  process.exitCode = 70;
});
