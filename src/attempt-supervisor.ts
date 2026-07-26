import { spawn } from "node:child_process";
import { readFile, unlink } from "node:fs/promises";
import { dirname } from "node:path";
import { finished } from "node:stream/promises";
import { Transform } from "node:stream";
import {
  attemptControlAcknowledgementPath,
  attemptControlRequestPath,
  attemptSupervisorPath,
  parseAttemptLaunch,
  publishAttemptControlAcknowledgement,
  publishAttemptSupervisorRecord,
  publishTerminalAttemptPacket,
  readAttemptControlRequest,
  type AttemptOutcomeCode,
  type TerminalAttemptPacket,
} from "./attempt-protocol.js";
import {
  captureExclusiveProcessGroup,
  captureProcessIdentity,
  terminateExclusiveProcessGroup,
  waitForExclusiveProcessGroupCompletion,
} from "./process-identity.js";
import { createPrivateOutputCapture, inspectOutputArtifact } from "./output.js";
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

interface ExecutionResult {
  readonly commandExit: CommandExit;
  readonly outputLimitExceeded: boolean;
}

interface CombinedOutputLimit {
  remainingBytes: number;
  exceeded: boolean;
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

function limitedOutputStream(
  limit: CombinedOutputLimit,
  onExceeded: () => void,
): Transform {
  return new Transform({
    transform(chunk: Buffer, _encoding, callback): void {
      const retainedBytes = Math.min(chunk.length, limit.remainingBytes);
      limit.remainingBytes -= retainedBytes;
      if (retainedBytes < chunk.length && !limit.exceeded) {
        limit.exceeded = true;
        onExceeded();
      }
      callback(
        null,
        retainedBytes === 0 ? undefined : chunk.subarray(0, retainedBytes),
      );
    },
  });
}

async function execute(
  launch: NonNullable<ReturnType<typeof parseAttemptLaunch>>,
): Promise<ExecutionResult> {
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
      commandExit: {
        outcomeCode: "COMMAND_START_FAILED",
        exitCode: null,
        exitSignal: null,
        diagnostic:
          launch.startFailureDiagnostic ??
          "Command paths could not be resolved.",
      },
      outputLimitExceeded: false,
    };
  }

  const command = launch.command;
  const child = spawn(command.executable, command.arguments, {
    cwd: command.workingDirectory,
    env: launch.environment,
    // Keep the supervisor outside the Runner-only process group so one
    // group-scoped signal can terminate every non-escaped command member.
    detached: true,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const processGroup =
    child.pid === undefined
      ? undefined
      : captureExclusiveProcessGroup(child.pid);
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
  child.stdout.once("error", rejectOutput);
  child.stderr.once("error", rejectOutput);

  const outputLimit: CombinedOutputLimit = {
    remainingBytes: launch.attemptOutputByteLimit,
    exceeded: false,
  };
  let termination: Promise<void> | undefined;
  const onOutputLimitExceeded = (): void => {
    if (processGroup === undefined) {
      rejectOutput(new Error("Attempt process group is unavailable"));
      return;
    }
    termination = terminateExclusiveProcessGroup(
      processGroup,
      launch.cancellationGraceMs,
    );
    void termination.catch(rejectOutput);
  };
  const stdoutLimitStream = limitedOutputStream(
    outputLimit,
    onOutputLimitExceeded,
  );
  const stderrLimitStream = limitedOutputStream(
    outputLimit,
    onOutputLimitExceeded,
  );
  child.stdout.pipe(stdoutLimitStream).pipe(stdoutCapture);
  child.stderr.pipe(stderrLimitStream).pipe(stderrCapture);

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
  if (processGroup !== undefined) {
    await Promise.race([
      waitForExclusiveProcessGroupCompletion(processGroup),
      outputFailure,
    ]);
  }
  if (termination !== undefined) await termination;

  // Process-table completion can precede delivery of bytes already buffered in
  // the pipes. Keep normal pipelines attached through EOF and durable flush. If
  // an escaped process deliberately retains an inherited pipe, close only after
  // every readable, Transform, and file-write buffer is empty on two later event
  // loop turns; escaped processes are outside the Attempt completion boundary.
  const outputCompletion = Promise.all([stdoutCompletion, stderrCompletion]);
  const buffersAreEmpty = (): boolean =>
    child.stdout.readableLength === 0 &&
    child.stderr.readableLength === 0 &&
    stdoutLimitStream.writableLength === 0 &&
    stderrLimitStream.writableLength === 0 &&
    stdoutLimitStream.readableLength === 0 &&
    stderrLimitStream.readableLength === 0 &&
    stdoutCapture.writableLength === 0 &&
    stderrCapture.writableLength === 0 &&
    !stdoutCapture.writableNeedDrain &&
    !stderrCapture.writableNeedDrain;
  const closeAfterBufferedOutput = async (): Promise<void> => {
    for (;;) {
      await new Promise<void>((resolve) => setImmediate(resolve));
      if (!buffersAreEmpty()) continue;
      await new Promise<void>((resolve) => setImmediate(resolve));
      if (buffersAreEmpty()) break;
    }
    if (child.stdout.readableEnded && child.stderr.readableEnded) return;
    child.stdout.unpipe(stdoutLimitStream);
    child.stderr.unpipe(stderrLimitStream);
    child.stdout.destroy();
    child.stderr.destroy();
    if (!stdoutLimitStream.writableEnded) stdoutLimitStream.end();
    if (!stderrLimitStream.writableEnded) stderrLimitStream.end();
  };
  await Promise.race([outputCompletion, closeAfterBufferedOutput()]);
  await Promise.race([outputCompletion, outputFailure]);
  if (outputError !== undefined) throw outputError;
  return { commandExit: result, outputLimitExceeded: outputLimit.exceeded };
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
  const runtimeDirectory = dirname(launch.terminalPacketPath);
  const supervisorPath = attemptSupervisorPath(
    runtimeDirectory,
    launch.attemptId,
  );
  const controlPath = attemptControlRequestPath(
    runtimeDirectory,
    launch.attemptId,
  );
  const acknowledgementPath = attemptControlAcknowledgementPath(
    runtimeDirectory,
    launch.attemptId,
  );
  const supervisorIdentity = await captureProcessIdentity(process.pid);
  let heartbeatSequence = 0;
  let heartbeatWork: Promise<void> | undefined;
  const publishHeartbeat = async (): Promise<void> => {
    const nextSequence = heartbeatSequence + 1;
    await publishAttemptSupervisorRecord(supervisorPath, {
      formatVersion: 1,
      attemptId: launch.attemptId,
      jobId: launch.jobId,
      ownershipFence: launch.ownershipFence,
      supervisorPid: supervisorIdentity.pid,
      supervisorStartEvidence: supervisorIdentity.startEvidence,
      heartbeatSequence: nextSequence,
      heartbeatAt: new Date().toISOString(),
      terminalPacketPath: launch.terminalPacketPath,
    });
    heartbeatSequence = nextSequence;
  };
  await publishHeartbeat();
  const heartbeatTimer = setInterval(() => {
    if (heartbeatWork !== undefined) return;
    heartbeatWork = publishHeartbeat()
      .catch(() => undefined)
      .finally(() => (heartbeatWork = undefined));
  }, launch.leaseHeartbeatMs);
  heartbeatTimer.unref();

  let controlWork: Promise<void> | undefined;
  const processControlRequest = async (): Promise<void> => {
    const request = await readAttemptControlRequest(controlPath);
    if (
      request === undefined ||
      request.attemptId !== launch.attemptId ||
      request.jobId !== launch.jobId ||
      request.ownershipFence !== launch.ownershipFence
    ) {
      return;
    }
    await publishAttemptControlAcknowledgement(acknowledgementPath, {
      ...request,
      supervisorPid: supervisorIdentity.pid,
      supervisorStartEvidence: supervisorIdentity.startEvidence,
      heartbeatSequence,
    });
    await unlink(controlPath).catch(() => undefined);
  };
  const controlTimer = setInterval(() => {
    if (controlWork !== undefined) return;
    controlWork = processControlRequest()
      .catch(() => undefined)
      .finally(() => (controlWork = undefined));
  }, 50);
  controlTimer.unref();

  try {
    const execution = await execute(launch);
    const publication = await validateResultPublication(launch.result);
    if (publication.valid && publication.result === null) {
      await removeAbsentResultPublication(launch.result).catch(() => undefined);
    }
    const oversizedResult =
      publication.valid &&
      publication.result !== null &&
      publication.result.totalBytes > launch.resultArtifactByteLimit;
    const retainedResult =
      publication.valid && !oversizedResult ? publication.result : null;

    let outcome: CommandExit;
    if (execution.outputLimitExceeded) {
      outcome = {
        ...execution.commandExit,
        outcomeCode: "OUTPUT_LIMIT_EXCEEDED",
        diagnostic: `Combined stdout and stderr exceeded the ${launch.attemptOutputByteLimit}-byte Output limit.`,
      };
    } else if (!publication.valid) {
      outcome = {
        ...execution.commandExit,
        outcomeCode: "RESULT_PUBLICATION_INVALID",
        diagnostic: publication.diagnostic,
      };
    } else if (oversizedResult) {
      outcome = {
        ...execution.commandExit,
        outcomeCode: "RESULT_LIMIT_EXCEEDED",
        diagnostic: `Result artifact exceeds the ${launch.resultArtifactByteLimit}-byte Result limit.`,
      };
    } else {
      outcome = execution.commandExit;
    }

    const stateRoot = dirname(dirname(launch.output.stdout.path));
    const stdout = inspectOutputArtifact(
      stateRoot,
      launch.output.stdout.artifactId,
      null,
    );
    const stderr = inspectOutputArtifact(
      stateRoot,
      launch.output.stderr.artifactId,
      null,
    );
    const packet: TerminalAttemptPacket = {
      formatVersion: 1,
      attemptId: launch.attemptId,
      jobId: launch.jobId,
      ownershipFence: launch.ownershipFence,
      finishedAt: new Date().toISOString(),
      ...outcome,
      output: {
        stdout: {
          artifactId: launch.output.stdout.artifactId,
          ...stdout,
        },
        stderr: {
          artifactId: launch.output.stderr.artifactId,
          ...stderr,
        },
      },
      result: retainedResult,
    };
    clearInterval(controlTimer);
    clearInterval(heartbeatTimer);
    await Promise.all([heartbeatWork, controlWork]);
    await publishTerminalAttemptPacket(launch.terminalPacketPath, packet);
    await Promise.all([
      unlink(supervisorPath).catch(() => undefined),
      unlink(controlPath).catch(() => undefined),
      unlink(acknowledgementPath).catch(() => undefined),
    ]);
  } finally {
    clearInterval(controlTimer);
    clearInterval(heartbeatTimer);
  }
}

void main().catch(() => {
  process.exitCode = 70;
});
