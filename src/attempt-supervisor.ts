import { spawn } from "node:child_process";
import { readFile, unlink } from "node:fs/promises";
import { dirname } from "node:path";
import { finished } from "node:stream/promises";
import { Transform } from "node:stream";
import {
  attemptCancellationAcknowledgementPath,
  attemptCancellationRequestPath,
  attemptControlAcknowledgementPath,
  attemptControlRequestPath,
  attemptExecutionTimeoutAcknowledgementPath,
  attemptExecutionTimeoutRequestPath,
  attemptSupervisorPath,
  parseAttemptLaunch,
  publishAttemptCancellationControlAcknowledgement,
  publishAttemptControlAcknowledgement,
  publishAttemptExecutionTimeoutControlAcknowledgement,
  publishAttemptSupervisorRecord,
  publishTerminalAttemptPacket,
  readAttemptCancellationControlRequest,
  readAttemptControlRequest,
  readAttemptExecutionTimeoutControlRequest,
  removeAttemptTemporaryDirectory,
  type AttemptCancellationControlRequest,
  type AttemptExecutionTimeoutControlRequest,
  type AttemptOutcomeCode,
  type TerminalAttemptCancellation,
  type TerminalAttemptExecutionTimeout,
  type TerminalAttemptPacket,
} from "./attempt-protocol.js";
import {
  cancelExclusiveProcessGroup,
  captureExclusiveProcessGroup,
  captureHostBootIdentity,
  captureProcessIdentity,
  ProcessGroupTerminationUnconfirmedError,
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
  readonly cancellationUnconfirmed: boolean;
  readonly executionTimeoutUnconfirmed: boolean;
}

type CancellationResolution =
  | {
      readonly request: AttemptCancellationControlRequest;
      readonly status: "late";
      readonly signalDeliveredAt: null;
    }
  | {
      readonly request: AttemptCancellationControlRequest;
      readonly status: "cancelled";
      readonly signalDeliveredAt: string;
    }
  | {
      readonly request: AttemptCancellationControlRequest;
      readonly status: "unknown";
      readonly signalDeliveredAt: string | null;
    };

interface ExecutionCancellationBoundary {
  readonly unconfirmed: Promise<void>;
  isUnconfirmed(): boolean;
  register(
    handler: (
      request: AttemptCancellationControlRequest,
    ) => Promise<CancellationResolution>,
  ): void;
}

type ExecutionTimeoutResolution =
  | {
      readonly request: AttemptExecutionTimeoutControlRequest;
      readonly status: "late";
      readonly signalDeliveredAt: null;
    }
  | {
      readonly request: AttemptExecutionTimeoutControlRequest;
      readonly status: "timed_out";
      readonly signalDeliveredAt: string;
    }
  | {
      readonly request: AttemptExecutionTimeoutControlRequest;
      readonly status: "unknown";
      readonly signalDeliveredAt: string | null;
    };

interface ExecutionTimeoutBoundary {
  readonly unconfirmed: Promise<void>;
  isUnconfirmed(): boolean;
  register(
    handler: (
      request: AttemptExecutionTimeoutControlRequest,
    ) => Promise<ExecutionTimeoutResolution>,
  ): void;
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
  cancellation: ExecutionCancellationBoundary,
  executionTimeout: ExecutionTimeoutBoundary,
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
      cancellationUnconfirmed: false,
      executionTimeoutUnconfirmed: false,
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
  cancellation.register(async (request) => {
    if (processGroup === undefined) {
      return { request, status: "unknown", signalDeliveredAt: null };
    }
    let signalDeliveredAt: string | null = null;
    try {
      const result = await cancelExclusiveProcessGroup(
        processGroup,
        launch.cancellationGraceMs,
        () => (signalDeliveredAt = new Date().toISOString()),
      );
      if (result.status === "late") {
        return { request, status: "late", signalDeliveredAt: null };
      }
      if (signalDeliveredAt === null) {
        return { request, status: "unknown", signalDeliveredAt: null };
      }
      return { request, status: "cancelled", signalDeliveredAt };
    } catch (error) {
      return {
        request,
        status: "unknown",
        signalDeliveredAt:
          error instanceof ProcessGroupTerminationUnconfirmedError &&
          error.signalDelivered
            ? signalDeliveredAt
            : null,
      };
    }
  });
  executionTimeout.register(async (request) => {
    if (processGroup === undefined) {
      return { request, status: "unknown", signalDeliveredAt: null };
    }
    let signalDeliveredAt: string | null = null;
    try {
      const result = await cancelExclusiveProcessGroup(
        processGroup,
        launch.cancellationGraceMs,
        () => (signalDeliveredAt = new Date().toISOString()),
      );
      if (result.status === "late") {
        return { request, status: "late", signalDeliveredAt: null };
      }
      if (signalDeliveredAt === null) {
        return { request, status: "unknown", signalDeliveredAt: null };
      }
      return { request, status: "timed_out", signalDeliveredAt };
    } catch (error) {
      return {
        request,
        status: "unknown",
        signalDeliveredAt:
          error instanceof ProcessGroupTerminationUnconfirmedError &&
          error.signalDelivered
            ? signalDeliveredAt
            : null,
      };
    }
  });
  let outputFailed = false;
  let rejectOutput: (error: unknown) => void = () => undefined;
  const outputFailure = new Promise<never>((_resolve, reject) => {
    rejectOutput = reject;
  });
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
  const closeOutputPipelines = (): void => {
    child.stdout.unpipe(stdoutLimitStream);
    child.stderr.unpipe(stderrLimitStream);
    stdoutLimitStream.unpipe(stdoutCapture);
    stderrLimitStream.unpipe(stderrCapture);
    child.stdout.destroy();
    child.stderr.destroy();
    stdoutLimitStream.destroy();
    stderrLimitStream.destroy();
    stdoutCapture.destroy();
    stderrCapture.destroy();
  };
  let stdoutCompletion!: Promise<void>;
  let stderrCompletion!: Promise<void>;
  const failOutput = (error: unknown): void => {
    if (outputFailed) return;
    outputFailed = true;
    closeOutputPipelines();
    if (processGroup !== undefined) {
      termination ??= terminateExclusiveProcessGroup(
        processGroup,
        launch.cancellationGraceMs,
      );
    }
    void (async () => {
      await Promise.allSettled([stdoutCompletion, stderrCompletion]);
      if (termination !== undefined) await termination;
    })().then(
      () => rejectOutput(error),
      (terminationError: unknown) =>
        rejectOutput(
          new AggregateError(
            [error, terminationError],
            "Output capture failed and Attempt process-group termination could not be confirmed",
          ),
        ),
    );
  };
  const captureCompletion = (capture: typeof stdoutCapture): Promise<void> =>
    finished(capture).catch(failOutput);
  stdoutCompletion = captureCompletion(stdoutCapture);
  stderrCompletion = captureCompletion(stderrCapture);
  child.stdout.once("error", failOutput);
  child.stderr.once("error", failOutput);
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

  let result: CommandExit | undefined;
  try {
    result = await Promise.race([
      completion,
      outputFailure,
      cancellation.unconfirmed.then(() => undefined),
      executionTimeout.unconfirmed.then(() => undefined),
    ]);
    if (result !== undefined && processGroup !== undefined) {
      await Promise.race([
        waitForExclusiveProcessGroupCompletion(processGroup),
        outputFailure,
        cancellation.unconfirmed,
        executionTimeout.unconfirmed,
      ]);
    }
    if (result !== undefined && termination !== undefined) await termination;
  } catch (error) {
    if (outputFailed) await outputFailure;
    throw error;
  }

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
  if (
    result === undefined ||
    cancellation.isUnconfirmed() ||
    executionTimeout.isUnconfirmed()
  ) {
    child.stdout.unpipe(stdoutLimitStream);
    child.stderr.unpipe(stderrLimitStream);
    child.stdout.destroy();
    child.stderr.destroy();
    if (!stdoutLimitStream.writableEnded) stdoutLimitStream.end();
    if (!stderrLimitStream.writableEnded) stderrLimitStream.end();
    await Promise.allSettled([stdoutCompletion, stderrCompletion]);
    if (outputFailed) await outputFailure;
    return {
      commandExit: {
        outcomeCode: "COMMAND_START_FAILED",
        exitCode: null,
        exitSignal: null,
        diagnostic: "Attempt termination could not be confirmed.",
      },
      outputLimitExceeded: outputLimit.exceeded,
      cancellationUnconfirmed: cancellation.isUnconfirmed(),
      executionTimeoutUnconfirmed: executionTimeout.isUnconfirmed(),
    };
  }
  await Promise.race([outputCompletion, closeAfterBufferedOutput()]);
  await Promise.race([outputCompletion, outputFailure]);
  if (outputFailed) await outputFailure;
  return {
    commandExit: result,
    outputLimitExceeded: outputLimit.exceeded,
    cancellationUnconfirmed: false,
    executionTimeoutUnconfirmed: false,
  };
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
  const cancellationPath = attemptCancellationRequestPath(
    runtimeDirectory,
    launch.attemptId,
  );
  const cancellationAcknowledgementPath =
    attemptCancellationAcknowledgementPath(runtimeDirectory, launch.attemptId);
  const executionTimeoutPath = attemptExecutionTimeoutRequestPath(
    runtimeDirectory,
    launch.attemptId,
  );
  const executionTimeoutAcknowledgementPath =
    attemptExecutionTimeoutAcknowledgementPath(
      runtimeDirectory,
      launch.attemptId,
    );
  const [supervisorIdentity, hostBootIdentity] = await Promise.all([
    captureProcessIdentity(process.pid),
    captureHostBootIdentity(),
  ]);
  let heartbeatSequence = 0;
  let heartbeatWork: Promise<void> | undefined;
  const publishHeartbeat = async (): Promise<void> => {
    const nextSequence = heartbeatSequence + 1;
    await publishAttemptSupervisorRecord(supervisorPath, {
      formatVersion: 2,
      attemptId: launch.attemptId,
      jobId: launch.jobId,
      ownershipFence: launch.ownershipFence,
      supervisorPid: supervisorIdentity.pid,
      supervisorStartEvidence: supervisorIdentity.startEvidence,
      hostBootIdentity,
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

  let cancellationHandler:
    | ((
        request: AttemptCancellationControlRequest,
      ) => Promise<CancellationResolution>)
    | undefined;
  let cancellationResolution: CancellationResolution | undefined;
  let cancellationWork: Promise<CancellationResolution> | undefined;
  let cancellationControlWork: Promise<void> | undefined;
  let cancellationUnconfirmed = false;
  let resolveCancellationUnconfirmed!: () => void;
  const unconfirmed = new Promise<void>(
    (resolve) => (resolveCancellationUnconfirmed = resolve),
  );
  const cancellationBoundary: ExecutionCancellationBoundary = {
    unconfirmed,
    isUnconfirmed: () => cancellationUnconfirmed,
    register(handler): void {
      cancellationHandler = handler;
    },
  };
  const processCancellationRequest = async (): Promise<void> => {
    const request =
      await readAttemptCancellationControlRequest(cancellationPath);
    if (
      request === undefined ||
      request.attemptId !== launch.attemptId ||
      request.jobId !== launch.jobId ||
      request.ownershipFence !== launch.ownershipFence ||
      cancellationHandler === undefined
    ) {
      return;
    }
    if (
      cancellationResolution?.request.requestId === request.requestId ||
      cancellationWork !== undefined ||
      executionTimeoutWork !== undefined
    ) {
      return;
    }
    cancellationWork = cancellationHandler(request);
    cancellationResolution = await cancellationWork;
    if (cancellationResolution.status === "unknown") {
      cancellationUnconfirmed = true;
      resolveCancellationUnconfirmed();
    }
  };
  const cancellationTimer = setInterval(() => {
    if (cancellationControlWork !== undefined) return;
    cancellationControlWork = processCancellationRequest()
      .catch(() => undefined)
      .finally(() => (cancellationControlWork = undefined));
  }, 25);
  cancellationTimer.unref();

  let executionTimeoutHandler:
    | ((
        request: AttemptExecutionTimeoutControlRequest,
      ) => Promise<ExecutionTimeoutResolution>)
    | undefined;
  let executionTimeoutResolution: ExecutionTimeoutResolution | undefined;
  let executionTimeoutWork: Promise<ExecutionTimeoutResolution> | undefined;
  let executionTimeoutControlWork: Promise<void> | undefined;
  let executionTimeoutUnconfirmed = false;
  let resolveExecutionTimeoutUnconfirmed!: () => void;
  const executionTimeoutUnconfirmedPromise = new Promise<void>(
    (resolve) => (resolveExecutionTimeoutUnconfirmed = resolve),
  );
  const executionTimeoutBoundary: ExecutionTimeoutBoundary = {
    unconfirmed: executionTimeoutUnconfirmedPromise,
    isUnconfirmed: () => executionTimeoutUnconfirmed,
    register(handler): void {
      executionTimeoutHandler = handler;
    },
  };
  const processExecutionTimeoutRequest = async (): Promise<void> => {
    const request =
      await readAttemptExecutionTimeoutControlRequest(executionTimeoutPath);
    if (
      request === undefined ||
      request.attemptId !== launch.attemptId ||
      request.jobId !== launch.jobId ||
      request.ownershipFence !== launch.ownershipFence ||
      executionTimeoutHandler === undefined
    ) {
      return;
    }
    if (
      executionTimeoutResolution?.request.requestId === request.requestId ||
      executionTimeoutWork !== undefined ||
      cancellationWork !== undefined
    ) {
      return;
    }
    executionTimeoutWork = executionTimeoutHandler(request);
    executionTimeoutResolution = await executionTimeoutWork;
    if (executionTimeoutResolution.status === "unknown") {
      executionTimeoutUnconfirmed = true;
      resolveExecutionTimeoutUnconfirmed();
    }
  };
  const executionTimeoutTimer = setInterval(() => {
    if (executionTimeoutControlWork !== undefined) return;
    executionTimeoutControlWork = processExecutionTimeoutRequest()
      .catch(() => undefined)
      .finally(() => (executionTimeoutControlWork = undefined));
  }, 25);
  executionTimeoutTimer.unref();

  try {
    const execution = await execute(
      launch,
      cancellationBoundary,
      executionTimeoutBoundary,
    );
    clearInterval(cancellationTimer);
    clearInterval(executionTimeoutTimer);
    await Promise.all([
      cancellationControlWork,
      cancellationWork,
      executionTimeoutControlWork,
      executionTimeoutWork,
    ]);
    if (
      execution.cancellationUnconfirmed &&
      cancellationResolution?.status === "unknown"
    ) {
      await publishAttemptCancellationControlAcknowledgement(
        cancellationAcknowledgementPath,
        {
          ...cancellationResolution.request,
          outcome: "termination_unconfirmed",
          signalDeliveredAt: cancellationResolution.signalDeliveredAt,
          observedAt: new Date().toISOString(),
        },
      );
      await Promise.all([
        unlink(supervisorPath).catch(() => undefined),
        unlink(controlPath).catch(() => undefined),
        unlink(acknowledgementPath).catch(() => undefined),
        unlink(cancellationPath).catch(() => undefined),
      ]);
      return;
    }
    if (
      execution.executionTimeoutUnconfirmed &&
      executionTimeoutResolution?.status === "unknown"
    ) {
      await publishAttemptExecutionTimeoutControlAcknowledgement(
        executionTimeoutAcknowledgementPath,
        {
          ...executionTimeoutResolution.request,
          outcome: "termination_unconfirmed",
          signalDeliveredAt: executionTimeoutResolution.signalDeliveredAt,
          observedAt: new Date().toISOString(),
        },
      );
      await Promise.all([
        unlink(supervisorPath).catch(() => undefined),
        unlink(controlPath).catch(() => undefined),
        unlink(acknowledgementPath).catch(() => undefined),
        unlink(executionTimeoutPath).catch(() => undefined),
      ]);
      return;
    }
    const publication = await validateResultPublication(
      launch.result,
      launch.resultArtifactByteLimit,
    );
    if (publication.valid && publication.result === null) {
      await removeAbsentResultPublication(launch.result).catch(() => undefined);
    }
    const retainedResult = publication.valid ? publication.result : null;

    let outcome: CommandExit;
    if (execution.outputLimitExceeded) {
      outcome = {
        ...execution.commandExit,
        outcomeCode: "OUTPUT_LIMIT_EXCEEDED",
        diagnostic: `Combined stdout and stderr exceeded the ${launch.attemptOutputByteLimit}-byte Output limit.`,
      };
    } else if (!publication.valid) {
      outcome =
        publication.reason === "limit_exceeded"
          ? {
              ...execution.commandExit,
              outcomeCode: "RESULT_LIMIT_EXCEEDED",
              diagnostic: `Result artifact exceeds the ${launch.resultArtifactByteLimit}-byte Result limit.`,
            }
          : {
              ...execution.commandExit,
              outcomeCode: "RESULT_PUBLICATION_INVALID",
              diagnostic: publication.diagnostic,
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
    const resourceFailure =
      execution.outputLimitExceeded ||
      outcome.outcomeCode === "RESULT_LIMIT_EXCEEDED" ||
      outcome.outcomeCode === "RESULT_PUBLICATION_INVALID";
    const packetCancellation: TerminalAttemptCancellation | undefined =
      cancellationResolution === undefined ||
      cancellationResolution.status === "unknown"
        ? undefined
        : {
            requestId: cancellationResolution.request.requestId,
            status:
              resourceFailure && cancellationResolution.status === "cancelled"
                ? "superseded"
                : cancellationResolution.status,
            signalDeliveredAt: cancellationResolution.signalDeliveredAt,
          };
    const packetExecutionTimeout: TerminalAttemptExecutionTimeout | undefined =
      executionTimeoutResolution === undefined ||
      executionTimeoutResolution.status === "unknown"
        ? undefined
        : {
            requestId: executionTimeoutResolution.request.requestId,
            status:
              resourceFailure &&
              executionTimeoutResolution.status === "timed_out"
                ? "superseded"
                : executionTimeoutResolution.status,
            signalDeliveredAt: executionTimeoutResolution.signalDeliveredAt,
          };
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
      ...(packetCancellation === undefined
        ? {}
        : { cancellation: packetCancellation }),
      ...(packetExecutionTimeout === undefined
        ? {}
        : { executionTimeout: packetExecutionTimeout }),
    };
    // The process group is confirmed terminated, so the Command's TMPDIR goes
    // now (a process that escaped the group loses it too; that is the
    // wrapper's problem). Remove it before publishing, while the lease
    // heartbeat still runs, so no client sees a terminal Attempt with it.
    await removeAttemptTemporaryDirectory(stateRoot, launch.attemptId);
    clearInterval(controlTimer);
    clearInterval(heartbeatTimer);
    await Promise.all([heartbeatWork, controlWork]);
    await publishTerminalAttemptPacket(launch.terminalPacketPath, packet);
    await Promise.all([
      unlink(supervisorPath).catch(() => undefined),
      unlink(controlPath).catch(() => undefined),
      unlink(acknowledgementPath).catch(() => undefined),
      unlink(cancellationPath).catch(() => undefined),
      unlink(cancellationAcknowledgementPath).catch(() => undefined),
      unlink(executionTimeoutPath).catch(() => undefined),
      unlink(executionTimeoutAcknowledgementPath).catch(() => undefined),
    ]);
  } finally {
    clearInterval(cancellationTimer);
    clearInterval(executionTimeoutTimer);
    clearInterval(controlTimer);
    clearInterval(heartbeatTimer);
  }
}

void main().catch(() => {
  process.exitCode = 70;
});
