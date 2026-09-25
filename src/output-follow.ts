import { QueueDiagnosticError } from "./diagnostic.js";
import { requestQueueJobInspect, requestQueueOutputRead } from "./protocol.js";
import {
  encodeLosslessOutput,
  type LosslessOutputPayload,
  type OutputReadResult,
} from "./output.js";
import type { DurableAttempt, JobInspection } from "./trigger.js";

const OUTPUT_FOLLOW_POLL_MS = 25;

type OutputStream = "stdout" | "stderr";
export type OutputFollowMode = "human" | "compact" | "json" | "raw";

export interface OutputFollowWritable {
  write(chunk: string | Uint8Array): unknown;
  once?(event: "drain" | "close", listener: () => void): unknown;
  once?(event: "error", listener: (error: Error) => void): unknown;
  off?(event: "drain" | "close", listener: () => void): unknown;
  off?(event: "error", listener: (error: Error) => void): unknown;
}

export interface OutputFollowIo {
  readonly stdout: OutputFollowWritable;
  readonly stderr: OutputFollowWritable;
}

export interface OutputFollowOptions {
  readonly observeProcessSignals?: boolean;
}

export interface OutputFollowCompletion {
  readonly inspection: JobInspection;
  readonly attempts: readonly {
    readonly attemptId: string;
    readonly attemptNumber: number;
    readonly state: DurableAttempt["state"];
    readonly outcomeCode?: string;
    readonly streams: Readonly<
      Record<
        OutputStream,
        {
          readonly artifactId: string;
          readonly cursor: number;
          readonly terminalTotal: number;
        }
      >
    >;
  }[];
}

export class OutputFollowIncompleteError extends QueueDiagnosticError {
  readonly completion: OutputFollowCompletion;

  constructor(
    diagnostic: ConstructorParameters<typeof QueueDiagnosticError>[0],
    completion: OutputFollowCompletion,
  ) {
    super(diagnostic);
    this.name = "OutputFollowIncompleteError";
    this.completion = completion;
  }
}

interface FollowedAttempt {
  attempt: DurableAttempt;
  readonly cursors: Record<OutputStream, number>;
}

interface OutputFollowChunk {
  readonly jobId: string;
  readonly attemptId: string;
  readonly attemptNumber: number;
  readonly artifactId: string;
  readonly stream: OutputStream;
  readonly startByte: number;
  readonly endByte: number;
  readonly endpoint: number;
  readonly payload: LosslessOutputPayload;
}

interface TerminalObservation {
  readonly inspection: JobInspection;
  readonly incompleteAttempt?: DurableAttempt;
}

function terminalSafeJson(value: unknown): string {
  return JSON.stringify(value).replace(
    /[\u007f-\u009f\u2028-\u202e\u2066-\u2069]/gu,
    (character) =>
      `\\u${character.charCodeAt(0).toString(16).padStart(4, "0")}`,
  );
}

function payloadBytes(payload: LosslessOutputPayload): Buffer {
  return payload.encoding === "utf8"
    ? Buffer.from(payload.text, "utf8")
    : Buffer.from(payload.base64, "base64");
}

function isBrokenPipe(error: Error): boolean {
  return "code" in error && error.code === "EPIPE";
}

async function writeWithBackpressure(
  sink: OutputFollowWritable,
  chunk: string | Uint8Array,
  stopSignal: AbortSignal,
): Promise<boolean> {
  let accepted: unknown;
  try {
    accepted = sink.write(chunk);
  } catch (error) {
    if (error instanceof Error && isBrokenPipe(error)) return false;
    throw error;
  }
  if (accepted !== false) return true;
  if (sink.once === undefined) {
    if (!stopSignal.aborted) {
      await new Promise<void>((resolve) =>
        stopSignal.addEventListener("abort", () => resolve(), { once: true }),
      );
    }
    return false;
  }

  return await new Promise<boolean>((resolve, reject) => {
    let settled = false;
    const onDrain = (): void => settle(() => resolve(true));
    const onClose = (): void => settle(() => resolve(false));
    const onError = (error: Error): void =>
      settle(() => (isBrokenPipe(error) ? resolve(false) : reject(error)));
    const onStop = (): void => settle(() => resolve(false));
    const cleanUp = (): void => {
      sink.off?.("drain", onDrain);
      sink.off?.("close", onClose);
      sink.off?.("error", onError);
      stopSignal.removeEventListener("abort", onStop);
    };
    const settle = (complete: () => void): void => {
      if (settled) return;
      settled = true;
      cleanUp();
      complete();
    };

    sink.once?.("drain", onDrain);
    sink.once?.("close", onClose);
    sink.once?.("error", onError);
    stopSignal.addEventListener("abort", onStop, { once: true });
    if (stopSignal.aborted) onStop();
  });
}

async function waitForNextPoll(stopSignal: AbortSignal): Promise<void> {
  if (stopSignal.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      stopSignal.removeEventListener("abort", onStop);
      resolve();
    }, OUTPUT_FOLLOW_POLL_MS);
    const onStop = (): void => {
      clearTimeout(timer);
      resolve();
    };
    stopSignal.addEventListener("abort", onStop, { once: true });
  });
}

function malformedFollowResponse(
  jobId: string,
  attempt: DurableAttempt,
  artifactId: string,
  stream: OutputStream,
  requestedCursor: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "PROTOCOL_RESPONSE_MALFORMED",
    message: "Queue daemon returned inconsistent Output-follow evidence.",
    evidence: {
      jobId,
      attemptId: attempt.attemptId,
      attemptNumber: attempt.attemptNumber,
      artifactId,
      stream,
      requestedCursor,
    },
    nextAction:
      "Restart the Queue daemon, inspect the Job, then start a new Output follow invocation.",
  });
}

function streamArtifact(
  attempt: DurableAttempt,
  stream: OutputStream,
): DurableAttempt["output"][OutputStream] {
  return attempt.output[stream];
}

function unknownTerminalEndpoint(
  attempt: DurableAttempt,
  stream: OutputStream,
): number | undefined {
  const output = attempt.lateEvidence?.output?.[stream];
  if (
    output === undefined ||
    output.artifactId !== streamArtifact(attempt, stream).artifactId
  ) {
    return undefined;
  }
  return output.totalBytes;
}

function highestAttempt(
  attempts: readonly DurableAttempt[],
): DurableAttempt | undefined {
  return attempts.reduce<DurableAttempt | undefined>(
    (highest, attempt) =>
      highest === undefined || attempt.attemptNumber > highest.attemptNumber
        ? attempt
        : highest,
    undefined,
  );
}

function terminalObservation(
  inspection: JobInspection,
): TerminalObservation | undefined {
  const state = inspection.job.state;
  if (
    state !== "succeeded" &&
    state !== "failed" &&
    state !== "cancelled" &&
    state !== "unknown"
  ) {
    return undefined;
  }
  if (state !== "unknown") return { inspection };

  const latestAttempt = highestAttempt(inspection.attempts);
  if (
    latestAttempt !== undefined &&
    latestAttempt.state === "unknown" &&
    (unknownTerminalEndpoint(latestAttempt, "stdout") === undefined ||
      unknownTerminalEndpoint(latestAttempt, "stderr") === undefined)
  ) {
    return { inspection, incompleteAttempt: latestAttempt };
  }
  return { inspection };
}

function trackedEndpoint(
  followed: FollowedAttempt,
  stream: OutputStream,
  terminal: TerminalObservation | undefined,
): { readonly endpoint: number; readonly frozen: boolean } {
  const attempt = followed.attempt;
  if (
    terminal?.inspection.job.state === "unknown" &&
    attempt.state === "unknown"
  ) {
    const proven = unknownTerminalEndpoint(attempt, stream);
    return {
      endpoint: proven ?? streamArtifact(attempt, stream).totalBytes,
      frozen: true,
    };
  }
  return {
    endpoint: streamArtifact(attempt, stream).totalBytes,
    frozen: attempt.state !== "running",
  };
}

function incorporateAttempts(
  inspection: JobInspection,
  attempts: Map<number, FollowedAttempt>,
  firstAttemptNumber: number | undefined,
): number | undefined {
  const visible = [...inspection.attempts].sort(
    (left, right) => left.attemptNumber - right.attemptNumber,
  );
  let first = firstAttemptNumber;
  if (first === undefined && visible.length > 0) {
    first = visible[0]?.attemptNumber;
  }
  if (first === undefined) return undefined;

  for (const attempt of visible) {
    if (attempt.attemptNumber < first) continue;
    const existing = attempts.get(attempt.attemptNumber);
    if (existing === undefined) {
      attempts.set(attempt.attemptNumber, {
        attempt,
        cursors: { stdout: 0, stderr: 0 },
      });
      continue;
    }
    if (
      existing.attempt.attemptId !== attempt.attemptId ||
      existing.attempt.output.stdout.artifactId !==
        attempt.output.stdout.artifactId ||
      existing.attempt.output.stderr.artifactId !==
        attempt.output.stderr.artifactId
    ) {
      throw malformedFollowResponse(
        inspection.job.jobId,
        attempt,
        attempt.output.stdout.artifactId,
        "stdout",
        existing.cursors.stdout,
      );
    }
    existing.attempt = attempt;
  }
  return first;
}

function nextUndrainedAttempt(
  attempts: ReadonlyMap<number, FollowedAttempt>,
  terminal: TerminalObservation | undefined,
): FollowedAttempt | undefined {
  for (const followed of [...attempts.values()].sort(
    (left, right) => left.attempt.attemptNumber - right.attempt.attemptNumber,
  )) {
    const stdout = trackedEndpoint(followed, "stdout", terminal);
    const stderr = trackedEndpoint(followed, "stderr", terminal);
    if (
      followed.cursors.stdout < stdout.endpoint ||
      followed.cursors.stderr < stderr.endpoint ||
      followed.attempt.state === "running"
    ) {
      return followed;
    }
  }
  return undefined;
}

async function emitChunk(
  io: OutputFollowIo,
  mode: OutputFollowMode,
  chunk: OutputFollowChunk,
  bytes: Uint8Array,
  stopSignal: AbortSignal,
): Promise<boolean> {
  if (mode === "raw") {
    return await writeWithBackpressure(io[chunk.stream], bytes, stopSignal);
  }
  const output =
    mode === "json"
      ? `${terminalSafeJson({ ok: true, operation: "output follow", output: chunk })}\n`
      : mode === "compact"
        ? `Attempt ${chunk.attemptNumber} ${chunk.stream} [${chunk.startByte}..${chunk.endByte}]: ${terminalSafeJson(chunk.payload)}\n`
        : `Output follow: job=${chunk.jobId} attempt=${chunk.attemptNumber} attemptId=${chunk.attemptId} artifact=${chunk.artifactId} stream=${chunk.stream} bytes=${chunk.startByte}..${chunk.endByte} endpoint=${chunk.endpoint} payload=${terminalSafeJson(chunk.payload)}\n`;
  return await writeWithBackpressure(io.stdout, output, stopSignal);
}

async function readAndEmitStream(
  env: NodeJS.ProcessEnv,
  io: OutputFollowIo,
  mode: OutputFollowMode,
  jobId: string,
  followed: FollowedAttempt,
  stream: OutputStream,
  endpoint: number,
  frozen: boolean,
  stopSignal: AbortSignal,
): Promise<boolean> {
  const attempt = followed.attempt;
  const artifactId = streamArtifact(attempt, stream).artifactId;
  const requestedCursor = followed.cursors[stream];
  const output: OutputReadResult = await requestQueueOutputRead(
    env,
    artifactId,
    requestedCursor,
  );
  if (
    output.artifactId !== artifactId ||
    output.startByte !== requestedCursor ||
    output.endByte <= requestedCursor ||
    output.totalBytes < endpoint
  ) {
    throw malformedFollowResponse(
      jobId,
      attempt,
      artifactId,
      stream,
      requestedCursor,
    );
  }

  const completeBytes = payloadBytes(output.payload);
  const endByte = frozen ? Math.min(output.endByte, endpoint) : output.endByte;
  const bytes = completeBytes.subarray(0, endByte - output.startByte);
  if (bytes.length === 0) {
    throw malformedFollowResponse(
      jobId,
      attempt,
      artifactId,
      stream,
      requestedCursor,
    );
  }
  const payload =
    endByte === output.endByte ? output.payload : encodeLosslessOutput(bytes);
  const accepted = await emitChunk(
    io,
    mode,
    {
      jobId,
      attemptId: attempt.attemptId,
      attemptNumber: attempt.attemptNumber,
      artifactId,
      stream,
      startByte: output.startByte,
      endByte,
      endpoint: frozen ? endpoint : output.totalBytes,
      payload,
    },
    bytes,
    stopSignal,
  );
  if (accepted) followed.cursors[stream] = endByte;
  return accepted;
}

function completedObservation(
  terminal: TerminalObservation,
  attempts: ReadonlyMap<number, FollowedAttempt>,
): OutputFollowCompletion {
  return {
    inspection: terminal.inspection,
    attempts: [...attempts.values()]
      .sort(
        (left, right) =>
          left.attempt.attemptNumber - right.attempt.attemptNumber,
      )
      .map((followed) => ({
        attemptId: followed.attempt.attemptId,
        attemptNumber: followed.attempt.attemptNumber,
        state: followed.attempt.state,
        ...(followed.attempt.outcome === undefined
          ? {}
          : { outcomeCode: followed.attempt.outcome.code }),
        streams: {
          stdout: {
            artifactId: followed.attempt.output.stdout.artifactId,
            cursor: followed.cursors.stdout,
            terminalTotal: trackedEndpoint(followed, "stdout", terminal)
              .endpoint,
          },
          stderr: {
            artifactId: followed.attempt.output.stderr.artifactId,
            cursor: followed.cursors.stderr,
            terminalTotal: trackedEndpoint(followed, "stderr", terminal)
              .endpoint,
          },
        },
      })),
  };
}

function incompleteDiagnostic(
  jobId: string,
  attempt: DurableAttempt,
  completion: OutputFollowCompletion,
): OutputFollowIncompleteError {
  return new OutputFollowIncompleteError(
    {
      code: "OUTPUT_FOLLOW_INCOMPLETE",
      message: "Job Output cannot be proven complete.",
      evidence: {
        jobId,
        state: "unknown",
        attemptId: attempt.attemptId,
        attemptNumber: attempt.attemptNumber,
        stdoutBytes: attempt.output.stdout.totalBytes,
        stderrBytes: attempt.output.stderr.totalBytes,
      },
      nextAction: `Inspect Job ${jobId} for late terminal evidence, then start a new 'omqueue output follow ${jobId}' invocation to observe the current evidence.`,
    },
    completion,
  );
}

export async function followJobOutput(
  env: NodeJS.ProcessEnv,
  io: OutputFollowIo,
  jobId: string,
  mode: OutputFollowMode,
  options: OutputFollowOptions = {},
): Promise<OutputFollowCompletion | undefined> {
  const stopController = new AbortController();
  const stop = (): void => stopController.abort();
  const observedSinks = mode === "raw" ? [io.stdout, io.stderr] : [io.stdout];
  let sinkFailure: Error | undefined;
  const onSinkError = (error: Error): void => {
    if (!isBrokenPipe(error)) sinkFailure = error;
    stop();
  };
  for (const sink of observedSinks) {
    sink.once?.("close", stop);
    sink.once?.("error", onSinkError);
  }
  const observeProcessSignals = options.observeProcessSignals !== false;
  if (observeProcessSignals) {
    process.once("SIGINT", stop);
    process.once("SIGTERM", stop);
  }

  try {
    let inspection = await requestQueueJobInspect(env, jobId);
    const initiallyVisible = highestAttempt(inspection.attempts);
    let firstAttemptNumber = initiallyVisible?.attemptNumber;
    const attempts = new Map<number, FollowedAttempt>();
    firstAttemptNumber = incorporateAttempts(
      inspection,
      attempts,
      firstAttemptNumber,
    );
    let terminal = terminalObservation(inspection);

    for (;;) {
      if (stopController.signal.aborted) {
        if (sinkFailure !== undefined) throw sinkFailure;
        return;
      }

      let progressed = false;
      const followed = nextUndrainedAttempt(attempts, terminal);
      if (followed !== undefined) {
        for (const stream of ["stdout", "stderr"] as const) {
          const { endpoint, frozen } = trackedEndpoint(
            followed,
            stream,
            terminal,
          );
          if (followed.cursors[stream] >= endpoint) continue;
          if (
            !(await readAndEmitStream(
              env,
              io,
              mode,
              jobId,
              followed,
              stream,
              endpoint,
              frozen,
              stopController.signal,
            ))
          ) {
            if (sinkFailure !== undefined) throw sinkFailure;
            return;
          }
          progressed = true;
        }
      }

      if (terminal !== undefined) {
        if (nextUndrainedAttempt(attempts, terminal) === undefined) {
          const completion = completedObservation(terminal, attempts);
          if (terminal.incompleteAttempt !== undefined) {
            throw incompleteDiagnostic(
              jobId,
              terminal.incompleteAttempt,
              completion,
            );
          }
          return completion;
        }
        continue;
      }

      inspection = await requestQueueJobInspect(env, jobId);
      firstAttemptNumber = incorporateAttempts(
        inspection,
        attempts,
        firstAttemptNumber,
      );
      terminal = terminalObservation(inspection);
      if (!progressed && terminal === undefined) {
        await waitForNextPoll(stopController.signal);
      }
    }
  } finally {
    if (observeProcessSignals) {
      process.off("SIGINT", stop);
      process.off("SIGTERM", stop);
    }
    for (const sink of observedSinks) {
      sink.off?.("close", stop);
      sink.off?.("error", onSinkError);
    }
  }
}
