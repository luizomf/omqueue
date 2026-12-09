#!/usr/bin/env node

import { spawn } from "node:child_process";
import { isAbsolute } from "node:path";
import { pathToFileURL } from "node:url";

export const QUICK_RUN_PACKAGE_MARKER = "omqueue:managed-quick-run:v1";

export interface QuickRunTriggerInput {
  readonly executable: string;
  readonly argv: readonly string[];
  readonly cwd: string;
  readonly stdin?: string;
}

const CANONICAL_ENVIRONMENT_FIELDS = [
  "HOME",
  "USER",
  "LOGNAME",
  "PATH",
  "OMQUEUE_JOB_ID",
  "OMQUEUE_ATTEMPT_ID",
  "OMQUEUE_DEFINITION_ID",
  "OMQUEUE_DEFINITION_REVISION",
  "OMQUEUE_RESULT_PATH",
  "OMQUEUE_TEMP_DIR",
  "TMPDIR",
  "TMP",
  "TEMP",
] as const;

function invalid(reason: string): Error {
  return new Error(`Quick Run Trigger input is invalid: ${reason}`);
}

export function parseQuickRunTriggerInput(
  value: unknown,
): QuickRunTriggerInput {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw invalid("expected one object");
  }
  const record = value as Readonly<Record<string, unknown>>;
  const allowed = new Set(["executable", "argv", "cwd", "stdin"]);
  const unknown = Object.keys(record).find((field) => !allowed.has(field));
  if (unknown !== undefined) throw invalid(`unsupported field '${unknown}'`);
  if (
    typeof record.executable !== "string" ||
    record.executable.length === 0 ||
    record.executable.includes("\0")
  ) {
    throw invalid("'executable' must be a non-empty string without null bytes");
  }
  if (!Array.isArray(record.argv)) throw invalid("'argv' must be an array");
  for (const [index, argument] of record.argv.entries()) {
    if (typeof argument !== "string" || argument.includes("\0")) {
      throw invalid(`'argv/${index}' must be a string without null bytes`);
    }
  }
  if (
    typeof record.cwd !== "string" ||
    !isAbsolute(record.cwd) ||
    record.cwd.includes("\0")
  ) {
    throw invalid("'cwd' must be an absolute path without null bytes");
  }
  if (record.stdin !== undefined && typeof record.stdin !== "string") {
    throw invalid("'stdin' must be a UTF-8 string when present");
  }
  return {
    executable: record.executable,
    argv: record.argv as readonly string[],
    cwd: record.cwd,
    ...(record.stdin === undefined ? {} : { stdin: record.stdin as string }),
  };
}

export function quickRunCommandEnvironment(
  source: NodeJS.ProcessEnv,
): Readonly<Record<string, string>> {
  const environment: Record<string, string> = {};
  for (const field of CANONICAL_ENVIRONMENT_FIELDS) {
    const value = source[field];
    if (value === undefined) {
      throw new Error(
        `Quick Run canonical Command environment is missing '${field}'.`,
      );
    }
    environment[field] = value;
  }
  return environment;
}

export async function runQuickRunLauncher(
  input: QuickRunTriggerInput,
  environment: NodeJS.ProcessEnv = process.env,
): Promise<number> {
  const child = spawn(input.executable, input.argv, {
    cwd: input.cwd,
    env: quickRunCommandEnvironment(environment),
    stdio: ["pipe", "inherit", "inherit"],
  });
  return new Promise<number>((resolve, reject) => {
    // A Command may exit or close stdin without reading its input; that is
    // its choice, and its exit status stays the outcome. Other stdin
    // failures remain launcher errors.
    child.stdin.on("error", (error: NodeJS.ErrnoException) => {
      if (error.code !== "EPIPE") reject(error);
    });
    child.stdin.end(input.stdin ?? "", "utf8");
    child.once("error", reject);
    child.once("exit", (code, signal) => {
      if (signal !== null) {
        process.kill(process.pid, signal);
        return;
      }
      resolve(code ?? 1);
    });
  });
}

async function main(): Promise<number> {
  if (
    process.argv.length !== 3 ||
    process.argv[2] !== QUICK_RUN_PACKAGE_MARKER
  ) {
    throw new Error("Quick Run launcher requires its reserved package marker.");
  }
  const chunks: Buffer[] = [];
  for await (const chunk of process.stdin) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const value = JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown;
  return runQuickRunLauncher(parseQuickRunTriggerInput(value));
}

if (
  process.argv[1] !== undefined &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  try {
    process.exitCode = await main();
  } catch (error) {
    process.stderr.write(
      `${error instanceof Error ? error.message : "Quick Run launcher failed."}\n`,
    );
    process.exitCode = 1;
  }
}
