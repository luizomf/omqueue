import { readFile } from "node:fs/promises";
import {
  applyHostConfiguration,
  parseHostConfiguration,
  type ApplyResult,
  type HostConfiguration,
} from "./host-config.js";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";

interface CliIo {
  readonly stdout: { write(chunk: string): unknown };
  readonly stderr: { write(chunk: string): unknown };
}

export interface CliContext {
  readonly env: NodeJS.ProcessEnv;
  readonly io: CliIo;
  readonly readDocument: (path: string) => Promise<Uint8Array>;
  readonly validate: (input: Uint8Array) => HostConfiguration;
  readonly apply: (
    input: Uint8Array,
    env: NodeJS.ProcessEnv,
  ) => Promise<ApplyResult>;
}

const defaultContext: CliContext = {
  env: process.env,
  io: { stdout: process.stdout, stderr: process.stderr },
  readDocument: readFile,
  validate: parseHostConfiguration,
  apply: applyHostConfiguration,
};

function usageDiagnostic(): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "CLI_USAGE_INVALID",
    message: "Invalid OMQueue command.",
    evidence: {
      usage: "omqueue config <validate|apply> <document.json> [--json]",
    },
    nextAction:
      "Run 'omqueue config validate <document.json>' or 'omqueue config apply <document.json>'.",
  });
}

function renderJson(
  io: CliIo,
  value: Readonly<Record<string, unknown>>,
  error = false,
): void {
  const stream = error ? io.stderr : io.stdout;
  stream.write(`${JSON.stringify(value)}\n`);
}

function renderDiagnostic(
  io: CliIo,
  diagnostic: QueueDiagnostic,
  json: boolean,
): void {
  if (json) {
    renderJson(io, { ok: false, error: diagnostic }, true);
    return;
  }
  io.stderr.write(`${diagnostic.code}: ${diagnostic.message}\n`);
  if (Object.keys(diagnostic.evidence).length > 0) {
    io.stderr.write(`Evidence: ${JSON.stringify(diagnostic.evidence)}\n`);
  }
  io.stderr.write(`Next action: ${diagnostic.nextAction}\n`);
}

async function readInput(
  path: string,
  context: CliContext,
): Promise<Uint8Array> {
  try {
    return await context.readDocument(path);
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "HOST_CONFIG_READ_FAILED",
        message: "Host configuration document could not be read.",
        evidence: { path },
        nextAction: `Make ${JSON.stringify(path)} readable, then rerun the command.`,
      },
      { cause: error },
    );
  }
}

export async function runCli(
  argv: readonly string[],
  context: CliContext = defaultContext,
): Promise<number> {
  const json = argv.includes("--json");
  const positional = argv.filter((argument) => argument !== "--json");

  try {
    if (
      positional.length !== 3 ||
      positional[0] !== "config" ||
      (positional[1] !== "validate" && positional[1] !== "apply")
    ) {
      throw usageDiagnostic();
    }

    const operation = positional[1];
    const documentPath = positional[2];
    if (!documentPath) throw usageDiagnostic();
    const input = await readInput(documentPath, context);

    if (operation === "validate") {
      const configuration = context.validate(input);
      if (json) {
        renderJson(context.io, {
          ok: true,
          operation: "validate",
          configVersion: configuration.configVersion,
        });
      } else {
        context.io.stdout.write(
          `Host configuration is valid (version ${configuration.configVersion}).\n`,
        );
      }
      return 0;
    }

    const result = await context.apply(input, context.env);
    if (json) {
      renderJson(context.io, {
        ok: true,
        operation: "apply",
        changed: result.changed,
        configVersion: result.configuration.configVersion,
        configFile: result.roots.configFile,
        stateRoot: result.roots.stateRoot,
        runtimeRoot: result.roots.runtimeRoot,
        runtimeSource: result.roots.runtimeSource,
        nextAction: result.changed
          ? "Restart the installed daemon explicitly before expecting it to load this disk configuration."
          : "No action is required; disk configuration was already identical.",
      });
    } else {
      context.io.stdout.write(
        result.changed
          ? `Host configuration version ${result.configuration.configVersion} written to ${result.roots.configFile}.\n`
          : `Host configuration version ${result.configuration.configVersion} at ${result.roots.configFile} is unchanged.\n`,
      );
      context.io.stdout.write(`State root: ${result.roots.stateRoot}\n`);
      context.io.stdout.write(
        `Runtime root: ${result.roots.runtimeRoot} (${result.roots.runtimeSource})\n`,
      );
      context.io.stdout.write(
        result.changed
          ? "Next action: Restart the installed daemon explicitly before expecting it to load this disk configuration.\n"
          : "Next action: No action is required; disk configuration was already identical.\n",
      );
    }
    return 0;
  } catch (error) {
    const diagnostic = isQueueDiagnosticError(error)
      ? error.diagnostic
      : {
          code: "OMQUEUE_INTERNAL_ERROR",
          message: "OMQueue encountered an unexpected error.",
          evidence: {},
          nextAction: "Inspect the command invocation and retry.",
        };
    renderDiagnostic(context.io, diagnostic, json);
    return isQueueDiagnosticError(error) ? 2 : 1;
  }
}
