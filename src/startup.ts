import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  chmod,
  lstat,
  mkdir,
  open,
  readFile,
  rename,
  unlink,
} from "node:fs/promises";
import { userInfo } from "node:os";
import { performance } from "node:perf_hooks";
import { isAbsolute, join, resolve } from "node:path";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import {
  requestQueueStatus,
  requestStartupRemovalCancel,
  requestStartupRemovalPreflight,
  requestStartupStopCancel,
  requestStartupStopPreflight,
  type QueueStatus,
  type StartupRemovalBlockers,
} from "./protocol.js";

export const LAUNCHD_LABEL = "com.omqueue.daemon";
export const LAUNCHD_MANIFEST_NAME = `${LAUNCHD_LABEL}.plist`;
export const SYSTEMD_UNIT_NAME = "omqueue.service";
const STARTUP_READINESS_TIMEOUT_MS = 60_000;
const STARTUP_READINESS_POLL_MS = 100;
const STARTUP_STOP_TIMEOUT_MS = 5_000;
const STARTUP_STOP_POLL_MS = 100;
const PLATFORM_CONTROL_TIMEOUT_MS = 5_000;
// launchctl bootout can return before launchd finishes unloading the service;
// a bootstrap in that window fails with exit 5 and leaves the Queue stopped.
const LAUNCHD_BOOTOUT_SETTLE_MS = 10_000;
const LAUNCHD_BOOTOUT_POLL_MS = 100;
const PLATFORM_CONTROL_OUTPUT_BYTES = 8 * 1024;
const DIAGNOSTIC_OUTPUT_BYTES = 2 * 1024;
const FIXED_PATH =
  "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";

export interface PlatformServiceState {
  readonly loaded: boolean;
  readonly enabled?: boolean;
  readonly reloadNeeded?: boolean;
  readonly state: string;
  readonly pid?: number;
  readonly lastExitCode?: number;
}

interface BasePlatformStartupService {
  readonly platform: "launchd" | "systemd";
  readonly label: string;
  readonly target: string;
  inspect(): Promise<PlatformServiceState>;
}

export interface LaunchdStartupService extends BasePlatformStartupService {
  readonly platform: "launchd";
  bootstrap(manifestPath: string): Promise<void>;
  bootout(): Promise<void>;
  kickstart(): Promise<void>;
}

export interface SystemdStartupService extends BasePlatformStartupService {
  readonly platform: "systemd";
  reload(): Promise<void>;
  enableStart(): Promise<void>;
  restart(): Promise<void>;
  disableStop(): Promise<void>;
}

export type PlatformStartupService =
  LaunchdStartupService | SystemdStartupService;

interface StartupQueueStatus {
  readonly queue: QueueStatus["queue"];
  readonly daemon: QueueStatus["daemon"];
}

export interface StartupStartResult {
  readonly platform: "launchd" | "systemd";
  readonly label: string;
  readonly target: string;
  readonly manifestPath: string;
  readonly manifestChanged: boolean;
  readonly service: {
    readonly state: "running";
    readonly pid: number;
  };
  readonly queue: {
    readonly state: "ready";
    readonly ownerId: string;
    readonly pid: number;
    readonly startedAt: string;
    readonly processStartEvidence: string;
  };
}

export interface StartupIntegrationObservation {
  readonly platform: "launchd" | "systemd";
  readonly label: string;
  readonly target: string;
  readonly manifestPath: string;
  readonly installed: boolean;
  readonly manifestMatchesExpected: boolean | null;
  readonly expectedSha256: string;
  readonly observedSha256: string | null;
  readonly manifestDiagnostic: QueueDiagnostic | null;
  readonly service: PlatformServiceState | null;
  readonly serviceDiagnostic: QueueDiagnostic | null;
}

export interface StartupStatusResult {
  readonly observedAt: string;
  readonly adapter: {
    readonly platform: "launchd" | "systemd";
    readonly label: string;
    readonly target: string;
    readonly manifestPath: string;
  };
  readonly installation: {
    readonly state:
      "not_installed" | "installed" | "manifest_drift" | "observation_failed";
    readonly expectedSha256: string;
    readonly observedSha256: string | null;
    readonly diagnostic: QueueDiagnostic | null;
    readonly nextAction: string;
  };
  readonly platformService: {
    readonly state: "stopped" | "running" | "observation_failed";
    readonly evidence: PlatformServiceState | null;
    readonly diagnostic: QueueDiagnostic | null;
    readonly nextAction: string;
  };
  readonly queue: {
    readonly state: "available" | "unavailable";
    readonly queueState: "ready" | "recovering" | null;
    readonly ownerId: string | null;
    readonly pid: number | null;
    readonly startedAt: string | null;
    readonly processStartEvidence: string | null;
    readonly diagnostic: QueueDiagnostic | null;
    readonly nextAction: string;
  };
  readonly ownership: {
    readonly state: "service" | "foreground" | "mismatch" | "unavailable";
    readonly servicePid: number | null;
    readonly queuePid: number | null;
    readonly diagnostic: QueueDiagnostic | null;
    readonly nextAction: string;
  };
}

export interface StartupStartOptions {
  readonly env: NodeJS.ProcessEnv;
  /** Narrow deterministic seam for atomic-manifest replacement failures. */
  readonly manifestFileOperations?: {
    readonly rename: (oldPath: string, newPath: string) => Promise<void>;
  };
  readonly platform?: string;
  readonly service?: PlatformStartupService;
  readonly command?: {
    readonly executable: string;
    readonly arguments: readonly string[];
  };
  readonly installationUser?: {
    readonly uid: number;
    readonly username: string;
  };
  readonly status?: (env: NodeJS.ProcessEnv) => Promise<StartupQueueStatus>;
  readonly readinessTimeoutMs?: number;
  readonly readinessPollMs?: number;
  readonly monotonicNow?: () => number;
  readonly sleep?: (milliseconds: number) => Promise<void>;
}

interface ManifestConvergence {
  readonly path: string;
  readonly changed: boolean;
}

interface PlatformControlResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

export type LaunchctlRunner = (
  arguments_: readonly string[],
  environment: Readonly<Record<string, string>>,
) => Promise<PlatformControlResult>;

export interface LaunchdUserServiceOptions {
  readonly launchctl?: LaunchctlRunner;
  readonly bootoutSettleMs?: number;
  readonly bootoutPollMs?: number;
}

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

function xmlText(value: string): string {
  for (const character of value) {
    const codePoint = character.codePointAt(0) as number;
    const valid =
      codePoint === 0x09 ||
      codePoint === 0x0a ||
      codePoint === 0x0d ||
      (codePoint >= 0x20 && codePoint <= 0xd7ff) ||
      (codePoint >= 0xe000 && codePoint <= 0xfffd) ||
      (codePoint >= 0x10000 && codePoint <= 0x10ffff);
    if (!valid) {
      throw new QueueDiagnosticError({
        code: "STARTUP_MANIFEST_INVALID",
        message:
          "Startup adapter value cannot be represented in a launchd manifest.",
        evidence: { reason: "value contains a character excluded by XML 1.0" },
        nextAction:
          "Use installation and executable paths representable in XML 1.0, then retry 'omqueue startup start'.",
      });
    }
  }
  return value
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&apos;");
}

function startupEnvironment(
  env: NodeJS.ProcessEnv,
  username: string,
): Readonly<Record<string, string>> {
  const home = env.HOME;
  if (!home || !isAbsolute(home)) {
    throw new QueueDiagnosticError({
      code: "XDG_HOME_INVALID",
      message: "HOME must be an absolute path.",
      evidence: { home: home ?? "unset" },
      nextAction:
        "Set HOME to the installation user's absolute home path, then retry.",
    });
  }
  const fixed: Record<string, string> = {
    HOME: resolve(home),
    LOGNAME: username,
    PATH: FIXED_PATH,
    USER: username,
  };
  for (const name of [
    "XDG_CONFIG_HOME",
    "XDG_RUNTIME_DIR",
    "XDG_STATE_HOME",
  ] as const) {
    const value = env[name];
    if (value && isAbsolute(value)) fixed[name] = resolve(value);
  }
  return fixed;
}

export function generateLaunchdManifest(
  command: {
    readonly executable: string;
    readonly arguments: readonly string[];
  },
  environment: Readonly<Record<string, string>>,
): string {
  if (!isAbsolute(command.executable)) {
    throw new QueueDiagnosticError({
      code: "STARTUP_MANIFEST_INVALID",
      message: "Startup adapter executable must be an absolute path.",
      evidence: { executable: command.executable },
      nextAction:
        "Install OMQueue with an absolute Node.js executable path, then retry 'omqueue startup start'.",
    });
  }
  const argumentsXml = [command.executable, ...command.arguments]
    .map((argument) => `      <string>${xmlText(argument)}</string>`)
    .join("\n");
  const environmentXml = Object.keys(environment)
    .sort()
    .map(
      (name) =>
        `      <key>${xmlText(name)}</key>\n      <string>${xmlText(environment[name] ?? "")}</string>`,
    )
    .join("\n");
  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${LAUNCHD_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
${argumentsXml}
  </array>
  <key>EnvironmentVariables</key>
  <dict>
${environmentXml}
  </dict>
  <key>ProcessType</key>
  <string>Standard</string>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
</dict>
</plist>
`;
}

function systemdQuoted(value: string, expandEnvironment: boolean): string {
  if (!value.isWellFormed() || value.includes("\0")) {
    throw new QueueDiagnosticError({
      code: "STARTUP_MANIFEST_INVALID",
      message: "Startup adapter value is not well-formed Unicode.",
      evidence: {
        reason: value.includes("\0")
          ? "value contains a NUL character"
          : "value contains an unpaired UTF-16 surrogate",
      },
      nextAction:
        "Use well-formed installation and executable paths, then retry 'omqueue startup start'.",
    });
  }
  let escaped = '"';
  for (const character of value) {
    switch (character) {
      case "\\":
        escaped += "\\\\";
        break;
      case '"':
        escaped += '\\"';
        break;
      case "\n":
        escaped += "\\n";
        break;
      case "\r":
        escaped += "\\r";
        break;
      case "\t":
        escaped += "\\t";
        break;
      case "%":
        escaped += "%%";
        break;
      case "$":
        escaped += expandEnvironment ? "$$" : "$";
        break;
      default: {
        const codePoint = character.codePointAt(0) as number;
        if (codePoint < 0x20 || codePoint === 0x7f) {
          for (const byte of Buffer.from(character, "utf8")) {
            escaped += `\\x${byte.toString(16).padStart(2, "0")}`;
          }
        } else {
          escaped += character;
        }
      }
    }
  }
  return `${escaped}"`;
}

export function generateSystemdUnit(
  command: {
    readonly executable: string;
    readonly arguments: readonly string[];
  },
  environment: Readonly<Record<string, string>>,
): string {
  if (!isAbsolute(command.executable)) {
    throw new QueueDiagnosticError({
      code: "STARTUP_MANIFEST_INVALID",
      message: "Startup adapter executable must be an absolute path.",
      evidence: { executable: command.executable },
      nextAction:
        "Install OMQueue with an absolute Node.js executable path, then retry 'omqueue startup start'.",
    });
  }
  const execution = [command.executable, ...command.arguments]
    .map((argument) => systemdQuoted(argument, true))
    .join(" ");
  const environmentLines = Object.keys(environment)
    .sort()
    .map(
      (name) =>
        `Environment=${systemdQuoted(`${name}=${environment[name] ?? ""}`, false)}`,
    )
    .join("\n");
  return `[Unit]
Description=OMQueue user Queue daemon

[Service]
Type=simple
ExecStart=${execution}
${environmentLines}
KillMode=process
Restart=always

[Install]
WantedBy=default.target
`;
}

async function inspectManifest(
  path: string,
  adapter: "launchd" | "systemd",
): Promise<Buffer | undefined> {
  try {
    const stat = await lstat(path);
    const uid = process.getuid?.();
    if (
      uid === undefined ||
      !stat.isFile() ||
      stat.isSymbolicLink() ||
      stat.uid !== uid ||
      (stat.mode & 0o7777) !== 0o600
    ) {
      throw new QueueDiagnosticError({
        code: "STARTUP_MANIFEST_UNSAFE",
        message: `OMQueue ${adapter} manifest is not an owner-private regular file.`,
        evidence: {
          manifestPath: path,
          expectedUid: uid ?? "unavailable",
          actualUid: stat.uid,
          expectedMode: "0600",
          actualMode: (stat.mode & 0o7777).toString(8).padStart(4, "0"),
        },
        nextAction: `Move ${JSON.stringify(path)} aside for inspection, then retry 'omqueue startup start'.`,
      });
    }
    return await readFile(path);
  } catch (error) {
    if (isNodeError(error) && error.code === "ENOENT") return undefined;
    throw error;
  }
}

async function prepareManifestDirectory(
  path: string,
  adapter: "launchd" | "systemd",
): Promise<void> {
  try {
    await mkdir(path, { recursive: true, mode: 0o700 });
    const stat = await lstat(path);
    const uid = process.getuid?.();
    if (
      uid === undefined ||
      !stat.isDirectory() ||
      stat.isSymbolicLink() ||
      stat.uid !== uid
    ) {
      throw new QueueDiagnosticError({
        code: "STARTUP_MANIFEST_DIRECTORY_UNSAFE",
        message: `${adapter} user manifest directory is not owned safely.`,
        evidence: {
          directory: path,
          expectedUid: uid ?? "unavailable",
          actualUid: stat.uid,
        },
        nextAction: `Restore ${JSON.stringify(path)} as a real directory owned by the installation user, then retry 'omqueue startup start'.`,
      });
    }
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    throw new QueueDiagnosticError(
      {
        code: "STARTUP_MANIFEST_DIRECTORY_FAILED",
        message: `${adapter} user manifest directory could not be prepared.`,
        evidence: {
          directory: path,
          errorCode: isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN",
        },
        nextAction: `Make the installation user's ${adapter} manifest directory writable, then retry 'omqueue startup start'.`,
      },
      { cause: error },
    );
  }
}

async function convergeManifest(
  path: string,
  manifestName: string,
  adapter: "launchd" | "systemd",
  content: string,
  fileOperations: {
    readonly rename: (oldPath: string, newPath: string) => Promise<void>;
  } = { rename },
): Promise<ManifestConvergence> {
  const directory = resolve(path, "..");
  await prepareManifestDirectory(directory, adapter);
  const expected = Buffer.from(content, "utf8");
  const existing = await inspectManifest(path, adapter);
  if (existing?.equals(expected)) return { path, changed: false };

  const temporaryPath = join(directory, `.${manifestName}.${randomUUID()}.tmp`);
  let complete = false;
  let installed = false;
  try {
    const handle = await open(temporaryPath, "wx", 0o600);
    try {
      await handle.chmod(0o600);
      await handle.writeFile(expected);
      await handle.sync();
      complete = true;
    } finally {
      await handle.close();
    }
    await fileOperations.rename(temporaryPath, path);
    installed = true;
    await chmod(path, 0o600);
    await inspectManifest(path, adapter);
    return { path, changed: true };
  } catch (error) {
    if (!complete) await unlink(temporaryPath).catch(() => undefined);
    const inspectableGeneratedPath = installed
      ? path
      : complete
        ? temporaryPath
        : path;
    throw new QueueDiagnosticError(
      {
        code: "STARTUP_MANIFEST_REPLACE_FAILED",
        message: `${adapter} user manifest could not be replaced atomically.`,
        evidence: {
          manifestPath: path,
          inspectableGeneratedPath,
          priorManifestPreserved: !installed && existing !== undefined,
          errorCode: isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN",
        },
        nextAction:
          complete || installed
            ? `Inspect ${JSON.stringify(inspectableGeneratedPath)}, resolve the filesystem error, then retry 'omqueue startup start'.`
            : `Resolve the filesystem error for ${JSON.stringify(directory)}, then retry 'omqueue startup start'.`,
      },
      { cause: error },
    );
  }
}

function boundedOutput(value: string): string {
  const bytes = Buffer.from(value.trim(), "utf8");
  if (bytes.length <= DIAGNOSTIC_OUTPUT_BYTES) return bytes.toString("utf8");
  return `${bytes.subarray(0, DIAGNOSTIC_OUTPUT_BYTES).toString("utf8")}…`;
}

async function runPlatformControl(
  executable: string,
  arguments_: readonly string[],
  environment: Readonly<Record<string, string>>,
  controlName: "launchctl" | "systemctl",
): Promise<PlatformControlResult> {
  return await new Promise<PlatformControlResult>((resolveResult, reject) => {
    const child = spawn(executable, arguments_, {
      env: { ...environment, LC_ALL: "C", TZ: "UTC0" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let overflow = false;
    const capture = (
      chunks: Buffer[],
      chunk: Buffer,
      current: number,
    ): number => {
      const remaining = PLATFORM_CONTROL_OUTPUT_BYTES - current;
      if (remaining <= 0) {
        overflow = true;
        return current;
      }
      chunks.push(chunk.subarray(0, remaining));
      if (chunk.length > remaining) overflow = true;
      return current + Math.min(chunk.length, remaining);
    };
    child.stdout.on("data", (chunk: Buffer) => {
      stdoutBytes = capture(stdout, chunk, stdoutBytes);
    });
    child.stderr.on("data", (chunk: Buffer) => {
      stderrBytes = capture(stderr, chunk, stderrBytes);
    });
    const timer = setTimeout(
      () => child.kill("SIGKILL"),
      PLATFORM_CONTROL_TIMEOUT_MS,
    );
    child.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.once("close", (code, signal) => {
      clearTimeout(timer);
      if (signal !== null) {
        reject(new Error(`${controlName} terminated by ${signal}`));
        return;
      }
      const suffix = overflow ? "\n[output truncated]" : "";
      resolveResult({
        exitCode: code ?? 1,
        stdout: `${Buffer.concat(stdout).toString("utf8")}${suffix}`,
        stderr: `${Buffer.concat(stderr).toString("utf8")}${suffix}`,
      });
    });
  });
}

async function runLaunchctl(
  arguments_: readonly string[],
  environment: Readonly<Record<string, string>>,
): Promise<PlatformControlResult> {
  return await runPlatformControl(
    "/bin/launchctl",
    arguments_,
    environment,
    "launchctl",
  );
}

async function runSystemctl(
  arguments_: readonly string[],
  environment: Readonly<Record<string, string>>,
): Promise<PlatformControlResult> {
  return await runPlatformControl(
    "/usr/bin/systemctl",
    ["--user", ...arguments_],
    environment,
    "systemctl",
  );
}

function launchctlFailure(
  operation: string,
  target: string,
  result: PlatformControlResult,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "STARTUP_SERVICE_CONTROL_FAILED",
    message: `launchd could not ${operation} the OMQueue user service.`,
    evidence: {
      operation,
      target,
      exitCode: result.exitCode,
      output: boundedOutput(result.stderr || result.stdout) || "none",
    },
    nextAction: `Run '/bin/launchctl print ${target}' as the installation user, resolve the reported launchd error, then retry 'omqueue startup start'.`,
  });
}

export class LaunchdUserService implements LaunchdStartupService {
  readonly platform = "launchd" as const;
  readonly label = LAUNCHD_LABEL;
  readonly target: string;
  readonly #domain: string;
  readonly #environment: Readonly<Record<string, string>>;
  readonly #launchctl: LaunchctlRunner;
  readonly #bootoutSettleMs: number;
  readonly #bootoutPollMs: number;

  constructor(
    uid: number,
    environment: Readonly<Record<string, string>>,
    options: LaunchdUserServiceOptions = {},
  ) {
    this.#domain = `gui/${uid}`;
    this.target = `${this.#domain}/${this.label}`;
    this.#environment = environment;
    this.#launchctl = options.launchctl ?? runLaunchctl;
    this.#bootoutSettleMs =
      options.bootoutSettleMs ?? LAUNCHD_BOOTOUT_SETTLE_MS;
    this.#bootoutPollMs = options.bootoutPollMs ?? LAUNCHD_BOOTOUT_POLL_MS;
  }

  async inspect(): Promise<PlatformServiceState> {
    let result: PlatformControlResult;
    try {
      result = await this.#launchctl(["print", this.target], this.#environment);
    } catch (error) {
      throw new QueueDiagnosticError(
        {
          code: "STARTUP_SERVICE_INSPECTION_FAILED",
          message: "launchd user service could not be inspected.",
          evidence: { target: this.target },
          nextAction: `Run '/bin/launchctl print ${this.target}' as the installation user, resolve the launchd error, then retry 'omqueue startup start'.`,
        },
        { cause: error },
      );
    }
    const missingOutput = `${result.stdout}\n${result.stderr}`.toLowerCase();
    if (
      result.exitCode === 113 ||
      missingOutput.includes("could not find service") ||
      missingOutput.includes("service not found")
    ) {
      return { loaded: false, state: "not_loaded" };
    }
    if (result.exitCode !== 0) {
      throw launchctlFailure("inspect", this.target, result);
    }
    const state =
      /^\s*state = (\S+)\s*$/mu.exec(result.stdout)?.[1] ?? "unknown";
    const pidText = /^\s*pid = (\d+)\s*$/mu.exec(result.stdout)?.[1];
    const exitText = /^\s*last exit code = (-?\d+)\s*$/mu.exec(
      result.stdout,
    )?.[1];
    const pid = pidText === undefined ? undefined : Number(pidText);
    const lastExitCode = exitText === undefined ? undefined : Number(exitText);
    if (Number.isSafeInteger(pid) && (pid as number) > 0) {
      return Number.isSafeInteger(lastExitCode)
        ? {
            loaded: true,
            state,
            pid: pid as number,
            lastExitCode: lastExitCode as number,
          }
        : { loaded: true, state, pid: pid as number };
    }
    return Number.isSafeInteger(lastExitCode)
      ? { loaded: true, state, lastExitCode: lastExitCode as number }
      : { loaded: true, state };
  }

  async bootstrap(manifestPath: string): Promise<void> {
    const result = await this.#launchctl(
      ["bootstrap", this.#domain, manifestPath],
      this.#environment,
    );
    if (result.exitCode !== 0) {
      throw launchctlFailure("bootstrap", this.target, result);
    }
  }

  async bootout(): Promise<void> {
    const result = await this.#launchctl(
      ["bootout", this.target],
      this.#environment,
    );
    if (result.exitCode !== 0) {
      throw launchctlFailure("boot out", this.target, result);
    }
    const deadline = performance.now() + this.#bootoutSettleMs;
    while ((await this.inspect()).loaded) {
      if (performance.now() >= deadline) {
        throw new QueueDiagnosticError({
          code: "STARTUP_SERVICE_CONTROL_FAILED",
          message:
            "launchd still lists the OMQueue user service after boot out.",
          evidence: {
            operation: "boot out",
            target: this.target,
            settleMs: this.#bootoutSettleMs,
          },
          nextAction: `Wait until '/bin/launchctl print ${this.target}' no longer finds the service, then run 'omqueue startup start'.`,
        });
      }
      await new Promise((resolve) => setTimeout(resolve, this.#bootoutPollMs));
    }
  }

  async kickstart(): Promise<void> {
    const result = await this.#launchctl(
      ["kickstart", this.target],
      this.#environment,
    );
    if (result.exitCode !== 0) {
      throw launchctlFailure("kick-start", this.target, result);
    }
  }
}

function systemctlNextAction(
  target: string,
  retryOperation: "start" | "restart" | "stop" | "remove" = "start",
): string {
  return `Run '/usr/bin/systemctl --user status ${target} --no-pager' as the installation user, resolve the reported systemd error, then retry 'omqueue startup ${retryOperation}'.`;
}

function systemctlFailure(
  operation: string,
  target: string,
  result: PlatformControlResult,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "STARTUP_SERVICE_CONTROL_FAILED",
    message: `systemd could not ${operation} the OMQueue user service.`,
    evidence: {
      operation,
      unit: SYSTEMD_UNIT_NAME,
      target,
      exitCode: result.exitCode,
      output: boundedOutput(result.stderr || result.stdout) || "none",
    },
    nextAction: systemctlNextAction(target),
  });
}

class SystemdUserService implements SystemdStartupService {
  readonly platform = "systemd" as const;
  readonly label = SYSTEMD_UNIT_NAME;
  readonly target = SYSTEMD_UNIT_NAME;
  readonly #environment: Readonly<Record<string, string>>;

  constructor(environment: Readonly<Record<string, string>>) {
    this.#environment = environment;
  }

  async inspect(): Promise<PlatformServiceState> {
    let result: PlatformControlResult;
    try {
      result = await runSystemctl(
        [
          "show",
          this.target,
          "--property=LoadState",
          "--property=UnitFileState",
          "--property=NeedDaemonReload",
          "--property=ActiveState",
          "--property=SubState",
          "--property=MainPID",
          "--property=ExecMainStatus",
          "--no-pager",
        ],
        this.#environment,
      );
    } catch (error) {
      throw new QueueDiagnosticError(
        {
          code: "STARTUP_SERVICE_INSPECTION_FAILED",
          message: "systemd user service could not be inspected.",
          evidence: { unit: this.label, target: this.target },
          nextAction: systemctlNextAction(this.target),
        },
        { cause: error },
      );
    }
    if (result.exitCode !== 0) {
      throw systemctlFailure("inspect", this.target, result);
    }
    const properties = new Map<string, string>();
    for (const line of result.stdout.split("\n")) {
      const separator = line.indexOf("=");
      if (separator > 0) {
        properties.set(line.slice(0, separator), line.slice(separator + 1));
      }
    }
    const loadState = properties.get("LoadState") ?? "unknown";
    if (loadState === "not-found") {
      return { loaded: false, state: "not_loaded" };
    }
    const enabled = properties.get("UnitFileState") === "enabled";
    const reloadNeeded = properties.get("NeedDaemonReload") === "yes";
    const activeState = properties.get("ActiveState") ?? "unknown";
    const subState = properties.get("SubState") ?? "unknown";
    const state = activeState === "active" ? subState : activeState;
    const pid = Number(properties.get("MainPID") ?? "0");
    const lastExitCode = Number(properties.get("ExecMainStatus") ?? "NaN");
    const evidence: {
      loaded: true;
      enabled: boolean;
      reloadNeeded: boolean;
      state: string;
      pid?: number;
      lastExitCode?: number;
    } = { loaded: true, enabled, reloadNeeded, state };
    if (Number.isSafeInteger(pid) && pid > 0) evidence.pid = pid;
    if (Number.isSafeInteger(lastExitCode)) {
      evidence.lastExitCode = lastExitCode;
    }
    return evidence;
  }

  async reload(): Promise<void> {
    const result = await runSystemctl(["daemon-reload"], this.#environment);
    if (result.exitCode !== 0) {
      throw systemctlFailure("reload", this.target, result);
    }
  }

  async enableStart(): Promise<void> {
    const result = await runSystemctl(
      ["enable", "--now", this.target],
      this.#environment,
    );
    if (result.exitCode !== 0) {
      throw systemctlFailure("enable and start", this.target, result);
    }
  }

  async restart(): Promise<void> {
    const result = await runSystemctl(
      ["restart", this.target],
      this.#environment,
    );
    if (result.exitCode !== 0) {
      throw systemctlFailure("restart", this.target, result);
    }
  }

  async disableStop(): Promise<void> {
    const result = await runSystemctl(
      ["disable", "--now", this.target],
      this.#environment,
    );
    if (result.exitCode !== 0) {
      throw systemctlFailure("disable and stop", this.target, result);
    }
  }
}

function foregroundDaemonDiagnostic(
  service: PlatformStartupService,
  serviceState: PlatformServiceState,
  status: StartupQueueStatus,
  manifestPath: string,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "STARTUP_FOREGROUND_DAEMON_RUNNING",
    message: `A Queue daemon not owned by the ${service.platform} service owns this installation.`,
    evidence: {
      ...(service.platform === "systemd" ? { unit: service.label } : {}),
      label: service.label,
      target: service.target,
      manifestPath,
      serviceLoaded: serviceState.loaded,
      serviceState: serviceState.state,
      servicePid: serviceState.pid ?? "none",
      daemonOwnerId: status.daemon.ownerId,
      daemonPid: status.daemon.pid,
      daemonStartedAt: status.daemon.startedAt,
      daemonProcessStartEvidence: status.daemon.processStartEvidence,
    },
    nextAction: `Stop foreground daemon PID ${status.daemon.pid} with 'kill -TERM ${status.daemon.pid}', wait for it to exit, then retry 'omqueue startup start'.`,
  });
}

function statusUnavailable(error: unknown): boolean {
  return (
    isQueueDiagnosticError(error) &&
    error.diagnostic.code === "QUEUE_DAEMON_UNAVAILABLE"
  );
}

type DeadlineResult<T> =
  | { readonly completed: true; readonly value: T }
  | { readonly completed: false };

async function beforeDeadline<T>(
  operation: Promise<T>,
  deadline: number,
  monotonicNow: () => number,
): Promise<DeadlineResult<T>> {
  const remaining = Math.ceil(deadline - monotonicNow());
  return await new Promise<DeadlineResult<T>>((resolveResult, reject) => {
    const timer =
      remaining > 0
        ? setTimeout(() => resolveResult({ completed: false }), remaining)
        : undefined;
    // Invocation may have spent the remaining budget, but the started operation
    // still needs handlers. Late settlement cannot change an incomplete result.
    if (remaining <= 0) resolveResult({ completed: false });
    operation.then(
      (value) => {
        clearTimeout(timer);
        resolveResult({ completed: true, value });
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

function readinessTimeoutDiagnostic(
  service: PlatformStartupService,
  manifestPath: string,
  timeoutMs: number,
  serviceState: PlatformServiceState,
  queueState: string,
  queuePid: number | undefined,
  queueErrorCode: string,
  retryOperation: "start" | "restart" = "start",
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "STARTUP_READINESS_TIMEOUT",
    message: `${service.platform} did not produce a verified ready Queue daemon before the startup deadline.`,
    evidence: {
      ...(service.platform === "systemd" ? { unit: service.label } : {}),
      label: service.label,
      target: service.target,
      manifestPath,
      timeoutMs,
      serviceLoaded: serviceState.loaded,
      serviceState: serviceState.state,
      servicePid: serviceState.pid ?? "none",
      serviceLastExitCode: serviceState.lastExitCode ?? "none",
      queueState,
      queuePid: queuePid ?? "none",
      queueErrorCode,
    },
    nextAction:
      service.platform === "launchd"
        ? `Inspect ${JSON.stringify(manifestPath)} and run '/bin/launchctl print ${service.target}'; repair the reported daemon or Host-configuration failure, then retry 'omqueue startup ${retryOperation}'.`
        : `Inspect ${JSON.stringify(manifestPath)} and run '/usr/bin/systemctl --user status ${service.target} --no-pager'; repair the reported daemon or Host-configuration failure, then retry 'omqueue startup ${retryOperation}'.`,
  });
}

async function preflightForegroundOwner(
  service: PlatformStartupService,
  serviceState: PlatformServiceState,
  status: (env: NodeJS.ProcessEnv) => Promise<StartupQueueStatus>,
  env: NodeJS.ProcessEnv,
  manifestPath: string,
  timeoutMs: number,
  deadline: number,
  monotonicNow: () => number,
): Promise<void> {
  try {
    const observed = await beforeDeadline(status(env), deadline, monotonicNow);
    if (!observed.completed) {
      throw readinessTimeoutDiagnostic(
        service,
        manifestPath,
        timeoutMs,
        serviceState,
        "unavailable",
        undefined,
        "STARTUP_READINESS_TIMEOUT",
      );
    }
    if (serviceState.pid !== observed.value.daemon.pid) {
      throw foregroundDaemonDiagnostic(
        service,
        serviceState,
        observed.value,
        manifestPath,
      );
    }
  } catch (error) {
    if (statusUnavailable(error)) return;
    throw error;
  }
}

type ServiceControlOperation =
  | "bootstrap"
  | "bootout"
  | "kickstart"
  | "reload"
  | "enableStart"
  | "restart"
  | "disableStop";

function serviceDiagnosticEvidence(
  service: PlatformStartupService,
  manifestPath: string,
  serviceState?: PlatformServiceState,
): Readonly<Record<string, string | number | boolean>> {
  return {
    ...(service.platform === "systemd" ? { unit: service.label } : {}),
    label: service.label,
    target: service.target,
    manifestPath,
    ...(serviceState === undefined
      ? {}
      : {
          serviceLoaded: serviceState.loaded,
          serviceEnabled: serviceState.enabled ?? "unknown",
          serviceReloadNeeded: serviceState.reloadNeeded ?? "unknown",
          serviceState: serviceState.state,
          servicePid: serviceState.pid ?? "none",
          serviceLastExitCode: serviceState.lastExitCode ?? "none",
        }),
  };
}

async function inspectService(
  service: PlatformStartupService,
  manifestPath: string,
  retryOperation: "start" | "restart" | "stop" | "remove" = "start",
): Promise<PlatformServiceState> {
  try {
    return await service.inspect();
  } catch (error) {
    if (isQueueDiagnosticError(error)) {
      throw new QueueDiagnosticError(
        {
          ...error.diagnostic,
          evidence: {
            ...error.diagnostic.evidence,
            ...serviceDiagnosticEvidence(service, manifestPath),
          },
          nextAction:
            service.platform === "launchd"
              ? `Run '/bin/launchctl print ${service.target}' as the installation user, resolve the launchd error, then retry 'omqueue startup ${retryOperation}'.`
              : systemctlNextAction(service.target, retryOperation),
        },
        { cause: error },
      );
    }
    throw new QueueDiagnosticError(
      {
        code: "STARTUP_SERVICE_INSPECTION_FAILED",
        message: `${service.platform} user service could not be inspected.`,
        evidence: {
          ...serviceDiagnosticEvidence(service, manifestPath),
          reason: boundedOutput(
            error instanceof Error ? error.message : "unknown error",
          ),
        },
        nextAction:
          service.platform === "launchd"
            ? `Run '/bin/launchctl print ${service.target}' as the installation user, resolve the launchd error, then retry 'omqueue startup ${retryOperation}'.`
            : systemctlNextAction(service.target, retryOperation),
      },
      { cause: error },
    );
  }
}

async function controlService(
  operation: ServiceControlOperation,
  service: PlatformStartupService,
  manifestPath: string,
  serviceState: PlatformServiceState,
  retryOperation: "start" | "restart" | "stop" | "remove" = "start",
): Promise<void> {
  try {
    if (service.platform === "launchd") {
      if (operation === "bootstrap") {
        await service.bootstrap(manifestPath);
      } else if (operation === "bootout") {
        await service.bootout();
      } else if (operation === "kickstart") {
        await service.kickstart();
      } else {
        throw new Error(`invalid launchd operation ${operation}`);
      }
    } else if (operation === "reload") {
      await service.reload();
    } else if (operation === "enableStart") {
      await service.enableStart();
    } else if (operation === "restart") {
      await service.restart();
    } else if (operation === "disableStop") {
      await service.disableStop();
    } else {
      throw new Error(`invalid systemd operation ${operation}`);
    }
  } catch (error) {
    if (isQueueDiagnosticError(error)) {
      throw new QueueDiagnosticError(
        {
          ...error.diagnostic,
          evidence: {
            ...error.diagnostic.evidence,
            ...serviceDiagnosticEvidence(service, manifestPath, serviceState),
          },
          nextAction:
            service.platform === "launchd"
              ? `Run '/bin/launchctl print ${service.target}' as the installation user, resolve the launchd error, then retry 'omqueue startup ${retryOperation}'.`
              : systemctlNextAction(service.target, retryOperation),
        },
        { cause: error },
      );
    }
    throw new QueueDiagnosticError(
      {
        code: "STARTUP_SERVICE_CONTROL_FAILED",
        message: `${service.platform} could not ${operation} the OMQueue user service.`,
        evidence: {
          ...serviceDiagnosticEvidence(service, manifestPath, serviceState),
          operation,
          reason: boundedOutput(
            error instanceof Error ? error.message : "unknown error",
          ),
        },
        nextAction:
          service.platform === "launchd"
            ? `Run '/bin/launchctl print ${service.target}' as the installation user, resolve the launchd error, then retry 'omqueue startup ${retryOperation}'.`
            : systemctlNextAction(service.target, retryOperation),
      },
      { cause: error },
    );
  }
}

async function waitForReady(
  service: PlatformStartupService,
  manifestPath: string,
  status: (env: NodeJS.ProcessEnv) => Promise<StartupQueueStatus>,
  env: NodeJS.ProcessEnv,
  timeoutMs: number,
  deadline: number,
  pollMs: number,
  monotonicNow: () => number,
  sleep: (milliseconds: number) => Promise<void>,
  retryOperation: "start" | "restart" = "start",
): Promise<{
  readonly service: PlatformServiceState & { readonly pid: number };
  readonly status: StartupQueueStatus & {
    readonly queue: { readonly state: "ready" };
  };
}> {
  let lastService: PlatformServiceState = {
    loaded: false,
    state: "not_inspected",
  };
  let lastQueueState = "unavailable";
  let lastQueuePid: number | undefined;
  let lastQueueError = "QUEUE_DAEMON_UNAVAILABLE";

  for (;;) {
    const inspected = await beforeDeadline(
      inspectService(service, manifestPath, retryOperation),
      deadline,
      monotonicNow,
    );
    if (!inspected.completed) break;
    lastService = inspected.value;
    if (
      lastService.loaded &&
      lastService.state === "running" &&
      lastService.pid !== undefined
    ) {
      try {
        const observed = await beforeDeadline(
          status(env),
          deadline,
          monotonicNow,
        );
        if (!observed.completed) {
          lastQueueError = "STARTUP_READINESS_TIMEOUT";
          break;
        }
        const queueStatus = observed.value;
        lastQueueState = queueStatus.queue.state;
        lastQueuePid = queueStatus.daemon.pid;
        lastQueueError = "none";
        if (queueStatus.daemon.pid !== lastService.pid) {
          throw foregroundDaemonDiagnostic(
            service,
            lastService,
            queueStatus,
            manifestPath,
          );
        }
        if (queueStatus.queue.state === "ready") {
          return {
            service: { ...lastService, pid: lastService.pid },
            status: {
              ...queueStatus,
              queue: { state: "ready" },
            },
          };
        }
      } catch (error) {
        if (!statusUnavailable(error)) throw error;
        lastQueueState = "unavailable";
        lastQueueError = "QUEUE_DAEMON_UNAVAILABLE";
      }
    }

    const remaining = deadline - monotonicNow();
    if (remaining <= 0) break;
    const slept = await beforeDeadline(
      sleep(Math.min(pollMs, remaining)),
      deadline,
      monotonicNow,
    );
    if (!slept.completed) break;
  }

  throw readinessTimeoutDiagnostic(
    service,
    manifestPath,
    timeoutMs,
    lastService,
    lastQueueState,
    lastQueuePid,
    lastQueueError,
    retryOperation,
  );
}

function positiveDuration(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive safe integer`);
  }
  return value;
}

export async function startInstalledQueue(
  options: StartupStartOptions,
): Promise<StartupStartResult> {
  const platform = options.platform ?? process.platform;
  if (platform !== "darwin" && platform !== "linux") {
    throw new QueueDiagnosticError({
      code: "STARTUP_PLATFORM_UNSUPPORTED",
      message: "Installed background startup is unsupported on this platform.",
      evidence: { platform },
      nextAction:
        "Use 'omqueue daemon run' for attached foreground operation; startup adapters support launchd on macOS and systemd on Linux.",
    });
  }
  const adapter = platform === "darwin" ? "launchd" : "systemd";

  const owner = options.installationUser ?? {
    uid: process.getuid?.() ?? -1,
    username: userInfo().username,
  };
  if (!Number.isSafeInteger(owner.uid) || owner.uid < 0) {
    throw new QueueDiagnosticError({
      code: "HOST_PLATFORM_UNSUPPORTED",
      message: "OMQueue requires per-user service ownership support.",
      evidence: { platform },
      nextAction: `Run OMQueue on ${platform === "darwin" ? "macOS" : "Linux"} as the installation user, then retry 'omqueue startup start'.`,
    });
  }
  const environment: Readonly<Record<string, string>> = {
    ...startupEnvironment(options.env, owner.username),
    OMQUEUE_STARTUP_ADAPTER: adapter,
  };
  const service =
    options.service ??
    (adapter === "launchd"
      ? new LaunchdUserService(owner.uid, environment)
      : new SystemdUserService(environment));
  if (service.platform !== adapter) {
    throw new Error(
      `controlled ${service.platform} service does not match ${platform}`,
    );
  }
  const status = options.status ?? requestQueueStatus;
  const timeoutMs = positiveDuration(
    options.readinessTimeoutMs ?? STARTUP_READINESS_TIMEOUT_MS,
    "readinessTimeoutMs",
  );
  const pollMs = positiveDuration(
    options.readinessPollMs ?? STARTUP_READINESS_POLL_MS,
    "readinessPollMs",
  );
  const monotonicNow = options.monotonicNow ?? (() => performance.now());
  const deadline = monotonicNow() + timeoutMs;
  const command = options.command ?? {
    executable: process.execPath,
    arguments: [
      resolve(process.argv[1] ?? "dist/src/bin.js"),
      "daemon",
      "run",
      "--json",
    ],
  };
  const home = environment.HOME;
  if (home === undefined) throw new Error("startup HOME is unavailable");
  const manifestName =
    adapter === "launchd" ? LAUNCHD_MANIFEST_NAME : SYSTEMD_UNIT_NAME;
  const manifestPath =
    adapter === "launchd"
      ? join(home, "Library", "LaunchAgents", manifestName)
      : join(
          environment.XDG_CONFIG_HOME ?? join(home, ".config"),
          "systemd",
          "user",
          manifestName,
        );
  const initialInspection = await beforeDeadline(
    inspectService(service, manifestPath),
    deadline,
    monotonicNow,
  );
  if (!initialInspection.completed) {
    throw readinessTimeoutDiagnostic(
      service,
      manifestPath,
      timeoutMs,
      { loaded: false, state: "not_inspected" },
      "unavailable",
      undefined,
      "STARTUP_READINESS_TIMEOUT",
    );
  }
  const initialServiceState = initialInspection.value;
  await preflightForegroundOwner(
    service,
    initialServiceState,
    status,
    options.env,
    manifestPath,
    timeoutMs,
    deadline,
    monotonicNow,
  );

  const manifest =
    adapter === "launchd"
      ? generateLaunchdManifest(command, environment)
      : generateSystemdUnit(command, environment);
  const convergence = await convergeManifest(
    manifestPath,
    manifestName,
    adapter,
    manifest,
    options.manifestFileOperations,
  );

  if (service.platform === "launchd") {
    if (!initialServiceState.loaded) {
      await controlService(
        "bootstrap",
        service,
        convergence.path,
        initialServiceState,
      );
    } else if (convergence.changed) {
      await controlService(
        "bootout",
        service,
        convergence.path,
        initialServiceState,
      );
      await controlService(
        "bootstrap",
        service,
        convergence.path,
        initialServiceState,
      );
    } else if (
      initialServiceState.state !== "running" ||
      initialServiceState.pid === undefined
    ) {
      await controlService(
        "kickstart",
        service,
        convergence.path,
        initialServiceState,
      );
    }
  } else {
    const initiallyRunning =
      initialServiceState.loaded &&
      initialServiceState.state === "running" &&
      initialServiceState.pid !== undefined;
    const unitChangePending =
      convergence.changed ||
      !initialServiceState.loaded ||
      initialServiceState.reloadNeeded === true;
    if (unitChangePending) {
      await controlService(
        "reload",
        service,
        convergence.path,
        initialServiceState,
      );
    }
    if (
      unitChangePending ||
      !initiallyRunning ||
      initialServiceState.enabled !== true
    ) {
      await controlService(
        "enableStart",
        service,
        convergence.path,
        initialServiceState,
      );
    }
    if (unitChangePending && initiallyRunning) {
      await controlService(
        "restart",
        service,
        convergence.path,
        initialServiceState,
      );
    }
  }

  const ready = await waitForReady(
    service,
    manifestPath,
    status,
    options.env,
    timeoutMs,
    deadline,
    pollMs,
    monotonicNow,
    options.sleep ??
      ((milliseconds) =>
        new Promise<void>((resolveSleep) =>
          setTimeout(resolveSleep, milliseconds),
        )),
  );

  return {
    platform: service.platform,
    label: service.label,
    target: service.target,
    manifestPath,
    manifestChanged: convergence.changed,
    service: { state: "running", pid: ready.service.pid },
    queue: {
      state: "ready",
      ownerId: ready.status.daemon.ownerId,
      pid: ready.status.daemon.pid,
      startedAt: ready.status.daemon.startedAt,
      processStartEvidence: ready.status.daemon.processStartEvidence,
    },
  };
}

export interface StartupRestartOptions extends StartupStartOptions {}

export interface StartupStatusOptions extends Pick<
  StartupStartOptions,
  "env" | "platform" | "service" | "installationUser" | "command" | "status"
> {
  readonly observationTimeoutMs?: number;
  readonly now?: () => Date;
}

export interface StartupStopResult {
  readonly platform: "launchd" | "systemd";
  readonly label: string;
  readonly target: string;
  readonly manifestPath: string;
  readonly manifestRetained: true;
  readonly service: {
    readonly state: "stopped";
    readonly previousPid: number;
  };
  readonly queue: {
    readonly state: "stopped";
    readonly ownerId: string;
    readonly pid: number;
    readonly startedAt: string;
    readonly processStartEvidence: string;
  };
  readonly nextAction: string;
}

export interface StartupRemoveResult {
  readonly platform: "launchd" | "systemd";
  readonly label: string;
  readonly target: string;
  readonly manifestPath: string;
  readonly manifestRemoved: true;
  readonly service: {
    readonly state: "stopped";
    readonly previousPid: number;
  };
  readonly queue: {
    readonly state: "stopped";
    readonly ownerId: string;
    readonly pid: number;
    readonly startedAt: string;
    readonly processStartEvidence: string;
  };
}

export interface StartupRemoveOptions {
  readonly env: NodeJS.ProcessEnv;
  readonly limit?: number;
  readonly cursor?: string;
  readonly platform?: string;
  readonly service?: PlatformStartupService;
  readonly installationUser?: {
    readonly uid: number;
    readonly username: string;
  };
  readonly status?: (env: NodeJS.ProcessEnv) => Promise<StartupQueueStatus>;
  readonly blockers?: (
    env: NodeJS.ProcessEnv,
    daemonOwnerId: string,
    daemonPid: number,
    limit: number,
    cursor?: string,
  ) => Promise<StartupRemovalBlockers>;
  readonly cancelPreparation?: (
    env: NodeJS.ProcessEnv,
    daemonOwnerId: string,
    daemonPid: number,
  ) => Promise<unknown>;
  /** Narrow deterministic seam for post-stop manifest removal failures. */
  readonly manifestFileOperations?: {
    readonly unlink: (path: string) => Promise<void>;
  };
}

export interface StartupStopOptions extends Omit<
  StartupRemoveOptions,
  "manifestFileOperations"
> {
  readonly command?: StartupStartOptions["command"];
  readonly monotonicNow?: () => number;
  readonly sleep?: (milliseconds: number) => Promise<void>;
}

interface InstalledAdapterContext {
  readonly adapter: "launchd" | "systemd";
  readonly environment: Readonly<Record<string, string>>;
  readonly service: PlatformStartupService;
  readonly manifestPath: string;
}

function installedAdapterContext(
  options: Pick<
    StartupStartOptions,
    "env" | "platform" | "service" | "installationUser"
  >,
  operation: "restart" | "stop" | "remove" | "check",
): InstalledAdapterContext {
  const platform = options.platform ?? process.platform;
  if (platform !== "darwin" && platform !== "linux") {
    throw new QueueDiagnosticError({
      code: "STARTUP_PLATFORM_UNSUPPORTED",
      message: "Installed background startup is unsupported on this platform.",
      evidence: { platform },
      nextAction:
        "Use 'omqueue daemon run' for attached foreground operation; startup adapters support launchd on macOS and systemd on Linux.",
    });
  }
  const adapter = platform === "darwin" ? "launchd" : "systemd";
  const owner = options.installationUser ?? {
    uid: process.getuid?.() ?? -1,
    username: userInfo().username,
  };
  if (!Number.isSafeInteger(owner.uid) || owner.uid < 0) {
    throw new QueueDiagnosticError({
      code: "HOST_PLATFORM_UNSUPPORTED",
      message: "OMQueue requires per-user service ownership support.",
      evidence: { platform },
      nextAction: `Run OMQueue on ${platform === "darwin" ? "macOS" : "Linux"} as the installation user, then retry '${operation === "check" ? "omqueue check" : `omqueue startup ${operation}`}'.`,
    });
  }
  const environment: Readonly<Record<string, string>> = {
    ...startupEnvironment(options.env, owner.username),
    OMQUEUE_STARTUP_ADAPTER: adapter,
  };
  const service =
    options.service ??
    (adapter === "launchd"
      ? new LaunchdUserService(owner.uid, environment)
      : new SystemdUserService(environment));
  if (service.platform !== adapter) {
    throw new Error(
      `controlled ${service.platform} service does not match ${platform}`,
    );
  }
  const home = environment.HOME;
  if (home === undefined) throw new Error("startup HOME is unavailable");
  const manifestName =
    adapter === "launchd" ? LAUNCHD_MANIFEST_NAME : SYSTEMD_UNIT_NAME;
  const manifestPath =
    adapter === "launchd"
      ? join(home, "Library", "LaunchAgents", manifestName)
      : join(
          environment.XDG_CONFIG_HOME ?? join(home, ".config"),
          "systemd",
          "user",
          manifestName,
        );
  return { adapter, environment, service, manifestPath };
}

function manifestSha256(content: Uint8Array): string {
  return createHash("sha256").update(content).digest("hex");
}

/** Observe optional startup integration without creating, rewriting, or controlling it. */
export async function observeStartupIntegration(
  options: Pick<
    StartupStartOptions,
    "env" | "platform" | "service" | "installationUser" | "command"
  > & {
    readonly observationTimeoutMs?: number;
    readonly observationCommand?: "check" | "startup status";
    readonly observeServiceWithoutManifest?: boolean;
    readonly captureManifestFailure?: boolean;
  },
): Promise<StartupIntegrationObservation> {
  const context = installedAdapterContext(options, "check");
  const observationCommand = options.observationCommand ?? "check";
  const command = options.command ?? {
    executable: process.execPath,
    arguments: [
      resolve(process.argv[1] ?? "dist/src/bin.js"),
      "daemon",
      "run",
      "--json",
    ],
  };
  const expected =
    context.adapter === "launchd"
      ? generateLaunchdManifest(command, context.environment)
      : generateSystemdUnit(command, context.environment);
  const expectedBytes = Buffer.from(expected, "utf8");
  let actual: Buffer | undefined;
  let manifestDiagnostic: QueueDiagnostic | null = null;
  try {
    actual = await inspectManifest(context.manifestPath, context.adapter);
  } catch (error) {
    if (!options.captureManifestFailure) throw error;
    const diagnostic = isQueueDiagnosticError(error)
      ? error.diagnostic
      : undefined;
    manifestDiagnostic = {
      code: diagnostic?.code ?? "STARTUP_MANIFEST_INSPECTION_FAILED",
      message:
        diagnostic?.message ??
        "Startup adapter manifest metadata could not be inspected safely.",
      evidence: diagnostic?.evidence ?? {
        platform: context.adapter,
        manifestPath: context.manifestPath,
        errorCode: isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN",
      },
      nextAction:
        diagnostic?.nextAction ??
        `Restore ${JSON.stringify(context.manifestPath)} as an owner-private regular file, then retry 'omqueue ${observationCommand}'.`,
    };
  }
  if (
    actual === undefined &&
    manifestDiagnostic === null &&
    !options.observeServiceWithoutManifest
  ) {
    return {
      platform: context.adapter,
      label: context.service.label,
      target: context.service.target,
      manifestPath: context.manifestPath,
      installed: false,
      manifestMatchesExpected: null,
      expectedSha256: manifestSha256(expectedBytes),
      observedSha256: null,
      manifestDiagnostic: null,
      service: null,
      serviceDiagnostic: null,
    };
  }

  let service: PlatformServiceState | null = null;
  let serviceDiagnostic: QueueDiagnostic | null = null;
  try {
    const timeoutMs = positiveDuration(
      options.observationTimeoutMs ?? PLATFORM_CONTROL_TIMEOUT_MS,
      "observationTimeoutMs",
    );
    const inspected = await beforeDeadline(
      context.service.inspect(),
      performance.now() + timeoutMs,
      () => performance.now(),
    );
    if (!inspected.completed) {
      serviceDiagnostic = {
        code: "STARTUP_SERVICE_INSPECTION_TIMEOUT",
        message: "Startup adapter service metadata observation timed out.",
        evidence: {
          platform: context.adapter,
          target: context.service.target,
          timeoutMs,
        },
        nextAction:
          context.adapter === "launchd"
            ? `Run '/bin/launchctl print ${context.service.target}' as the installation user, resolve the reported launchd error, then retry 'omqueue ${observationCommand}'.`
            : `Run '/usr/bin/systemctl --user status ${context.service.target} --no-pager' as the installation user, resolve the reported systemd error, then retry 'omqueue ${observationCommand}'.`,
      };
    } else {
      service = inspected.value;
    }
  } catch (error) {
    const diagnostic = isQueueDiagnosticError(error)
      ? error.diagnostic
      : undefined;
    serviceDiagnostic = {
      code: "STARTUP_SERVICE_INSPECTION_FAILED",
      message: "Startup adapter service metadata could not be inspected.",
      evidence: {
        platform: context.adapter,
        target: context.service.target,
        errorCode:
          diagnostic?.code ??
          (isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN"),
      },
      nextAction:
        context.adapter === "launchd"
          ? `Run '/bin/launchctl print ${context.service.target}' as the installation user, resolve the reported launchd error, then retry 'omqueue ${observationCommand}'.`
          : `Run '/usr/bin/systemctl --user status ${context.service.target} --no-pager' as the installation user, resolve the reported systemd error, then retry 'omqueue ${observationCommand}'.`,
    };
  }
  return {
    platform: context.adapter,
    label: context.service.label,
    target: context.service.target,
    manifestPath: context.manifestPath,
    installed: actual !== undefined,
    manifestMatchesExpected:
      actual === undefined ? null : actual.equals(expectedBytes),
    expectedSha256: manifestSha256(expectedBytes),
    observedSha256: actual === undefined ? null : manifestSha256(actual),
    manifestDiagnostic,
    service,
    serviceDiagnostic,
  };
}

function startupStatusDiagnostic(
  code: string,
  message: string,
  evidence: Readonly<Record<string, string | number | boolean>>,
  nextAction: string,
): QueueDiagnostic {
  return { code, message, evidence, nextAction };
}

/** Compose daemon-independent adapter evidence with optional Queue-protocol ownership evidence. */
export async function observeStartupStatus(
  options: StartupStatusOptions,
): Promise<StartupStatusResult> {
  const observation = await observeStartupIntegration({
    ...options,
    observationCommand: "startup status",
    observeServiceWithoutManifest: true,
    captureManifestFailure: true,
  });
  const installationState = observation.manifestDiagnostic
    ? "observation_failed"
    : !observation.installed
      ? "not_installed"
      : observation.manifestMatchesExpected
        ? "installed"
        : "manifest_drift";
  const service = observation.service;
  const serviceRunning =
    service?.loaded === true &&
    service.state === "running" &&
    service.pid !== undefined;
  const platformState = observation.serviceDiagnostic
    ? "observation_failed"
    : serviceRunning
      ? "running"
      : "stopped";

  let queueStatus: StartupQueueStatus | undefined;
  let queueDiagnostic: QueueDiagnostic | null = null;
  try {
    queueStatus = await (options.status ?? requestQueueStatus)(options.env);
  } catch (error) {
    queueDiagnostic = isQueueDiagnosticError(error)
      ? error.diagnostic
      : startupStatusDiagnostic(
          "QUEUE_DAEMON_UNAVAILABLE",
          "Queue daemon availability could not be observed.",
          {
            errorCode: isNodeError(error)
              ? (error.code ?? "UNKNOWN")
              : "UNKNOWN",
          },
          "Start the Queue or repair its owner-private protocol socket, then retry 'omqueue startup status'.",
        );
  }

  let ownershipState: StartupStatusResult["ownership"]["state"];
  let ownershipDiagnostic: QueueDiagnostic | null = null;
  if (queueStatus === undefined) {
    ownershipState = "unavailable";
  } else if (observation.serviceDiagnostic !== null) {
    ownershipState = "unavailable";
    ownershipDiagnostic = startupStatusDiagnostic(
      "STARTUP_OWNERSHIP_UNAVAILABLE",
      "Queue ownership cannot be correlated while platform service observation is unavailable.",
      {
        queuePid: queueStatus.daemon.pid,
        platform: observation.platform,
        target: observation.target,
      },
      observation.serviceDiagnostic.nextAction,
    );
  } else if (!serviceRunning) {
    ownershipState = "foreground";
    ownershipDiagnostic = startupStatusDiagnostic(
      "STARTUP_FOREGROUND_DAEMON_RUNNING",
      `A Queue daemon not owned by the ${observation.platform} service owns this installation.`,
      {
        queueOwnerId: queueStatus.daemon.ownerId,
        queuePid: queueStatus.daemon.pid,
        servicePid: "none",
        target: observation.target,
      },
      `Keep foreground operation attached, or stop Queue daemon PID ${queueStatus.daemon.pid} safely before running 'omqueue startup start'.`,
    );
  } else if (service.pid === queueStatus.daemon.pid) {
    ownershipState = "service";
  } else {
    ownershipState = "mismatch";
    ownershipDiagnostic = startupStatusDiagnostic(
      "STARTUP_SERVICE_OWNER_MISMATCH",
      "The responding Queue daemon does not match the observed platform service PID.",
      {
        queueOwnerId: queueStatus.daemon.ownerId,
        queuePid: queueStatus.daemon.pid,
        servicePid: service.pid as number,
        target: observation.target,
      },
      "Inspect both exact PIDs, stop the unintended Queue owner safely, then retry 'omqueue startup status'.",
    );
  }

  const installationNextAction =
    observation.manifestDiagnostic?.nextAction ??
    (installationState === "not_installed"
      ? "Run 'omqueue startup start' to install and verify background operation, or continue using attached 'omqueue daemon run'."
      : installationState === "manifest_drift"
        ? "Inspect the manifest digests, then run 'omqueue startup start' to converge and verify the adapter."
        : "No manifest action is needed.");
  const platformNextAction =
    observation.serviceDiagnostic?.nextAction ??
    (platformState === "running"
      ? "No platform service action is needed."
      : "Inspect the stopped user service, then run 'omqueue startup start' to converge and verify it.");
  const queueNextAction =
    queueDiagnostic?.nextAction ??
    (queueStatus?.queue.state === "recovering"
      ? "Wait for Startup recovery to complete, then retry 'omqueue startup status'."
      : "No Queue availability action is needed.");
  const ownershipNextAction =
    ownershipDiagnostic?.nextAction ??
    (ownershipState === "service"
      ? "No ownership action is needed; service and Queue PIDs match."
      : queueNextAction);

  const observedAt = (options.now ?? (() => new Date()))().toISOString();
  return {
    observedAt,
    adapter: {
      platform: observation.platform,
      label: observation.label,
      target: observation.target,
      manifestPath: observation.manifestPath,
    },
    installation: {
      state: installationState,
      expectedSha256: observation.expectedSha256,
      observedSha256: observation.observedSha256,
      diagnostic: observation.manifestDiagnostic,
      nextAction: installationNextAction,
    },
    platformService: {
      state: platformState,
      evidence: service,
      diagnostic: observation.serviceDiagnostic,
      nextAction: platformNextAction,
    },
    queue: {
      state: queueStatus === undefined ? "unavailable" : "available",
      queueState: queueStatus?.queue.state ?? null,
      ownerId: queueStatus?.daemon.ownerId ?? null,
      pid: queueStatus?.daemon.pid ?? null,
      startedAt: queueStatus?.daemon.startedAt ?? null,
      processStartEvidence: queueStatus?.daemon.processStartEvidence ?? null,
      diagnostic: queueDiagnostic,
      nextAction: queueNextAction,
    },
    ownership: {
      state: ownershipState,
      servicePid: service?.pid ?? null,
      queuePid: queueStatus?.daemon.pid ?? null,
      diagnostic: ownershipDiagnostic,
      nextAction: ownershipNextAction,
    },
  };
}

async function requireMatchingManifest(
  context: InstalledAdapterContext,
  expected: string,
  operation: "restart" | "stop" = "restart",
): Promise<void> {
  const actual = await inspectManifest(context.manifestPath, context.adapter);
  if (actual === undefined) {
    throw new QueueDiagnosticError({
      code: "STARTUP_ADAPTER_NOT_INSTALLED",
      message: "The OMQueue startup adapter is not installed.",
      evidence: serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
      ),
      nextAction: `Run 'omqueue startup start' to install and verify the startup adapter${operation === "stop" ? ", then retry 'omqueue startup stop'" : ", then retry 'omqueue startup restart'"}.`,
    });
  }
  const expectedBytes = Buffer.from(expected, "utf8");
  if (actual.equals(expectedBytes)) return;
  throw new QueueDiagnosticError({
    code: "STARTUP_MANIFEST_DRIFT",
    message: `The installed ${context.adapter} manifest differs from OMQueue's expected adapter state.`,
    evidence: {
      ...serviceDiagnosticEvidence(context.service, context.manifestPath),
      expectedSha256: manifestSha256(expectedBytes),
      actualSha256: manifestSha256(actual),
    },
    nextAction: `Inspect the manifest drift, then run 'omqueue startup start' to converge and verify the adapter before retrying 'omqueue startup ${operation}'.`,
  });
}

function lifecycleForegroundDaemonDiagnostic(
  context: InstalledAdapterContext,
  serviceState: PlatformServiceState,
  status: StartupQueueStatus,
  operation: "restart" | "stop" | "remove",
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "STARTUP_FOREGROUND_DAEMON_RUNNING",
    message: `A Queue daemon not owned by the ${context.service.platform} service owns this installation.`,
    evidence: {
      ...serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        serviceState,
      ),
      daemonOwnerId: status.daemon.ownerId,
      daemonPid: status.daemon.pid,
      daemonStartedAt: status.daemon.startedAt,
      daemonProcessStartEvidence: status.daemon.processStartEvidence,
    },
    nextAction:
      operation === "restart"
        ? `Stop foreground daemon PID ${status.daemon.pid} with 'kill -TERM ${status.daemon.pid}', wait for it to exit, then rerun 'omqueue daemon run' to load the disk Host configuration.`
        : operation === "stop"
          ? `Keep foreground operation attached, or stop Queue daemon PID ${status.daemon.pid} safely in its owning terminal; Startup stop never signals a foreground daemon.`
          : `Stop foreground daemon PID ${status.daemon.pid} with 'kill -TERM ${status.daemon.pid}', wait for it to exit, then retry 'omqueue startup remove'.`,
  });
}

async function observeInstalledDaemon(
  context: InstalledAdapterContext,
  serviceState: PlatformServiceState,
  status: (env: NodeJS.ProcessEnv) => Promise<StartupQueueStatus>,
  env: NodeJS.ProcessEnv,
  timeoutMs: number,
  deadline: number,
  monotonicNow: () => number,
): Promise<StartupQueueStatus> {
  try {
    const observation = await beforeDeadline(
      status(env),
      deadline,
      monotonicNow,
    );
    if (!observation.completed) {
      throw readinessTimeoutDiagnostic(
        context.service,
        context.manifestPath,
        timeoutMs,
        serviceState,
        "unavailable",
        undefined,
        "STARTUP_READINESS_TIMEOUT",
        "restart",
      );
    }
    if (serviceState.pid !== observation.value.daemon.pid) {
      throw lifecycleForegroundDaemonDiagnostic(
        context,
        serviceState,
        observation.value,
        "restart",
      );
    }
    return observation.value;
  } catch (error) {
    if (!statusUnavailable(error)) throw error;
    throw new QueueDiagnosticError({
      code: "STARTUP_RESTART_QUEUE_UNAVAILABLE",
      message:
        "The installed service owner cannot be verified while the Queue protocol is unavailable.",
      evidence: serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        serviceState,
      ),
      nextAction:
        "Restore the installed Queue protocol response without starting another daemon, then retry 'omqueue startup restart'.",
    });
  }
}

export async function restartInstalledQueue(
  options: StartupRestartOptions,
): Promise<StartupStartResult> {
  const context = installedAdapterContext(options, "restart");
  const command = options.command ?? {
    executable: process.execPath,
    arguments: [
      resolve(process.argv[1] ?? "dist/src/bin.js"),
      "daemon",
      "run",
      "--json",
    ],
  };
  const expectedManifest =
    context.adapter === "launchd"
      ? generateLaunchdManifest(command, context.environment)
      : generateSystemdUnit(command, context.environment);
  await requireMatchingManifest(context, expectedManifest);
  const timeoutMs = positiveDuration(
    options.readinessTimeoutMs ?? STARTUP_READINESS_TIMEOUT_MS,
    "readinessTimeoutMs",
  );
  const pollMs = positiveDuration(
    options.readinessPollMs ?? STARTUP_READINESS_POLL_MS,
    "readinessPollMs",
  );
  const monotonicNow = options.monotonicNow ?? (() => performance.now());
  const deadline = monotonicNow() + timeoutMs;

  const inspection = await beforeDeadline(
    inspectService(context.service, context.manifestPath, "restart"),
    deadline,
    monotonicNow,
  );
  if (!inspection.completed) {
    throw readinessTimeoutDiagnostic(
      context.service,
      context.manifestPath,
      timeoutMs,
      { loaded: false, state: "not_inspected" },
      "unavailable",
      undefined,
      "STARTUP_READINESS_TIMEOUT",
      "restart",
    );
  }
  const initialServiceState = inspection.value;
  if (
    !initialServiceState.loaded ||
    initialServiceState.state !== "running" ||
    initialServiceState.pid === undefined
  ) {
    throw new QueueDiagnosticError({
      code: "STARTUP_RESTART_INVALID_STATE",
      message:
        "Startup restart requires a running installed adapter-owned Queue daemon.",
      evidence: serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        initialServiceState,
      ),
      nextAction:
        "Run 'omqueue startup start' to start and verify the installed service instead of restarting an inactive service.",
    });
  }
  await observeInstalledDaemon(
    context,
    initialServiceState,
    options.status ?? requestQueueStatus,
    options.env,
    timeoutMs,
    deadline,
    monotonicNow,
  );
  const ownershipFence = await beforeDeadline(
    inspectService(context.service, context.manifestPath, "restart"),
    deadline,
    monotonicNow,
  );
  if (
    !ownershipFence.completed ||
    !ownershipFence.value.loaded ||
    ownershipFence.value.state !== "running" ||
    ownershipFence.value.pid !== initialServiceState.pid
  ) {
    throw new QueueDiagnosticError({
      code: "STARTUP_DAEMON_CHANGED",
      message:
        "The installed service owner changed during Startup restart preparation.",
      evidence: {
        ...serviceDiagnosticEvidence(
          context.service,
          context.manifestPath,
          initialServiceState,
        ),
        observedServicePid: ownershipFence.completed
          ? (ownershipFence.value.pid ?? "none")
          : "observation_timeout",
        observedServiceState: ownershipFence.completed
          ? ownershipFence.value.state
          : "observation_timeout",
      },
      nextAction:
        "Inspect the refreshed Startup owner and retry 'omqueue startup restart' only if the installed service and Queue owner match again.",
    });
  }

  if (context.service.platform === "launchd") {
    if (initialServiceState.loaded) {
      await controlService(
        "bootout",
        context.service,
        context.manifestPath,
        initialServiceState,
        "restart",
      );
    }
    await controlService(
      "bootstrap",
      context.service,
      context.manifestPath,
      initialServiceState,
      "restart",
    );
  } else {
    const running =
      initialServiceState.loaded &&
      initialServiceState.state === "running" &&
      initialServiceState.pid !== undefined;
    if (
      !initialServiceState.loaded ||
      initialServiceState.reloadNeeded === true
    ) {
      await controlService(
        "reload",
        context.service,
        context.manifestPath,
        initialServiceState,
        "restart",
      );
    }
    if (!running || initialServiceState.enabled !== true) {
      await controlService(
        "enableStart",
        context.service,
        context.manifestPath,
        initialServiceState,
        "restart",
      );
    }
    if (running) {
      await controlService(
        "restart",
        context.service,
        context.manifestPath,
        initialServiceState,
        "restart",
      );
    }
  }

  const ready = await waitForReady(
    context.service,
    context.manifestPath,
    options.status ?? requestQueueStatus,
    options.env,
    timeoutMs,
    deadline,
    pollMs,
    monotonicNow,
    options.sleep ??
      ((milliseconds) =>
        new Promise<void>((resolveSleep) =>
          setTimeout(resolveSleep, milliseconds),
        )),
    "restart",
  );
  return {
    platform: context.service.platform,
    label: context.service.label,
    target: context.service.target,
    manifestPath: context.manifestPath,
    manifestChanged: false,
    service: { state: "running", pid: ready.service.pid },
    queue: {
      state: "ready",
      ownerId: ready.status.daemon.ownerId,
      pid: ready.status.daemon.pid,
      startedAt: ready.status.daemon.startedAt,
      processStartEvidence: ready.status.daemon.processStartEvidence,
    },
  };
}

function startupBlockerDiagnostic(
  context: InstalledAdapterContext,
  serviceState: PlatformServiceState,
  status: StartupQueueStatus,
  blockers: StartupRemovalBlockers,
  operation: "stop" | "remove",
): QueueDiagnosticError {
  const executionHoldCount = blockers.executionHoldCount ?? 0;
  const blockerCount =
    blockers.blockerCount ?? blockers.activeAttemptCount + executionHoldCount;
  const page =
    blockers.blockers ??
    blockers.activeAttempts.map((blocker) => ({
      kind: "active_attempt" as const,
      ...blocker,
    }));
  return new QueueDiagnosticError({
    code:
      operation === "stop" ? "STARTUP_STOP_BLOCKED" : "STARTUP_ACTIVE_ATTEMPTS",
    message:
      operation === "stop"
        ? "Startup stop is blocked while Attempts are active or Execution holds remain unresolved."
        : "Startup adapter removal is blocked while Attempts are active.",
    evidence: {
      ...serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        serviceState,
      ),
      daemonOwnerId: status.daemon.ownerId,
      daemonPid: status.daemon.pid,
      activeAttemptCount: blockers.activeAttemptCount,
      executionHoldCount,
      blockerCount,
      blockers: JSON.stringify(page),
      hasMore: blockers.hasMore,
      ...(blockers.nextCursor === undefined
        ? {}
        : { nextCursor: blockers.nextCursor }),
    },
    nextAction:
      blockers.nextCursor === undefined
        ? operation === "stop"
          ? "Wait for every active Attempt to finish and explicitly resolve every Execution hold, then retry 'omqueue startup stop' without a cursor. Startup stop never Cancels work."
          : "Inspect the listed Jobs and Attempts, wait for every active Attempt to finish or cancel it explicitly and wait for confirmed termination, then retry 'omqueue startup remove' without a cursor."
        : `Continue the same blocker inspection with 'omqueue startup ${operation} --limit ${blockers.limit} --cursor ${blockers.nextCursor}'; no platform integration or Queue state has been changed.`,
  });
}

function activeAttemptRemovalDiagnostic(
  context: InstalledAdapterContext,
  serviceState: PlatformServiceState,
  status: StartupQueueStatus,
  blockers: StartupRemovalBlockers,
): QueueDiagnosticError {
  if ((blockers.executionHoldCount ?? 0) > 0) {
    return startupBlockerDiagnostic(
      context,
      serviceState,
      status,
      blockers,
      "remove",
    );
  }
  return new QueueDiagnosticError({
    code: "STARTUP_ACTIVE_ATTEMPTS",
    message: "Startup adapter removal is blocked while Attempts are active.",
    evidence: {
      ...serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        serviceState,
      ),
      daemonOwnerId: status.daemon.ownerId,
      daemonPid: status.daemon.pid,
      daemonStartedAt: status.daemon.startedAt,
      daemonProcessStartEvidence: status.daemon.processStartEvidence,
      activeAttemptCount: blockers.activeAttemptCount,
      activeAttempts: JSON.stringify(blockers.activeAttempts),
      hasMore: blockers.hasMore,
      ...(blockers.nextCursor === undefined
        ? {}
        : { nextCursor: blockers.nextCursor }),
    },
    nextAction:
      blockers.nextCursor === undefined
        ? "Inspect the listed Jobs and Attempts, wait for every active Attempt to finish or cancel it explicitly and wait for confirmed termination, then retry 'omqueue startup remove' without a cursor."
        : `Continue the same blocker inspection with 'omqueue startup remove --limit ${blockers.limit} --cursor ${blockers.nextCursor}'; no startup integration has been changed.`,
  });
}

export async function stopInstalledQueue(
  options: StartupStopOptions,
): Promise<StartupStopResult> {
  const context = installedAdapterContext(options, "stop");
  const command = options.command ?? {
    executable: process.execPath,
    arguments: [
      resolve(process.argv[1] ?? "dist/src/bin.js"),
      "daemon",
      "run",
      "--json",
    ],
  };
  const expectedManifest =
    context.adapter === "launchd"
      ? generateLaunchdManifest(command, context.environment)
      : generateSystemdUnit(command, context.environment);
  await requireMatchingManifest(context, expectedManifest, "stop");

  const serviceState = await inspectService(
    context.service,
    context.manifestPath,
    "stop",
  );
  if (
    !serviceState.loaded ||
    serviceState.state !== "running" ||
    serviceState.pid === undefined
  ) {
    throw new QueueDiagnosticError({
      code: "STARTUP_STOP_INVALID_STATE",
      message:
        "Startup stop requires a running installed adapter-owned Queue daemon.",
      evidence: serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        serviceState,
      ),
      nextAction:
        "Run 'omqueue startup status'; use 'omqueue startup start' only when background operation should resume.",
    });
  }
  let status: StartupQueueStatus;
  try {
    status = await (options.status ?? requestQueueStatus)(options.env);
  } catch (error) {
    if (!statusUnavailable(error)) throw error;
    throw new QueueDiagnosticError({
      code: "STARTUP_STOP_QUEUE_UNAVAILABLE",
      message:
        "The installed Queue daemon is unavailable, so active Attempts and Execution holds cannot be verified safely.",
      evidence: serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        serviceState,
      ),
      nextAction:
        "Restore the matching installed Queue protocol response without starting another daemon, then retry 'omqueue startup stop'.",
    });
  }
  if (serviceState.pid !== status.daemon.pid) {
    throw lifecycleForegroundDaemonDiagnostic(
      context,
      serviceState,
      status,
      "stop",
    );
  }
  const blockers = await (options.blockers ?? requestStartupStopPreflight)(
    options.env,
    status.daemon.ownerId,
    status.daemon.pid,
    options.limit ?? 50,
    options.cursor,
  );
  if ((blockers.blockerCount ?? blockers.activeAttemptCount) > 0) {
    throw startupBlockerDiagnostic(
      context,
      serviceState,
      status,
      blockers,
      "stop",
    );
  }
  if (!blockers.admissionPaused) {
    throw new Error("startup stop preflight did not pause admission");
  }

  const resumeAdmission = async (): Promise<void> => {
    await (options.cancelPreparation ?? requestStartupStopCancel)(
      options.env,
      status.daemon.ownerId,
      status.daemon.pid,
    );
  };
  const failBeforePlatformControl = async (
    error: unknown,
    observedService: PlatformServiceState,
    platformControlAttempted: boolean,
  ): Promise<never> => {
    try {
      await resumeAdmission();
    } catch (resumeError) {
      throw new QueueDiagnosticError(
        {
          code: "STARTUP_STOP_ADMISSION_RESUME_FAILED",
          message:
            "Startup stop failed before a verified service stop and Queue admission could not be resumed.",
          evidence: {
            ...serviceDiagnosticEvidence(
              context.service,
              context.manifestPath,
              observedService,
            ),
            stopErrorCode: isQueueDiagnosticError(error)
              ? error.diagnostic.code
              : "UNKNOWN",
            resumeErrorCode: isQueueDiagnosticError(resumeError)
              ? resumeError.diagnostic.code
              : "UNKNOWN",
            platformControlAttempted,
          },
          nextAction:
            "Restore the matching Queue response, verify admission and ownership, then retry 'omqueue startup stop' only if background operation should remain stopped.",
        },
        { cause: resumeError },
      );
    }
    throw error;
  };

  let ownershipFence = serviceState;
  try {
    ownershipFence = await inspectService(
      context.service,
      context.manifestPath,
      "stop",
    );
    if (
      !ownershipFence.loaded ||
      ownershipFence.state !== "running" ||
      ownershipFence.pid !== serviceState.pid
    ) {
      throw new QueueDiagnosticError({
        code: "STARTUP_DAEMON_CHANGED",
        message:
          "The installed service owner changed during Startup stop preparation.",
        evidence: {
          ...serviceDiagnosticEvidence(
            context.service,
            context.manifestPath,
            serviceState,
          ),
          observedServicePid: ownershipFence.pid ?? "none",
          observedServiceState: ownershipFence.state,
        },
        nextAction:
          "Inspect the refreshed Startup owner and retry 'omqueue startup stop' only after the installed service and Queue owner match again.",
      });
    }
    let queueFence: StartupQueueStatus;
    try {
      queueFence = await (options.status ?? requestQueueStatus)(options.env);
    } catch (error) {
      if (!statusUnavailable(error)) throw error;
      throw new QueueDiagnosticError({
        code: "STARTUP_STOP_QUEUE_UNAVAILABLE",
        message:
          "The Queue daemon became unavailable during Startup stop preparation.",
        evidence: serviceDiagnosticEvidence(
          context.service,
          context.manifestPath,
          ownershipFence,
        ),
        nextAction:
          "Restore the matching installed Queue response, verify ownership, then retry 'omqueue startup stop'.",
      });
    }
    if (
      queueFence.daemon.ownerId !== status.daemon.ownerId ||
      queueFence.daemon.pid !== status.daemon.pid ||
      queueFence.daemon.startedAt !== status.daemon.startedAt ||
      queueFence.daemon.processStartEvidence !==
        status.daemon.processStartEvidence
    ) {
      throw new QueueDiagnosticError({
        code: "STARTUP_DAEMON_CHANGED",
        message:
          "Queue daemon ownership changed during Startup stop preparation.",
        evidence: {
          expectedOwnerId: status.daemon.ownerId,
          expectedPid: status.daemon.pid,
          observedOwnerId: queueFence.daemon.ownerId,
          observedPid: queueFence.daemon.pid,
        },
        nextAction:
          "Inspect the refreshed Startup owner and retry 'omqueue startup stop' only after the installed service and Queue owner match again.",
      });
    }
    await requireMatchingManifest(context, expectedManifest, "stop");
  } catch (error) {
    await failBeforePlatformControl(error, ownershipFence, false);
  }

  try {
    if (context.service.platform === "launchd") {
      await controlService(
        "bootout",
        context.service,
        context.manifestPath,
        ownershipFence,
        "stop",
      );
    } else {
      await controlService(
        "disableStop",
        context.service,
        context.manifestPath,
        ownershipFence,
        "stop",
      );
    }
  } catch (error) {
    await failBeforePlatformControl(error, ownershipFence, true);
  }

  let stopped = ownershipFence;
  let verifiedStopped = false;
  const monotonicNow = options.monotonicNow ?? (() => performance.now());
  const sleep =
    options.sleep ??
    ((milliseconds: number) =>
      new Promise<void>((resolve) => setTimeout(resolve, milliseconds)));
  try {
    const deadline = monotonicNow() + STARTUP_STOP_TIMEOUT_MS;
    while (monotonicNow() < deadline) {
      const observation = await beforeDeadline(
        inspectService(context.service, context.manifestPath, "stop"),
        deadline,
        monotonicNow,
      );
      if (!observation.completed) break;
      stopped = observation.value;
      if (
        stopped.state !== "running" &&
        stopped.pid === undefined &&
        (context.service.platform === "launchd"
          ? !stopped.loaded
          : stopped.enabled !== true)
      ) {
        verifiedStopped = monotonicNow() < deadline;
        break;
      }
      // A different service owner is not the old daemon still terminating.
      if (stopped.pid !== undefined && stopped.pid !== ownershipFence.pid)
        break;
      const remaining = deadline - monotonicNow();
      if (remaining <= 0) break;
      const slept = await beforeDeadline(
        sleep(Math.min(STARTUP_STOP_POLL_MS, remaining)),
        deadline,
        monotonicNow,
      );
      if (!slept.completed) break;
    }
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "STARTUP_STOP_VERIFICATION_FAILED",
        message:
          "Platform stop control completed, but persistent stopped state could not be verified.",
        evidence: serviceDiagnosticEvidence(
          context.service,
          context.manifestPath,
          stopped,
        ),
        nextAction:
          "Inspect the identified owner-local platform service. Run 'omqueue startup start' to restore and verify the retained installation; retry 'omqueue startup stop' only after ownership matches again.",
      },
      { cause: error },
    );
  }
  if (!verifiedStopped) {
    throw new QueueDiagnosticError({
      code: "STARTUP_STOP_VERIFICATION_FAILED",
      message:
        "Platform control did not confirm persistent stopped Startup state.",
      evidence: {
        ...serviceDiagnosticEvidence(
          context.service,
          context.manifestPath,
          stopped,
        ),
        timeoutMs: STARTUP_STOP_TIMEOUT_MS,
        expectedServicePid: serviceState.pid,
      },
      nextAction:
        "Inspect the identified owner-local platform service. Run 'omqueue startup start' to restore and verify the retained installation; retry 'omqueue startup stop' only after ownership matches again.",
    });
  }
  try {
    await requireMatchingManifest(context, expectedManifest, "stop");
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "STARTUP_STOP_VERIFICATION_FAILED",
        message:
          "Platform stop control completed, but the retained Startup manifest could not be verified unchanged.",
        evidence: {
          ...serviceDiagnosticEvidence(
            context.service,
            context.manifestPath,
            stopped,
          ),
          manifestErrorCode: isQueueDiagnosticError(error)
            ? error.diagnostic.code
            : "UNKNOWN",
        },
        nextAction:
          "Restore or inspect the owner-private Startup manifest, run 'omqueue startup start' to verify the installation, and retry 'omqueue startup stop' only after ownership matches again.",
      },
      { cause: error },
    );
  }

  return {
    platform: context.service.platform,
    label: context.service.label,
    target: context.service.target,
    manifestPath: context.manifestPath,
    manifestRetained: true,
    service: { state: "stopped", previousPid: serviceState.pid },
    queue: {
      state: "stopped",
      ownerId: status.daemon.ownerId,
      pid: status.daemon.pid,
      startedAt: status.daemon.startedAt,
      processStartEvidence: status.daemon.processStartEvidence,
    },
    nextAction:
      "Run 'omqueue startup start' to re-enable, launch, and verify this same Queue installation.",
  };
}

async function removeManifest(
  context: InstalledAdapterContext,
  fileOperations: { readonly unlink: (path: string) => Promise<void> } = {
    unlink,
  },
): Promise<void> {
  try {
    await fileOperations.unlink(context.manifestPath);
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "STARTUP_MANIFEST_REMOVE_FAILED",
        message: `The stopped ${context.adapter} startup manifest could not be removed.`,
        evidence: {
          ...serviceDiagnosticEvidence(context.service, context.manifestPath),
          errorCode: isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN",
        },
        nextAction: `Resolve the filesystem error for ${JSON.stringify(context.manifestPath)}, run 'omqueue startup start' to restore a verified daemon, then retry 'omqueue startup remove'.`,
      },
      { cause: error },
    );
  }
}

export async function removeInstalledQueue(
  options: StartupRemoveOptions,
): Promise<StartupRemoveResult> {
  const context = installedAdapterContext(options, "remove");
  const manifest = await inspectManifest(context.manifestPath, context.adapter);
  if (manifest === undefined) {
    throw new QueueDiagnosticError({
      code: "STARTUP_ADAPTER_NOT_INSTALLED",
      message: "The OMQueue startup adapter is not installed.",
      evidence: serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
      ),
      nextAction:
        "No startup integration was removed; use 'omqueue daemon run' for foreground operation or 'omqueue startup start' to install the adapter.",
    });
  }
  const serviceState = await inspectService(
    context.service,
    context.manifestPath,
    "remove",
  );
  const statusFunction = options.status ?? requestQueueStatus;
  let status: StartupQueueStatus;
  try {
    status = await statusFunction(options.env);
  } catch (error) {
    if (!statusUnavailable(error)) throw error;
    throw new QueueDiagnosticError({
      code: "STARTUP_REMOVAL_QUEUE_UNAVAILABLE",
      message:
        "The installed Queue daemon is unavailable, so active Attempts cannot be verified safely.",
      evidence: serviceDiagnosticEvidence(
        context.service,
        context.manifestPath,
        serviceState,
      ),
      nextAction:
        "Run 'omqueue startup start' to restore a verified ready Queue daemon, then retry 'omqueue startup remove'.",
    });
  }
  if (serviceState.pid !== status.daemon.pid) {
    throw lifecycleForegroundDaemonDiagnostic(
      context,
      serviceState,
      status,
      "remove",
    );
  }
  const blockers = await (options.blockers ?? requestStartupRemovalPreflight)(
    options.env,
    status.daemon.ownerId,
    status.daemon.pid,
    options.limit ?? 50,
    options.cursor,
  );
  if (blockers.activeAttemptCount > 0) {
    throw activeAttemptRemovalDiagnostic(
      context,
      serviceState,
      status,
      blockers,
    );
  }
  if (!blockers.admissionPaused) {
    throw new Error("startup removal preflight did not pause admission");
  }

  const cancelPreparation = async (): Promise<void> => {
    await (options.cancelPreparation ?? requestStartupRemovalCancel)(
      options.env,
      status.daemon.ownerId,
      status.daemon.pid,
    ).catch(() => undefined);
  };

  let stopped: PlatformServiceState;
  try {
    if (context.service.platform === "launchd") {
      await controlService(
        "bootout",
        context.service,
        context.manifestPath,
        serviceState,
        "remove",
      );
    } else {
      await controlService(
        "disableStop",
        context.service,
        context.manifestPath,
        serviceState,
        "remove",
      );
    }
    stopped = await inspectService(
      context.service,
      context.manifestPath,
      "remove",
    );
    if (
      stopped.state === "running" ||
      stopped.pid !== undefined ||
      (context.service.platform === "systemd" && stopped.enabled === true)
    ) {
      throw new QueueDiagnosticError({
        code: "STARTUP_SERVICE_STOP_FAILED",
        message: `${context.adapter} did not confirm that the OMQueue startup service stopped.`,
        evidence: serviceDiagnosticEvidence(
          context.service,
          context.manifestPath,
          stopped,
        ),
        nextAction:
          context.adapter === "launchd"
            ? `Run '/bin/launchctl print ${context.service.target}', resolve the stop failure, then retry 'omqueue startup remove'.`
            : `Run '/usr/bin/systemctl --user status ${context.service.target} --no-pager', resolve the stop failure, then retry 'omqueue startup remove'.`,
      });
    }
  } catch (error) {
    await cancelPreparation();
    throw error;
  }

  await removeManifest(context, options.manifestFileOperations);
  if (context.service.platform === "systemd") {
    try {
      await controlService(
        "reload",
        context.service,
        context.manifestPath,
        stopped,
        "remove",
      );
    } catch (error) {
      if (!isQueueDiagnosticError(error)) throw error;
      throw new QueueDiagnosticError(
        {
          ...error.diagnostic,
          nextAction: `Run '/usr/bin/systemctl --user daemon-reload' as the installation user, confirm ${context.service.target} is absent, and if cleanup cannot be confirmed run 'omqueue startup start' followed by 'omqueue startup remove'.`,
        },
        { cause: error },
      );
    }
  }
  const previousPid = serviceState.pid;
  if (previousPid === undefined) {
    throw new Error("verified startup service PID became unavailable");
  }
  return {
    platform: context.service.platform,
    label: context.service.label,
    target: context.service.target,
    manifestPath: context.manifestPath,
    manifestRemoved: true,
    service: { state: "stopped", previousPid },
    queue: {
      state: "stopped",
      ownerId: status.daemon.ownerId,
      pid: status.daemon.pid,
      startedAt: status.daemon.startedAt,
      processStartEvidence: status.daemon.processStartEvidence,
    },
  };
}
