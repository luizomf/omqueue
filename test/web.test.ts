import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import {
  chmod,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { request, type IncomingHttpHeaders } from "node:http";
import { createServer as createNetServer } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { isDeepStrictEqual } from "node:util";
import { Script } from "node:vm";
import { test, type TestContext } from "node:test";
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import {
  observeStartupStatus,
  removeInstalledQueue,
  restartInstalledQueue,
  startInstalledQueue,
  stopInstalledQueue,
  type PlatformServiceState,
  type StartupStartResult,
  type StartupStatusResult,
  type StartupStopResult,
  type SystemdStartupService,
} from "../src/startup.js";
import { runLocalWebConsole } from "../src/web.js";
import { runForegroundDaemon } from "../src/daemon.js";
import type { ClaimedAttempt } from "../src/definition-store.js";
import {
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "../src/diagnostic.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  DEFAULT_HOST_CONFIGURATION,
  type HostConfiguration,
} from "../src/host-config.js";
import {
  ensureOutputArtifactDirectory,
  outputArtifactPath,
} from "../src/output.js";
import {
  PROTOCOL_FRAME_BYTES,
  requestQueueDefinitionApply,
  requestQueueDefinitionArchive,
  requestQueueDefinitionDisable,
  requestQueueDefinitionEnable,
  requestQueueDefinitionInspect,
  requestQueueDefinitionScheduleReferences,
  requestQueueEventCatchUp,
  requestQueueJobInspect,
  requestQueueJobList,
  requestQueueJobRetry,
  requestQueueScheduleApply,
  requestQueueScheduleArchive,
  requestQueueScheduleDisable,
  requestQueueScheduleEnable,
  requestQueueScheduleInspect,
  requestQueueScheduleRestore,
  requestQueueStatus,
  requestQueueTrigger,
  requestStartupRemovalPreflight,
} from "../src/protocol.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

class ControlledClock {
  #utc = Date.now();
  #monotonic = 0;

  now(): Date {
    return new Date(this.#utc);
  }

  monotonicNow(): number {
    return this.#monotonic;
  }

  advance(milliseconds: number): void {
    this.#utc += milliseconds;
    this.#monotonic += milliseconds;
  }
}

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly configFile: string;
  readonly databasePath: string;
}

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

interface RunningCommand {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
}

interface HttpResult {
  readonly statusCode: number;
  readonly headers: IncomingHttpHeaders;
  readonly body: string;
}

interface PausedHttpStream {
  readonly response: import("node:http").IncomingMessage;
  resume(): void;
  result(): Promise<HttpResult>;
  close(): Promise<void>;
}

class BrowserTestElement {
  readonly dataset: Record<string, string> = {};
  readonly attributes = new Map<string, string>();
  readonly children: BrowserTestElement[] = [];
  private parent?: BrowserTestElement;
  private readonly listeners = new Map<string, () => void>();
  hidden = false;
  disabled = false;
  readOnly = false;
  checked = false;
  textContent = "";
  modalOpen = false;
  value = "";
  dateTime = "";
  title = "";
  href = "";
  className = "";
  type = "";

  setAttribute(name: string, value: string): void {
    this.attributes.set(name, value);
  }
  removeAttribute(name: string): void {
    this.attributes.delete(name);
  }
  replaceChildren(...children: BrowserTestElement[]): void {
    this.children.splice(0, this.children.length);
    this.append(...children);
  }
  append(...children: BrowserTestElement[]): void {
    for (const child of children) child.parent = this;
    this.children.push(...children);
  }
  remove(): void {
    if (this.parent)
      this.parent.children.splice(this.parent.children.indexOf(this), 1);
  }
  addEventListener(name: string, listener: () => void): void {
    this.listeners.set(name, listener);
  }
  click(): void {
    this.listeners.get("click")?.();
  }
  focus(): void {}
  reset(): void {}
  scrollIntoView(): void {}
  showModal(): void {
    this.modalOpen = true;
  }
  close(): void {
    this.modalOpen = false;
  }
}

function jobBrowserFixture(scriptBody: string) {
  const marker = '  dashboardView.hidden = currentRoute !== "dashboard";';
  assert.ok(scriptBody.includes(marker));
  const elements = new Map<string, BrowserTestElement>();
  const element = (id: string): BrowserTestElement => {
    let current = elements.get(id);
    if (!current) elements.set(id, (current = new BrowserTestElement()));
    return current;
  };
  const selectors = new Map<string, BrowserTestElement[]>();
  class OutputSource {
    static instances: OutputSource[] = [];
    readonly listeners = new Map<string, (event: { data: string }) => void>();
    closed = false;
    constructor(readonly path: string) {
      OutputSource.instances.push(this);
    }
    addEventListener(
      name: string,
      listener: (event: { data: string }) => void,
    ) {
      this.listeners.set(name, listener);
    }
    close() {
      this.closed = true;
    }
    emit(name: string, data: unknown) {
      this.listeners.get(name)?.({ data: JSON.stringify(data) });
    }
  }
  let fetchHandler = async (
    _path: string,
    _body?: string,
  ): Promise<unknown> => {
    throw new Error("Unexpected browser fetch");
  };
  let identity = 0;
  const timers: Array<() => void> = [];
  const context: Record<string, unknown> = {
    document: {
      getElementById: element,
      createElement: () => new BrowserTestElement(),
      querySelectorAll: (selector: string) => selectors.get(selector) ?? [],
    },
    location: { pathname: "/console/jobs" },
    crypto: {
      randomUUID: () =>
        `a0000000-0000-4000-8000-${String(++identity).padStart(12, "0")}`,
    },
    URLSearchParams,
    EventSource: OutputSource,
    setTimeout: (callback: () => void) => timers.push(callback),
    fetch: async (path: string, options?: { body?: string }) => {
      const body = await fetchHandler(path, options?.body);
      return { ok: true, json: async () => body };
    },
  };
  new Script(
    scriptBody.replace(
      marker,
      `  globalThis.jobBrowserTest = { loadJob, loadJobs, loadSchedules, openCancellation, submitCancellation, openRecovery, submitRecovery, startOutput };\n  return;\n${marker}`,
    ),
  ).runInNewContext(context);
  return {
    api: context.jobBrowserTest as {
      loadJob(jobId: string, button?: BrowserTestElement): Promise<void>;
      loadJobs(cursor?: string): Promise<void>;
      loadSchedules(cursor?: string): Promise<void>;
      openCancellation(): void;
      submitCancellation(): Promise<void>;
      openRecovery(action: string): void;
      submitRecovery(): Promise<void>;
      startOutput(): void;
    },
    element,
    selectors,
    sources: OutputSource.instances,
    timers,
    setFetch(handler: typeof fetchHandler) {
      fetchHandler = handler;
    },
  };
}

function browserJob(jobId: string, state = "queued") {
  return {
    ok: true,
    observedAt: "2030-01-01T00:00:00.000Z",
    inspection: {
      job: {
        jobId,
        state,
        label: jobId,
        createdAt: "2030-01-01T00:00:00.000Z",
      },
      snapshot: { definition: {}, triggerInput: {} },
      attempts: [],
    },
  };
}

interface RecoveryBrowserTestApi {
  setInspection(inspection: unknown): void;
  openRecovery(action: "retry" | "release_hold"): void;
  submitRecovery(): Promise<void>;
  jobAction(job: unknown, inspection?: unknown): string;
  pendingIntent():
    | {
        readonly action: "retry" | "release_hold";
        readonly interactionId: string;
        readonly jobId: string;
      }
    | undefined;
}

function recoveryBrowserFixture(scriptBody: string): {
  readonly api: RecoveryBrowserTestApi;
  readonly elements: Map<string, BrowserTestElement>;
  setFetch(handler: () => Promise<unknown>): void;
} {
  const marker = '  dashboardView.hidden = currentRoute !== "dashboard";';
  assert.equal(scriptBody.includes(marker), true);
  const instrumented = scriptBody.replace(
    marker,
    `  globalThis.recoveryBrowserTest = {
    setInspection(inspection) { selectedInspection = inspection; renderRecoveryChoices(inspection); },
    openRecovery,
    submitRecovery,
    jobAction,
    pendingIntent() { return pendingRecoveryIntent; }
  };
  return;
${marker}`,
  );
  const elements = new Map<string, BrowserTestElement>();
  const element = (id: string): BrowserTestElement => {
    const existing = elements.get(id);
    if (existing !== undefined) return existing;
    const created = new BrowserTestElement();
    elements.set(id, created);
    return created;
  };
  const identifiers = [
    "a5f783af-2f3c-4ddf-975c-8d18402ea344",
    "b6f783af-2f3c-4ddf-975c-8d18402ea355",
    "c7f783af-2f3c-4ddf-975c-8d18402ea366",
  ];
  let fetchHandler = async (): Promise<unknown> => {
    throw new Error("Unexpected browser fetch.");
  };
  const context: Record<string, unknown> = {
    document: {
      getElementById: (id: string) => element(id),
    },
    location: { pathname: "/console/jobs" },
    crypto: {
      randomUUID: () => {
        const identity = identifiers.shift();
        assert.ok(identity !== undefined);
        return identity;
      },
    },
    fetch: () => fetchHandler(),
  };
  new Script(instrumented).runInNewContext(context);
  return {
    api: context.recoveryBrowserTest as RecoveryBrowserTestApi,
    elements,
    setFetch(handler): void {
      fetchHandler = handler;
    },
  };
}

interface ScheduleLifecycleBrowserTestApi {
  setSchedule(schedule: Readonly<Record<string, unknown>>): void;
  renderResult(result: Readonly<Record<string, unknown>>): void;
  clearDetail(message: string): void;
  selectedScheduleId(): string | undefined;
}

function scheduleLifecycleBrowserFixture(scriptBody: string): {
  readonly api: ScheduleLifecycleBrowserTestApi;
  readonly elements: Map<string, BrowserTestElement>;
} {
  const marker = '  dashboardView.hidden = currentRoute !== "dashboard";';
  assert.equal(scriptBody.includes(marker), true);
  const instrumented = scriptBody.replace(
    marker,
    `  globalThis.scheduleLifecycleBrowserTest = {
    setSchedule(schedule) { selectedScheduleInspection = schedule; renderScheduleLifecycle(schedule); },
    renderResult: renderScheduleLifecycleResult,
    clearDetail: clearScheduleDetailEvidence,
    selectedScheduleId() { return selectedScheduleInspection?.scheduleId; }
  };
  return;
${marker}`,
  );
  const elements = new Map<string, BrowserTestElement>();
  const element = (id: string): BrowserTestElement => {
    const existing = elements.get(id);
    if (existing !== undefined) return existing;
    const created = new BrowserTestElement();
    elements.set(id, created);
    return created;
  };
  const context: Record<string, unknown> = {
    document: {
      getElementById: (id: string) => element(id),
    },
    location: { pathname: "/console/schedules" },
    crypto: { randomUUID: () => "a0000000-0000-4000-8000-000000000001" },
    fetch: async () => {
      throw new Error("Unexpected browser fetch.");
    },
  };
  new Script(instrumented).runInNewContext(context);
  return {
    api: context.scheduleLifecycleBrowserTest as ScheduleLifecycleBrowserTestApi,
    elements,
  };
}

interface ScheduleEditorBrowserTestApi {
  open(schedule?: unknown, definition?: unknown): void;
  load(scheduleId: string): Promise<void>;
  openSelected(): void;
  save(): Promise<void>;
  editCommand(): void;
  raw(): void;
  guided(): void;
  changeDefinition(): void;
  addArgument(value?: string): void;
}

function scheduleEditorControl(tag: string): BrowserTestElement {
  const element = new BrowserTestElement();
  let value = "";
  Object.defineProperty(element, "value", {
    get: () => value,
    set: (next: string) => {
      value =
        tag === "input"
          ? next.replace(/[\r\n]/gu, "")
          : tag === "textarea"
            ? next.replace(/\r\n?/gu, "\n")
            : next;
    },
  });
  return element;
}

function scheduleEditorBrowserFixture(
  scriptBody: string,
  fetchHandler: (path: string, body?: string) => Promise<HttpResult>,
): {
  api: ScheduleEditorBrowserTestApi;
  element(id: string): BrowserTestElement;
  drain(): Promise<void>;
} {
  const marker = '  dashboardView.hidden = currentRoute !== "dashboard";';
  assert.ok(scriptBody.includes(marker));
  const instrumented = scriptBody.replace(
    marker,
    `  globalThis.scheduleEditorTest = {
      open: openScheduleEditor, save: applyScheduleFromEditor, load: loadSchedule,
      openSelected() { openScheduleEditor(selectedScheduleInspection, selectedScheduleDefinition); },
      editCommand() { syncScheduleCommand(); },
      raw() { setScheduleInputMode(false); },
      guided() { setScheduleInputMode(true); },
      changeDefinition() { changeScheduleCommandDefinition(); },
      addArgument(value) { addScheduleCommandArgument(value); syncScheduleCommand(); }
    };\n  return;\n${marker}`,
  );
  const elements = new Map<string, BrowserTestElement>();
  const element = (id: string): BrowserTestElement => {
    let current = elements.get(id);
    if (current === undefined) {
      current = scheduleEditorControl(
        [
          "schedule-command-executable",
          "schedule-command-cwd",
          "schedule-editor-label",
        ].includes(id)
          ? "input"
          : "textarea",
      );
      if (id === "schedule-editor-definition") {
        const select = current;
        let selected = "";
        Object.defineProperty(select, "value", {
          get: () =>
            select.children.find((option) => option.value === selected)
              ?.value ??
            select.children[0]?.value ??
            "",
          set: (value: string) => {
            selected = value;
          },
        });
      }
      elements.set(id, current);
    }
    return current;
  };
  const pending = new Set<Promise<unknown>>();
  let identity = 0;
  const context: Record<string, unknown> = {
    document: {
      getElementById: element,
      createElement: scheduleEditorControl,
      querySelectorAll: () => [],
    },
    location: { pathname: "/console/schedules" },
    crypto: {
      randomUUID: () =>
        `a0000000-0000-4000-8000-${String(++identity).padStart(12, "0")}`,
    },
    URLSearchParams,
    fetch: (path: string, options?: { body?: string }) => {
      const response = fetchHandler(path, options?.body).then((result) => ({
        ok: result.statusCode === 200,
        json: async () => JSON.parse(result.body) as unknown,
      }));
      pending.add(response);
      void response.then(
        () => pending.delete(response),
        () => pending.delete(response),
      );
      return response;
    },
  };
  new Script(instrumented).runInNewContext(context);
  return {
    api: context.scheduleEditorTest as ScheduleEditorBrowserTestApi,
    element,
    async drain() {
      do {
        await Promise.all([...pending]);
        await new Promise<void>((resolve) => setImmediate(resolve));
      } while (pending.size > 0);
    },
  };
}

interface TriggerBrowserTestApi {
  submitQuickRun(): Promise<void>;
  startNewQuickRun(): void;
  pendingQuickRunIntent(): Readonly<Record<string, unknown>> | undefined;
  submitTrigger(cursor?: string): Promise<void>;
  startNewTrigger(): void;
  loadRunDefinitions(cursor?: string): Promise<void>;
  pendingIntent():
    | {
        readonly interactionId: string;
        readonly definitionId: string;
        readonly inputDocument: string;
        readonly label?: string;
      }
    | undefined;
}

function triggerBrowserFixture(scriptBody: string): {
  readonly api: TriggerBrowserTestApi;
  readonly elements: Map<string, BrowserTestElement>;
  readonly requests: Array<{ readonly path: string; readonly body: string }>;
  readonly quickRunArguments: BrowserTestElement[];
  setFetch(
    handler: (
      path: string,
      body?: string,
    ) => Promise<Readonly<Record<string, unknown>>>,
  ): void;
  readonly confirmations: string[];
  confirmNewRequest(allow: boolean): void;
} {
  const marker = '  dashboardView.hidden = currentRoute !== "dashboard";';
  assert.equal(scriptBody.includes(marker), true);
  const instrumented = scriptBody.replace(
    marker,
    `  globalThis.triggerBrowserTest = {
    submitQuickRun: submitQuickRunIntent,
    startNewQuickRun,
    pendingQuickRunIntent() { return pendingQuickRunIntent; },
    submitTrigger,
    startNewTrigger,
    loadRunDefinitions,
    pendingIntent() { return pendingTriggerIntent; }
  };
  return;
${marker}`,
  );
  const elements = new Map<string, BrowserTestElement>();
  const element = (id: string): BrowserTestElement => {
    const existing = elements.get(id);
    if (existing !== undefined) return existing;
    const created = new BrowserTestElement();
    elements.set(id, created);
    return created;
  };
  const requests: Array<{ readonly path: string; readonly body: string }> = [];
  const quickRunArguments: BrowserTestElement[] = [];
  let fetchHandler = async (
    _path: string,
    _body?: string,
  ): Promise<Readonly<Record<string, unknown>>> => {
    throw new Error("Unexpected Trigger browser fetch.");
  };
  const confirmations: string[] = [];
  let allowNew = false;
  const context: Record<string, unknown> = {
    confirm: (message: string) => {
      confirmations.push(message);
      return allowNew;
    },
    document: {
      getElementById: (id: string) => element(id),
      createElement: () => new BrowserTestElement(),
      querySelectorAll: (selector: string) =>
        selector === ".quick-run-argument" ? quickRunArguments : [],
    },
    location: { pathname: "/console/run" },
    crypto: {
      randomUUID: (() => {
        const identities = [
          "a4000000-0000-4000-8000-000000000001",
          "b4000000-0000-4000-8000-000000000002",
          "ca000000-0000-4000-8000-000000000001",
          "ca000000-0000-4000-8000-000000000001",
        ];
        return () => {
          const identity = identities.shift();
          assert.ok(identity !== undefined);
          return identity;
        };
      })(),
    },
    fetch: async (path: string, options?: { readonly body?: string }) => {
      requests.push({ path, body: options?.body ?? "" });
      const body = await fetchHandler(path, options?.body);
      return {
        ok: body.ok === true,
        json: async () => body,
      };
    },
    URLSearchParams,
  };
  new Script(instrumented).runInNewContext(context);
  for (const id of [
    "quick-run-executable",
    "quick-run-cwd",
    "quick-run-stdin",
    "quick-run-label",
    "quick-run-concurrency",
    "quick-run-timing",
    "quick-run-at",
    "quick-run-at-field",
    "quick-run-relative-field",
    "quick-run-delay",
    "quick-run-delay-unit",
    "quick-run-cron",
    "quick-run-cron-field",
    "quick-run-zone",
    "quick-run-late-policy",
    "quick-run-enable",
    "quick-run-schedule-options",
    "quick-run-preview",
    "quick-run-preview-time",
    "quick-run-form",
    "quick-run-fields",
    "quick-run-bound",
    "quick-run-destination",
    "quick-run-submit",
    "quick-run-new",
    "quick-run-error",
    "quick-run-result",
    "quick-run-evidence",
    "trigger-definition",
    "trigger-input",
    "trigger-label",
    "trigger-form",
    "trigger-submit",
    "trigger-next",
    "trigger-new",
    "trigger-result",
    "trigger-findings",
    "trigger-evidence",
    "trigger-input-error",
    "trigger-label-error",
    "trigger-definition-loading",
    "trigger-definition-error",
    "trigger-definition-empty",
    "trigger-definitions-next",
    "trigger-definition-evidence",
    "run-definitions-observed-at",
  ]) {
    element(id);
  }
  return {
    api: context.triggerBrowserTest as TriggerBrowserTestApi,
    elements,
    requests,
    quickRunArguments,
    confirmations,
    confirmNewRequest(allow) {
      allowNew = allow;
    },
    setFetch(handler): void {
      fetchHandler = handler;
    },
  };
}

interface DefinitionBrowserTestApi {
  loadDefinition(definitionId: string, revision?: number): Promise<void>;
  setLifecycle(definition: unknown): void;
  renderLifecycleResult(result: unknown): void;
  loadMoreReadiness(): Promise<void>;
  loadMoreReferences(): Promise<void>;
  loadMoreRevisions(): Promise<void>;
  applyDefinition(cursor?: string): Promise<void>;
  fillDefinitionEditor(definition: unknown): void;
  pendingApply():
    { readonly interactionId: string; readonly cursor?: string } | undefined;
}

function definitionBrowserFixture(scriptBody: string): {
  readonly api: DefinitionBrowserTestApi;
  readonly elements: Map<string, BrowserTestElement>;
  setFetch(
    handler: (path: string) => Promise<Readonly<Record<string, unknown>>>,
  ): void;
} {
  const marker = '  dashboardView.hidden = currentRoute !== "dashboard";';
  assert.equal(scriptBody.includes(marker), true);
  const instrumented = scriptBody.replace(
    marker,
    `  globalThis.definitionBrowserTest = {
    loadDefinition,
    setLifecycle(definition) { selectedDefinitionInspection = definition; renderDefinitionLifecycle(definition); },
    renderLifecycleResult: renderDefinitionLifecycleResult,
    loadMoreReadiness: loadMoreDefinitionReadiness,
    loadMoreReferences: loadMoreDefinitionReferences,
    loadMoreRevisions: loadMoreDefinitionRevisions,
    applyDefinition,
    fillDefinitionEditor,
    pendingApply() { return pendingDefinitionApply; }
  };
  return;
${marker}`,
  );
  const elements = new Map<string, BrowserTestElement>();
  const element = (id: string): BrowserTestElement => {
    const existing = elements.get(id);
    if (existing !== undefined) return existing;
    const created = new BrowserTestElement();
    elements.set(id, created);
    return created;
  };
  let fetchHandler = async (
    path: string,
  ): Promise<Readonly<Record<string, unknown>>> => {
    throw new Error(`Unexpected browser fetch: ${path}`);
  };
  const interactionIds = [
    "d8f783af-2f3c-4ddf-975c-8d18402ea377",
    "e9f783af-2f3c-4ddf-975c-8d18402ea388",
    "f9f783af-2f3c-4ddf-975c-8d18402ea399",
  ];
  const context: Record<string, unknown> = {
    document: {
      getElementById: (id: string) => element(id),
      createElement: () => new BrowserTestElement(),
      querySelectorAll: () => [],
    },
    location: { pathname: "/console/definitions" },
    crypto: {
      randomUUID: () => {
        const identity = interactionIds.shift();
        assert.ok(identity !== undefined);
        return identity;
      },
    },
    fetch: async (path: string) => {
      const body = await fetchHandler(path);
      return {
        ok: body.ok !== false,
        json: async () => body,
      };
    },
    URLSearchParams,
  };
  new Script(instrumented).runInNewContext(context);
  return {
    api: context.definitionBrowserTest as DefinitionBrowserTestApi,
    elements,
    setFetch(handler): void {
      fetchHandler = handler;
    },
  };
}

function deferred<T>(): {
  readonly promise: Promise<T>;
  resolve(value: T): void;
} {
  let resolvePromise: ((value: T) => void) | undefined;
  const promise = new Promise<T>((resolve) => {
    resolvePromise = resolve;
  });
  return {
    promise,
    resolve(value): void {
      assert.ok(resolvePromise !== undefined);
      resolvePromise(value);
    },
  };
}

interface DashboardProjection {
  readonly phase: "loading" | "current" | "stale" | "unavailable";
  readonly status: null | {
    readonly overall: { readonly health: string; readonly observedAt: string };
    readonly daemon: { readonly ownerId: string };
    readonly recovery: { readonly health: string; readonly observedAt: string };
    readonly storage: { readonly health: string; readonly observedAt: string };
    readonly queueDepth: {
      readonly health: string;
      readonly observedAt: string;
      readonly byState: Readonly<Record<string, number | null>>;
    };
    readonly deadLetters: {
      readonly health: string;
      readonly observedAt: string;
      readonly count: number | null;
    };
    readonly capacity: {
      readonly health: string;
      readonly observedAt: string;
      readonly configured: number;
      readonly used: number | null;
      readonly available: number | null;
    };
    readonly durableRecords: {
      readonly counts: null | { readonly definitions: number };
    };
  };
  readonly synchronization: {
    readonly reason: string;
    readonly observedAt: string;
    readonly startedAt: string;
    readonly completedAt?: string;
    readonly confirmedCursor?: string;
    readonly pendingCursor?: string;
    readonly sourceOwnerId?: string;
    readonly replayedThroughSequence?: number;
    readonly catchUpLimit?: number;
    readonly catchUpPages?: number;
    readonly resynchronizedFor?: string;
    readonly resynchronizationStartedAt?: string;
    readonly resynchronizationCompletedAt?: string;
    readonly previousSourceOwnerId?: string;
    readonly diagnostic?: {
      readonly code: string;
      readonly evidence: Readonly<Record<string, unknown>>;
      readonly nextAction: string;
    };
    readonly discontinuity?: {
      readonly code: string;
      readonly evidence: Readonly<Record<string, unknown>>;
      readonly nextAction: string;
    };
  };
}

interface DashboardStream {
  next(
    predicate: (projection: DashboardProjection) => boolean,
    description: string,
  ): Promise<DashboardProjection>;
  pause(): void;
  resume(): void;
  close(): Promise<void>;
}

async function runCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return await new Promise((resolve, reject) => {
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
    child.once("close", (code) => resolve({ code, stdout, stderr }));
  });
}

function startCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): RunningCommand {
  const child = spawn(process.execPath, [cliPath, ...args], {
    env,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const output = { stdout: "", stderr: "" };
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => (output.stdout += chunk));
  child.stderr.on("data", (chunk: string) => (output.stderr += chunk));
  return { child, output };
}

async function waitForOutput(
  command: RunningCommand,
  pattern: RegExp,
  description: string,
): Promise<RegExpMatchArray> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    const match = command.output.stdout.match(pattern);
    if (match !== null) return match;
    if (command.child.exitCode !== null || command.child.signalCode !== null) {
      throw new Error(
        `${description} exited before readiness: ${command.output.stderr}`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(
    `${description} did not become ready: ${command.output.stderr}`,
  );
}

async function stopCommand(command: RunningCommand): Promise<void> {
  if (command.child.exitCode !== null || command.child.signalCode !== null) {
    return;
  }
  command.child.kill("SIGTERM");
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      command.child.kill("SIGKILL");
      reject(
        new Error(`attached command did not stop: ${command.output.stderr}`),
      );
    }, 5_000);
    command.child.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function createInstallation(
  prefix = "omqueue-web-test-",
  eventCount?: number,
  mutate?: (configuration: HostConfiguration) => void,
): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), prefix));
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
  const document = join(root, "host.json");
  const configuration = structuredClone(
    DEFAULT_HOST_CONFIGURATION,
  ) as HostConfiguration;
  if (eventCount !== undefined) {
    (configuration.retention as { eventCount: number }).eventCount = eventCount;
  }
  mutate?.(configuration);
  await writeFile(document, JSON.stringify(configuration), "utf8");
  const applied = await runCommand(
    ["config", "apply", document, "--json"],
    env,
  );
  assert.equal(applied.code, 0, applied.stderr);
  return {
    root,
    env,
    configFile: join(configHome, "omqueue", "config.json"),
    databasePath: join(stateHome, "omqueue", "queue.sqlite3"),
  };
}

async function disconnectHttpStream(
  url: URL,
  headers: Readonly<Record<string, string>>,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const outbound = request(url, { headers, agent: false }, (response) => {
      response.once("data", () => {
        outbound.destroy();
        response.destroy();
      });
      response.once("close", resolve);
      response.once("error", (error) => {
        if ((error as NodeJS.ErrnoException).code === "ECONNRESET") resolve();
        else reject(error);
      });
    });
    outbound.once("error", (error) => {
      if ((error as NodeJS.ErrnoException).code === "ECONNRESET") resolve();
      else reject(error);
    });
    outbound.end();
  });
}

async function openPausedHttpStream(
  url: URL,
  headers: Readonly<Record<string, string>>,
): Promise<PausedHttpStream> {
  return await new Promise((resolve, reject) => {
    const outbound = request(url, { headers, agent: false });
    outbound.once("error", reject);
    outbound.once("response", (response) => {
      const chunks: Buffer[] = [];
      let resultResolve!: (result: HttpResult) => void;
      let resultReject!: (error: Error) => void;
      const result = new Promise<HttpResult>((resolveResult, rejectResult) => {
        resultResolve = resolveResult;
        resultReject = rejectResult;
      });
      response.on("data", (chunk: Buffer) => chunks.push(chunk));
      response.once("error", resultReject);
      response.once("end", () =>
        resultResolve({
          statusCode: response.statusCode ?? 0,
          headers: response.headers,
          body: Buffer.concat(chunks).toString("utf8"),
        }),
      );
      response.pause();
      resolve({
        response,
        resume: () => response.resume(),
        result: async () => await result,
        close: async () => {
          if (response.destroyed) return;
          await new Promise<void>((resolveClose) => {
            response.once("close", resolveClose);
            outbound.destroy();
            response.destroy();
          });
        },
      });
    });
    outbound.end();
  });
}

async function httpRequest(
  url: URL | string,
  options: {
    readonly method?: string;
    readonly headers?: Readonly<Record<string, string>>;
    readonly body?: string | Uint8Array;
  } = {},
): Promise<HttpResult> {
  return await new Promise((resolve, reject) => {
    const outbound = request(
      url,
      {
        method: options.method ?? "GET",
        headers: options.headers,
        agent: false,
      },
      (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk: Buffer) => chunks.push(chunk));
        response.once("error", reject);
        response.once("end", () =>
          resolve({
            statusCode: response.statusCode ?? 0,
            headers: response.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          }),
        );
      },
    );
    outbound.once("error", reject);
    outbound.end(options.body);
  });
}

async function openDashboardStream(
  pageUrl: URL,
  cookie: string,
): Promise<DashboardStream> {
  const streamUrl = new URL("events", pageUrl);
  return await new Promise((resolve, reject) => {
    const outbound = request(
      streamUrl,
      {
        headers: {
          Accept: "text/event-stream",
          Cookie: cookie,
          Origin: pageUrl.origin,
          "Sec-Fetch-Site": "same-origin",
        },
        agent: false,
      },
      (response) => {
        assert.equal(response.statusCode, 200);
        assert.match(
          String(response.headers["content-type"] ?? ""),
          /^text\/event-stream/u,
        );
        let buffered = "";
        const projections: DashboardProjection[] = [];
        const waiters: Array<{
          readonly predicate: (projection: DashboardProjection) => boolean;
          readonly resolve: (projection: DashboardProjection) => void;
        }> = [];
        const deliver = (projection: DashboardProjection): void => {
          const waiterIndex = waiters.findIndex(({ predicate }) =>
            predicate(projection),
          );
          if (waiterIndex === -1) {
            projections.push(projection);
            return;
          }
          waiters.splice(waiterIndex, 1)[0]?.resolve(projection);
        };
        response.setEncoding("utf8");
        response.on("data", (chunk: string) => {
          buffered += chunk;
          for (;;) {
            const boundary = buffered.indexOf("\n\n");
            if (boundary === -1) break;
            const frame = buffered.slice(0, boundary);
            buffered = buffered.slice(boundary + 2);
            const data = frame
              .split("\n")
              .filter((line) => line.startsWith("data: "))
              .map((line) => line.slice(6))
              .join("\n");
            if (data !== "") {
              deliver(JSON.parse(data) as DashboardProjection);
            }
          }
        });
        response.once("error", reject);
        resolve({
          next: async (predicate, description) => {
            const queuedIndex = projections.findIndex(predicate);
            if (queuedIndex !== -1) {
              return projections.splice(
                queuedIndex,
                1,
              )[0] as DashboardProjection;
            }
            return await new Promise<DashboardProjection>(
              (resolveProjection, rejectProjection) => {
                const timer = setTimeout(() => {
                  rejectProjection(new Error(`${description} did not appear`));
                }, 8_000);
                waiters.push({
                  predicate,
                  resolve: (projection) => {
                    clearTimeout(timer);
                    resolveProjection(projection);
                  },
                });
              },
            );
          },
          pause: () => response.pause(),
          resume: () => response.resume(),
          close: async () => {
            if (response.destroyed) return;
            await new Promise<void>((resolveClose) => {
              response.once("close", resolveClose);
              outbound.destroy();
              response.destroy();
            });
          },
        });
      },
    );
    outbound.once("error", reject);
    outbound.end();
  });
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

function executableDefinitionDocument(
  script: string,
  options: {
    readonly concurrencyKey?: string;
    readonly attemptOutputBytes?: number;
    readonly maxAttempts?: number;
  } = {},
) {
  return parseDefinitionApplyPayload({
    command: {
      executable: process.execPath,
      arguments: ["-e", script],
      workingDirectory: tmpdir(),
    },
    triggerInputSchema: true,
    resourceLimits: {
      triggerInputBytes: 1024,
      attemptOutputBytes: options.attemptOutputBytes ?? 2048,
      resultArtifactBytes: 4096,
    },
    retryPolicy: { maxAttempts: options.maxAttempts ?? 1 },
    ...(options.concurrencyKey === undefined
      ? {}
      : { concurrencyKey: options.concurrencyKey }),
  });
}

async function waitForJobState(
  env: NodeJS.ProcessEnv,
  jobId: string,
  state: string,
): Promise<Awaited<ReturnType<typeof requestQueueJobInspect>>> {
  const deadline = Date.now() + 8_000;
  while (Date.now() < deadline) {
    const inspection = await requestQueueJobInspect(env, jobId);
    if (inspection.job.state === state) return inspection;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`Job ${jobId} did not reach ${state}.`);
}

interface OutputEvent {
  readonly event: string;
  readonly data: {
    readonly state?: string;
    readonly diagnostic?: { readonly code: string };
    readonly completion?: {
      readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
      readonly attempts: ReadonlyArray<{
        readonly attemptId: string;
        readonly attemptNumber: number;
        readonly streams: Readonly<
          Record<
            "stdout" | "stderr",
            {
              readonly artifactId: string;
              readonly cursor: number;
              readonly terminalTotal: number;
            }
          >
        >;
      }>;
    };
    readonly output?: {
      readonly attemptId: string;
      readonly attemptNumber: number;
      readonly artifactId: string;
      readonly stream: "stdout" | "stderr";
      readonly startByte: number;
      readonly endByte: number;
      readonly endpoint: number;
      readonly payload:
        | { readonly encoding: "utf8"; readonly text: string }
        | { readonly encoding: "base64"; readonly base64: string };
    };
  };
}

function outputEvents(body: string): readonly OutputEvent[] {
  return body
    .trim()
    .split("\n\n")
    .map((frame) => {
      const lines = frame.split("\n");
      const event = lines.find((line) => line.startsWith("event: "))?.slice(7);
      const data = lines.find((line) => line.startsWith("data: "))?.slice(6);
      assert.ok(event !== undefined);
      assert.ok(data !== undefined);
      return { event, data: JSON.parse(data) as OutputEvent["data"] };
    });
}

function outputPayloadBytes(
  payload: NonNullable<OutputEvent["data"]["output"]>["payload"],
): Buffer {
  return payload.encoding === "utf8"
    ? Buffer.from(payload.text, "utf8")
    : Buffer.from(payload.base64, "base64");
}

function sessionCookie(headers: IncomingHttpHeaders): string {
  const cookies = headers["set-cookie"];
  assert.equal(cookies?.length, 1);
  const cookie = cookies?.[0];
  assert.ok(cookie !== undefined);
  assert.match(cookie, /^omqueue_session=[A-Za-z0-9_-]{43};/u);
  assert.match(cookie, /; HttpOnly/u);
  assert.match(cookie, /; SameSite=Strict/u);
  assert.match(cookie, /; Path=\/[A-Za-z0-9_-]{22}\//u);
  assert.doesNotMatch(cookie, /Expires=|Max-Age=/u);
  return cookie.split(";", 1)[0] as string;
}

async function startAuthorizedWeb(env: NodeJS.ProcessEnv): Promise<{
  readonly web: RunningCommand;
  readonly pageUrl: URL;
  readonly headers: Readonly<Record<string, string>>;
}> {
  const web = startCommand(["web"], env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  return {
    web,
    pageUrl,
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
  };
}

test("web rejects explicit port, remote binding, and auto-open options", async () => {
  for (const args of [
    ["web", "--port", "4321", "--json"],
    ["web", "--host", "0.0.0.0", "--json"],
    ["web", "--open", "--json"],
  ]) {
    const result = await runCommand(args, {
      ...process.env,
      HOME: "/nonexistent-omqueue-web-home",
      XDG_CONFIG_HOME: "/nonexistent-omqueue-web-config",
      XDG_STATE_HOME: "/nonexistent-omqueue-web-state",
      XDG_RUNTIME_DIR: "/nonexistent-omqueue-web-runtime",
    });
    assert.equal(result.code, 2, args.join(" "));
    assert.equal(result.stdout, "", args.join(" "));
    const diagnostic = JSON.parse(result.stderr) as {
      readonly error: { readonly code: string; readonly nextAction: string };
    };
    assert.equal(diagnostic.error.code, "CLI_USAGE_INVALID");
    assert.match(diagnostic.error.nextAction, /omqueue web --help/u);
  }
});

test("omqueue web serves the accessible task-first Dashboard through one attached loopback browser session", async (t) => {
  const installation = await createInstallation('omqueue-web-<unsafe&"-');
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  let stream: DashboardStream | undefined;
  t.after(async () => {
    if (stream !== undefined) await stream.close();
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");

  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  assert.ok(Buffer.byteLength(web.output.stdout, "utf8") <= 256);
  assert.equal(web.output.stderr, "");
  const bootstrapToken = authorizedUrl.split("/").at(-1);
  assert.ok(bootstrapToken !== undefined);

  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  assert.equal(bootstrap.statusCode, 303);
  assert.equal(bootstrap.headers.location?.endsWith("/"), true);
  assert.equal(bootstrap.body, "");
  assert.match(
    String(bootstrap.headers["content-security-policy"] ?? ""),
    /default-src 'none'/u,
  );
  assert.equal(bootstrap.headers["access-control-allow-origin"], undefined);
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);

  const page = await httpRequest(pageUrl, {
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
    },
  });
  assert.equal(page.statusCode, 200);
  assert.match(String(page.headers["content-type"] ?? ""), /^text\/html/u);
  assert.match(page.body, /<nav[^>]+aria-label="Primary navigation"/u);
  assert.match(page.body, /aria-current="page">Dashboard</u);
  assert.match(page.body, /<h1>Queue overview<\/h1>/u);
  assert.match(page.body, /Synchronizing Queue status/u);
  assert.match(page.body, /What needs attention/u);
  assert.match(page.body, /Recovery, work depth, Dead Letters/u);
  assert.match(page.body, /<details class="evidence">/u);
  assert.match(
    page.body,
    /Technical evidence, freshness, and resynchronization/u,
  );
  assert.match(
    page.body,
    /tabindex="0" aria-label="Complete Queue Dashboard evidence"/u,
  );
  assert.match(page.body, /No Jobs recorded yet/u);
  assert.doesNotMatch(page.body, /<unsafe/u);
  assert.match(page.body, />Jobs<\/a>/u);
  assert.match(page.body, />Run<\/a>/u);
  assert.match(page.body, />Schedules<\/a>/u);
  assert.match(page.body, />System<\/a>/u);
  assert.equal(page.body.includes(bootstrapToken), false);
  assert.match(page.body, /<script src="[^"]+\/app\.js" defer><\/script>/u);
  assert.match(page.body, /Stop this Job/u);
  assert.match(page.body, /Cancel this Job\?/u);
  assert.match(page.body, /does not roll back completed or external effects/u);
  assert.match(page.body, /Retry the same execution/u);
  assert.match(page.body, /Release uncertainty without retrying/u);
  assert.match(page.body, /external effects may be duplicated/u);
  assert.equal(page.body.includes("https://"), false);
  assert.equal(page.headers["access-control-allow-origin"], undefined);

  const stylesheetPath = page.body.match(/href="([^"]+\/style\.css)"/u)?.[1];
  assert.ok(stylesheetPath !== undefined);
  const stylesheet = await httpRequest(new URL(stylesheetPath, pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(stylesheet.statusCode, 200);
  assert.match(String(stylesheet.headers["content-type"] ?? ""), /^text\/css/u);
  assert.equal(stylesheet.body.includes("url("), false);
  assert.match(stylesheet.body, /:focus-visible/u);
  assert.match(stylesheet.body, /prefers-reduced-motion: reduce/u);
  assert.match(stylesheet.body, /@media \(max-width: 42rem\)/u);
  assert.match(stylesheet.body, /grid-template-columns: 1fr/u);
  assert.match(stylesheet.body, /\.technical-evidence[^}]*overflow-x: auto/su);
  assert.match(stylesheet.body, /\.output-pane__content[^}]*overflow: auto/su);
  assert.match(
    stylesheet.body,
    /\.output-panes, \.recovery-choices, \.definition-contract, \.editor-fields \{ grid-template-columns: 1fr/u,
  );
  const scriptPath = page.body.match(/src="([^"]+\/app\.js)"/u)?.[1];
  assert.ok(scriptPath !== undefined);
  const script = await httpRequest(new URL(scriptPath, pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(script.statusCode, 200);
  assert.doesNotThrow(() => new Script(script.body));
  assert.match(script.body, /new EventSource\("events"\)/u);
  assert.match(script.body, /textContent/u);
  assert.match(
    script.body,
    /catch \(error\) \{\s+list\.replaceChildren\(\);\s+byId\("recent-jobs-empty"\)\.hidden = true;/u,
  );
  assert.match(
    script.body,
    /byId\("jobs-list"\)\.replaceChildren\(\);\s+byId\("jobs-next"\)\.disabled = true;/u,
  );
  assert.match(script.body, /"No current Job page"/u);
  assert.match(
    script.body,
    /output\.availability === "available" && output\.totalBytes > 2048/u,
  );
  assert.match(script.body, /requestSequence !== inspectionRequestSequence/u);
  assert.match(script.body, /requestSequence !== listRequestSequence/u);
  assert.match(script.body, /recentSchedulesRefreshPending/u);
  assert.match(script.body, /clearScheduleDetailEvidence/u);
  assert.match(script.body, /setTime\("schedules-observed-at", ""\)/u);
  assert.match(script.body, /Inspect completed Occurrence/u);
  assert.match(script.body, /Inspect accepted Job/u);
  assert.match(script.body, /identity " \+ schedule\.scheduleId/u);
  assert.match(script.body, /MAX_OUTPUT_PANE_CHARACTERS = 262144/u);
  assert.match(script.body, /pane\.textContent = content/u);
  assert.match(script.body, /Base64 bytes; not decoded as text/u);
  assert.match(script.body, /source\.close\(\)/u);
  assert.match(script.body, /outputSource !== source/u);
  assert.match(script.body, /delete outputEvidence\.terminal/u);
  assert.match(script.body, /refreshObservedLifecycle/u);
  assert.match(script.body, /crypto\.randomUUID\(\)/u);
  assert.match(script.body, /pendingCancellationIntent/u);
  assert.match(script.body, /pendingRecoveryIntent/u);
  assert.match(script.body, /refreshCancellation/u);
  assert.match(script.body, /\.\.\.cancellationEvidence,\s+terminalRefresh:/u);
  assert.match(
    script.body,
    /selectedInspection\?\.job\.jobId === jobId &&\s+\(cancellationEvidence !== undefined \|\| pendingCancellationIntent\?\.jobId === jobId\)/u,
  );
  assert.match(script.body, /if \(!preserveCancellationEvidence\)/u);
  assert.doesNotMatch(script.body, /innerHTML|insertAdjacentHTML/u);

  const browser = recoveryBrowserFixture(script.body);
  const browserElement = (id: string): BrowserTestElement => {
    const selected = browser.elements.get(id);
    assert.ok(selected !== undefined, id);
    return selected;
  };
  const inspection = (
    state: string,
    activeHold = false,
  ): Readonly<Record<string, unknown>> => ({
    job: { jobId: "job-browser-recovery", state },
    ...(activeHold
      ? { executionHold: { status: "active", attemptId: "attempt-unknown" } }
      : {}),
  });

  browser.api.setInspection(inspection("running"));
  assert.equal(browserElement("recovery-action").hidden, true);
  assert.match(
    browser.api.jobAction({ state: "running" }),
    /Attempt is running/u,
  );
  browser.api.setInspection(inspection("retry_wait"));
  assert.equal(browserElement("recovery-action").hidden, true);
  assert.match(
    browser.api.jobAction({ state: "retry_wait" }),
    /Automatic Retry is scheduled/u,
  );
  browser.api.setInspection(inspection("succeeded"));
  assert.equal(browserElement("recovery-action").hidden, true);
  assert.match(
    browser.api.jobAction({ state: "succeeded" }),
    /Trigger a new Job/u,
  );
  browser.api.setInspection(inspection("failed"));
  assert.equal(browserElement("recovery-action").hidden, false);
  assert.equal(browserElement("recovery-retry-choice").hidden, false);
  assert.equal(browserElement("recovery-release-choice").hidden, true);

  browser.api.setInspection(inspection("unknown", true));
  assert.equal(browserElement("recovery-retry-choice").hidden, false);
  assert.equal(browserElement("recovery-release-choice").hidden, false);
  browser.api.openRecovery("retry");
  const firstRecoveryIdentity = browser.api.pendingIntent()?.interactionId;
  assert.equal(firstRecoveryIdentity, "a5f783af-2f3c-4ddf-975c-8d18402ea344");
  assert.equal(browserElement("recovery-acknowledgement").hidden, false);
  assert.equal(browserElement("recovery-confirm").disabled, true);
  browserElement("recovery-ack").checked = true;
  browser.setFetch(async () => ({
    json: async () => ({
      ok: false,
      diagnostic: {
        code: "RECOVERY_IDEMPOTENCY_CONFLICT",
        message: "Recovery identity belongs to another Job.",
        nextAction: "Start a deliberate recovery with a new identity.",
      },
    }),
  }));
  await browser.api.submitRecovery();
  assert.equal(browser.api.pendingIntent(), undefined);
  assert.equal(
    browserElement("recovery-retry-open").textContent,
    "Retry this execution",
  );

  browser.api.openRecovery("retry");
  const deliberateRecoveryIdentity = browser.api.pendingIntent()?.interactionId;
  assert.equal(
    deliberateRecoveryIdentity,
    "b6f783af-2f3c-4ddf-975c-8d18402ea355",
  );
  browserElement("recovery-ack").checked = true;
  browser.setFetch(async () => {
    throw new Error("simulated transport loss");
  });
  await browser.api.submitRecovery();
  assert.equal(
    browser.api.pendingIntent()?.interactionId,
    deliberateRecoveryIdentity,
  );
  assert.equal(
    browserElement("recovery-retry-open").textContent,
    "Retry this recovery request",
  );
  browser.api.openRecovery("retry");
  assert.equal(
    browser.api.pendingIntent()?.interactionId,
    deliberateRecoveryIdentity,
  );

  browserElement("recovery-ack").checked = true;
  browser.setFetch(async () => ({
    json: async () => ({ ok: true, recovery: { changed: true } }),
  }));
  await browser.api.submitRecovery();
  assert.equal(browser.api.pendingIntent(), undefined);
  assert.equal(
    browserElement("recovery-retry-open").textContent,
    "Retry this execution",
  );
  browser.api.openRecovery("release_hold");
  assert.equal(
    browser.api.pendingIntent()?.interactionId,
    "c7f783af-2f3c-4ddf-975c-8d18402ea366",
  );
  assert.equal(browser.api.pendingIntent()?.action, "release_hold");

  const scheduleBrowser = scheduleLifecycleBrowserFixture(script.body);
  scheduleBrowser.api.setSchedule({
    scheduleId: "schedule-stale-authority",
    status: "enabled",
  });
  assert.equal(scheduleBrowser.elements.get("schedule-disable")?.hidden, false);
  scheduleBrowser.api.renderResult({
    ok: false,
    interactionId: "a0000000-0000-4000-8000-000000000001",
    diagnostic: {
      code: "QUEUE_DAEMON_UNAVAILABLE",
      message: "Queue unavailable.",
      nextAction: "Restore Queue service, then retry unchanged.",
    },
  });
  assert.equal(scheduleBrowser.api.selectedScheduleId(), undefined);
  assert.equal(
    scheduleBrowser.elements.get("schedule-lifecycle")?.hidden,
    true,
  );
  assert.equal(scheduleBrowser.elements.get("schedule-disable")?.hidden, true);
  assert.equal(
    scheduleBrowser.elements.get("schedule-lifecycle-result")?.hidden,
    false,
  );
  assert.match(
    scheduleBrowser.elements.get("schedule-lifecycle-evidence")?.textContent ??
      "",
    /QUEUE_DAEMON_UNAVAILABLE/u,
  );
  scheduleBrowser.api.clearDetail("Loading another selected Schedule.");
  assert.equal(
    scheduleBrowser.elements.get("schedule-lifecycle-result")?.hidden,
    true,
  );
  assert.equal(
    scheduleBrowser.elements.get("schedule-lifecycle-evidence")?.textContent,
    "Loading another selected Schedule.",
  );

  for (const state of [
    "current",
    "stale",
    "partial",
    "unavailable",
    "success",
    "warning",
    "danger",
  ]) {
    assert.match(stylesheet.body, new RegExp(state, "u"));
  }
  assert.match(stylesheet.body, /loading-state\[aria-busy="true"\]/u);
  assert.match(stylesheet.body, /empty-state/u);

  const definitionBrowser = definitionBrowserFixture(script.body);
  definitionBrowser.api.setLifecycle({
    definitionId: "definition-actions",
    revision: 2,
    currentRevision: 2,
    status: "disabled",
  });
  assert.equal(
    definitionBrowser.elements.get("definition-enable")?.hidden,
    false,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-disable")?.hidden,
    true,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-archive")?.hidden,
    false,
  );
  definitionBrowser.api.setLifecycle({
    definitionId: "definition-actions",
    revision: 2,
    currentRevision: 2,
    status: "enabled",
  });
  assert.equal(
    definitionBrowser.elements.get("definition-enable")?.hidden,
    true,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-disable")?.hidden,
    false,
  );
  definitionBrowser.api.setLifecycle({
    definitionId: "definition-actions",
    revision: 2,
    currentRevision: 2,
    status: "archived",
  });
  assert.equal(
    definitionBrowser.elements.get("definition-restore")?.hidden,
    false,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-archive")?.hidden,
    true,
  );
  definitionBrowser.api.setLifecycle({
    definitionId: "definition-actions",
    revision: 1,
    currentRevision: 2,
    status: "enabled",
  });
  assert.equal(
    definitionBrowser.elements.get("definition-lifecycle")?.hidden,
    false,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-disable")?.hidden,
    false,
  );
  definitionBrowser.api.renderLifecycleResult({
    ok: true,
    lifecycle: { status: "disabled", changed: true },
    statusChangedAfterLifecycle: {
      lifecycleStatus: "disabled",
      refreshedStatus: "enabled",
    },
  });
  assert.match(
    definitionBrowser.elements.get("definition-lifecycle-result")
      ?.textContent ?? "",
    /returned disabled.*current refreshed status is enabled.*another lifecycle transition/u,
  );

  const definitionBody = (
    definitionId: string,
    revision: number,
    findingCode: string,
    readinessNextCursor?: string,
  ): Readonly<Record<string, unknown>> => ({
    ok: true,
    observedAt: "2026-08-22T16:00:00.000Z",
    inspection: {
      definitionId,
      revision,
      currentRevision: revision,
      status: "disabled",
      createdAt: "2026-08-22T15:00:00.000Z",
      command: {
        executable: `/tmp/${definitionId}`,
        arguments: [],
        workingDirectory: "/tmp",
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
      retryPolicy: { maxAttempts: 1 },
      executionTimeoutMs: null,
      concurrencyKey: null,
    },
    readiness: {
      definitionId,
      revision,
      currentRevision: revision,
      status: "disabled",
      checkedAt: "2026-08-22T16:00:00.000Z",
      ready: false,
      summary: [{ code: findingCode, severity: "error", count: 1 }],
      findings: [
        {
          code: findingCode,
          severity: "error",
          message: `${definitionId} finding`,
          evidence: { path: `/definitions/${definitionId}` },
          nextAction: `Repair ${definitionId}.`,
        },
      ],
      hasMore: readinessNextCursor !== undefined,
      ...(readinessNextCursor === undefined
        ? {}
        : { nextCursor: readinessNextCursor }),
      nextAction: `Continue ${definitionId}.`,
    },
    revisions: {
      definitionId,
      revisions: [{ revision, createdAt: "2026-08-22T15:00:00.000Z" }],
      hasMore: false,
      nextAction: "Revision history is complete.",
    },
    references: {
      definitionId,
      revision,
      checkedAt: "2026-08-22T16:00:00.000Z",
      references: [],
      hasMore: false,
      nextAction: "Reference evidence is complete.",
    },
    export: {
      definitionId,
      revision,
      definition: {
        command: {
          executable: `/tmp/${definitionId}`,
          arguments: [],
          workingDirectory: "/tmp",
        },
        triggerInputSchema: true,
        resourceLimits: {
          triggerInputBytes: 1024,
          attemptOutputBytes: 2048,
          resultArtifactBytes: 4096,
        },
        retryPolicy: { maxAttempts: 1 },
      },
    },
  });
  const firstSelection = deferred<Readonly<Record<string, unknown>>>();
  const secondSelection = deferred<Readonly<Record<string, unknown>>>();
  definitionBrowser.setFetch((path) => {
    if (path.includes("definitionId=definition-a"))
      return firstSelection.promise;
    if (path.includes("definitionId=definition-b"))
      return secondSelection.promise;
    throw new Error(`Unexpected Definition browser path: ${path}`);
  });
  const loadingFirst = definitionBrowser.api.loadDefinition("definition-a", 1);
  assert.equal(
    definitionBrowser.elements.get("definition-lifecycle")?.hidden,
    true,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-disable")?.hidden,
    true,
  );
  const loadingSecond = definitionBrowser.api.loadDefinition("definition-b", 2);
  secondSelection.resolve(definitionBody("definition-b", 2, "B_FINDING"));
  await loadingSecond;
  firstSelection.resolve(definitionBody("definition-a", 1, "A_FINDING"));
  await loadingFirst;
  assert.equal(
    definitionBrowser.elements.get("definition-detail-title")?.textContent,
    "definition-b execution contract",
  );
  assert.equal(
    definitionBrowser.elements.get("definition-detail-content")?.hidden,
    false,
  );

  definitionBrowser.setFetch(async () =>
    definitionBody("definition-a", 1, "A_INITIAL", "readiness-a"),
  );
  await definitionBrowser.api.loadDefinition("definition-a", 1);
  const oldContinuation = deferred<Readonly<Record<string, unknown>>>();
  definitionBrowser.setFetch(() => oldContinuation.promise);
  const loadingOldContinuation = definitionBrowser.api.loadMoreReadiness();
  definitionBrowser.setFetch(async () =>
    definitionBody("definition-b", 2, "B_CURRENT"),
  );
  await definitionBrowser.api.loadDefinition("definition-b", 2);
  oldContinuation.resolve({
    ok: true,
    observedAt: "2026-08-22T16:01:00.000Z",
    readiness: {
      ...(definitionBody("definition-a", 1, "A_STALE").readiness as object),
      hasMore: false,
    },
  });
  await loadingOldContinuation;
  const currentFinding = definitionBrowser.elements.get("definition-findings")
    ?.children[0]?.children[0]?.textContent;
  assert.equal(currentFinding, "B_CURRENT");

  definitionBrowser.setFetch(async () => {
    throw new Error("simulated Definition unavailability");
  });
  await definitionBrowser.api.loadDefinition("definition-unavailable");
  assert.equal(
    definitionBrowser.elements.get("definition-detail-content")?.hidden,
    true,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-detail-error")?.hidden,
    false,
  );

  const editorDefinition = definitionBody(
    "definition-editor",
    3,
    "EDITOR_FINDING",
  ).inspection as object;
  definitionBrowser.api.fillDefinitionEditor(editorDefinition);
  definitionBrowser.setFetch(async () => ({
    ok: false,
    interactionId: "d8f783af-2f3c-4ddf-975c-8d18402ea377",
    diagnostic: {
      code: "DEFINITION_NOT_READY",
      message: "Candidate is not ready.",
      evidence: {},
      nextAction: "Correct every path.",
      readiness: {
        findings: [
          {
            code: "DEFINITION_EXECUTABLE_MISSING",
            severity: "error",
            message: "Executable is missing.",
            evidence: { path: "/command/executable" },
            nextAction: "Install it.",
          },
        ],
      },
    },
  }));
  await definitionBrowser.api.applyDefinition();
  const preservedInteraction =
    definitionBrowser.api.pendingApply()?.interactionId;
  assert.equal(preservedInteraction, "d8f783af-2f3c-4ddf-975c-8d18402ea377");
  assert.equal(
    definitionBrowser.elements.get("definition-editor-executable")?.value,
    "/tmp/definition-editor",
  );
  assert.equal(
    definitionBrowser.elements
      .get("definition-editor-executable")
      ?.attributes.get("aria-invalid"),
    "true",
  );
  assert.equal(
    definitionBrowser.elements
      .get("definition-editor-executable")
      ?.attributes.get("aria-errormessage"),
    "definition-editor-executable-error",
  );
  assert.match(
    definitionBrowser.elements.get("definition-editor-executable-error")
      ?.textContent ?? "",
    /\/command\/executable.*Executable is missing/u,
  );
  assert.equal(
    definitionBrowser.elements.get("definition-apply-result")?.hidden,
    false,
  );
  await definitionBrowser.api.applyDefinition();
  assert.equal(
    definitionBrowser.api.pendingApply()?.interactionId,
    preservedInteraction,
  );
  const executableField = definitionBrowser.elements.get(
    "definition-editor-executable",
  );
  assert.ok(executableField !== undefined);
  executableField.value = "/tmp/deliberately-changed";
  await definitionBrowser.api.applyDefinition();
  assert.equal(
    definitionBrowser.api.pendingApply()?.interactionId,
    "e9f783af-2f3c-4ddf-975c-8d18402ea388",
  );

  definitionBrowser.api.fillDefinitionEditor(editorDefinition);
  let compatibilityPage = 0;
  definitionBrowser.setFetch(async () => {
    compatibilityPage += 1;
    const first = compatibilityPage === 1;
    return {
      ok: false,
      diagnostic: {
        code: "SCHEDULE_INPUT_INCOMPATIBLE",
        message: "Enabled Schedules are incompatible.",
        evidence: {},
        nextAction: "Correct every Trigger input path.",
        protection: {
          findings: [
            {
              code: first ? "FIRST_BLOCKER" : "SECOND_BLOCKER",
              severity: "error",
              message: first
                ? "Recipient is required."
                : "Subject is required.",
              evidence: { path: first ? "/recipient" : "/subject" },
              nextAction: "Revise the Trigger schema.",
            },
          ],
          hasMore: first,
          ...(first ? { nextCursor: "compatibility-page-2" } : {}),
        },
      },
    };
  });
  await definitionBrowser.api.applyDefinition();
  await definitionBrowser.api.applyDefinition("compatibility-page-2");
  assert.equal(
    definitionBrowser.elements.get("definition-apply-findings")?.children
      .length,
    2,
  );
  assert.match(
    definitionBrowser.elements.get("definition-apply-evidence")?.textContent ??
      "",
    /FIRST_BLOCKER[\s\S]*SECOND_BLOCKER/u,
  );
  assert.match(
    definitionBrowser.elements.get("definition-editor-schema-error")
      ?.textContent ?? "",
    /\/recipient[\s\S]*\/subject/u,
  );

  stream = await openDashboardStream(pageUrl, cookie);
  const current = await stream.next(
    (projection) => projection.phase === "current",
    "initial current Dashboard projection",
  );
  assert.equal(current.status?.overall.health, "healthy");
  assert.equal(current.synchronization.reason, "initial");
  assert.ok(current.synchronization.confirmedCursor !== undefined);
  assert.equal(current.synchronization.catchUpLimit, 200);
  assert.equal(current.synchronization.catchUpPages, 1);
  assert.equal(current.status?.recovery.health, "healthy");
  assert.equal(current.status?.queueDepth.health, "healthy");
  assert.equal(current.status?.deadLetters.count, 0);
  assert.equal(current.status?.capacity.configured, 2);
  assert.match(current.status?.overall.observedAt ?? "", /^\d{4}-/u);

  const sharedTab = await httpRequest(pageUrl, {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(sharedTab.statusCode, 200);
  assert.match(sharedTab.body, /Synchronizing Queue status/u);

  await stream.close();
  stream = undefined;
  await stopCommand(web);
  web = undefined;
  await assert.rejects(httpRequest(pageUrl));
});

test("Dashboard preserves independent loading, recovering, degraded, partial, and unavailable evidence", async (t) => {
  const installation = await createInstallation();
  const web = startCommand(["web"], installation.env);
  const daemonController = new AbortController();
  let releaseRecovery!: () => void;
  const recoveryBlocked = new Promise<void>((resolve) => {
    releaseRecovery = resolve;
  });
  let daemon: Promise<void> | undefined;
  let stream: DashboardStream | undefined;
  t.after(async () => {
    if (stream !== undefined) await stream.close();
    releaseRecovery();
    daemonController.abort();
    await daemon?.catch(() => undefined);
    await chmod(installation.databasePath, 0o600).catch(() => undefined);
    await stopCommand(web);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  stream = await openDashboardStream(pageUrl, cookie);

  const loading = await stream.next(
    (projection) => projection.phase === "loading",
    "loading Dashboard projection",
  );
  assert.equal(loading.status, null);
  const unavailable = await stream.next(
    (projection) => projection.phase === "unavailable",
    "unavailable Dashboard projection",
  );
  assert.equal(
    unavailable.synchronization.diagnostic?.code,
    "QUEUE_DAEMON_UNAVAILABLE",
  );
  assert.match(unavailable.synchronization.observedAt, /^\d{4}-/u);

  let daemonReady!: () => void;
  const daemonReadyPromise = new Promise<void>((resolve) => {
    daemonReady = resolve;
  });
  daemon = runForegroundDaemon({
    env: installation.env,
    stopSignal: daemonController.signal,
    recoverAttempts: async () => recoveryBlocked,
    onReady: () => daemonReady(),
  });
  const recovering = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.status?.overall.health === "recovering",
    "recovering Dashboard projection",
  );
  assert.equal(recovering.status?.recovery.health, "recovering");
  assert.equal(recovering.status?.queueDepth.health, "healthy");

  releaseRecovery();
  await daemonReadyPromise;
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("refresh-after-recovery"),
  );
  const current = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.status?.overall.health === "healthy",
    "healthy Dashboard projection",
  );
  assert.equal(current.status?.recovery.health, "healthy");

  const changed = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (changed.dispatcher as { capacity: number }).capacity = 3;
  await writeFile(installation.configFile, JSON.stringify(changed), "utf8");
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("refresh-after-drift"),
  );
  const degraded = await stream.next(
    (projection) => projection.status?.overall.health === "degraded",
    "degraded Dashboard projection",
  );
  assert.equal(degraded.status?.recovery.health, "healthy");
  assert.equal(degraded.status?.capacity.health, "healthy");

  await chmod(installation.databasePath, 0o644);
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("refresh-after-partial-read"),
  );
  const partial = await stream.next(
    (projection) => projection.status?.overall.health === "partial",
    "partial Dashboard projection",
  );
  assert.equal(partial.status?.recovery.health, "healthy");
  assert.equal(partial.status?.storage.health, "unavailable");
  assert.equal(partial.status?.queueDepth.health, "healthy");
  assert.equal(partial.status?.deadLetters.health, "healthy");
  assert.equal(partial.status?.capacity.health, "healthy");
  assert.match(partial.status?.recovery.observedAt ?? "", /^\d{4}-/u);
  assert.match(partial.status?.storage.observedAt ?? "", /^\d{4}-/u);
});

test("live Dashboard acknowledges updates, reconnects, exposes cursor expiry and source change, and bounds browser backpressure", async (t) => {
  // Default event retention keeps the console on its per-event path, so a
  // paused browser really fills its socket; the cursor-expiry phase below
  // lowers retention explicitly.
  const installation = await createInstallation("omqueue-web-live-test-");
  let daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  let stream: DashboardStream | undefined;
  let probe: DashboardStream | undefined;
  t.after(async () => {
    if (probe !== undefined) await probe.close();
    if (stream !== undefined) await stream.close();
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  stream = await openDashboardStream(pageUrl, cookie);
  const initial = await stream.next(
    (projection) => projection.phase === "current",
    "initial synchronized projection",
  );
  const firstOwner = initial.status?.daemon.ownerId;
  assert.ok(firstOwner !== undefined);

  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("live-update"),
  );
  const live = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.synchronization.reason === "event" &&
      projection.status?.durableRecords.counts?.definitions === 1,
    "acknowledged live update",
  );
  assert.equal(live.synchronization.replayedThroughSequence, 1);
  assert.ok(live.synchronization.confirmedCursor !== undefined);

  await stream.close();
  stream = undefined;
  await new Promise<void>((resolve) => setImmediate(resolve));
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("browser-disconnected"),
  );
  await new Promise((resolve) => setTimeout(resolve, 750));
  stream = await openDashboardStream(pageUrl, cookie);
  const preservedAcrossBrowserDisconnect = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.status?.durableRecords.counts?.definitions === 1,
    "last browser-accepted projection after disconnect",
  );
  assert.equal(
    preservedAcrossBrowserDisconnect.synchronization.confirmedCursor,
    live.synchronization.confirmedCursor,
  );
  const refreshedReplayBeforeAcknowledgement = await stream.next(
    (projection) =>
      projection.phase === "stale" &&
      projection.status?.durableRecords.counts?.definitions === 2 &&
      projection.synchronization.pendingCursor !== undefined,
    "refreshed replay before acknowledgement",
  );
  assert.equal(
    refreshedReplayBeforeAcknowledgement.synchronization.confirmedCursor,
    live.synchronization.confirmedCursor,
  );
  const caughtUpAfterBrowserReconnect = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.status?.durableRecords.counts?.definitions === 2,
    "browser reconnect catch-up",
  );
  assert.ok(
    (caughtUpAfterBrowserReconnect.synchronization.replayedThroughSequence ??
      0) >= 2,
  );

  // A paused browser blocks publication only once the socket buffers between
  // it and the console fill, which takes a host-dependent number of events.
  // Write bounded batches until further Queue changes stop moving the shared
  // projection: publication is then held by the paused browser.
  stream.pause();
  let definitions = 2;
  const writeBatch = async (): Promise<void> => {
    const first = definitions;
    definitions += 20;
    await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        requestQueueDefinitionApply(
          installation.env,
          definitionDocument(`backpressure-${first + index}`),
        ),
      ),
    );
    await new Promise((resolve) => setTimeout(resolve, 250));
  };
  const sharedProjection = async (): Promise<DashboardProjection> => {
    probe = await openDashboardStream(pageUrl, cookie);
    const projection = await probe.next(
      () => true,
      "browser-backpressured projection",
    );
    await probe.close();
    probe = undefined;
    return projection;
  };
  await writeBatch();
  let blockedProjection = await sharedProjection();
  let stationary = false;
  for (let batch = 0; batch < 100 && !stationary; batch += 1) {
    await writeBatch();
    const laterProjection = await sharedProjection();
    stationary = isDeepStrictEqual(
      laterProjection.synchronization,
      blockedProjection.synchronization,
    );
    blockedProjection = laterProjection;
  }
  assert.ok(
    stationary,
    "Dashboard publication was never held by the paused browser",
  );
  assert.ok(
    (blockedProjection.synchronization.replayedThroughSequence ?? 0) <
      definitions,
    "a held projection must lag the durable Queue events",
  );
  stream.resume();
  const drained = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.status?.durableRecords.counts?.definitions === definitions &&
      (projection.synchronization.replayedThroughSequence ?? 0) >= definitions,
    "backpressured Dashboard drain",
  );
  assert.ok(drained.synchronization.confirmedCursor !== undefined);

  await stopCommand(daemon);
  const disconnected = await stream.next(
    (projection) =>
      projection.phase === "stale" &&
      projection.synchronization.reason === "disconnect",
    "explicit disconnected projection",
  );
  assert.ok(
    ["QUEUE_DAEMON_UNAVAILABLE", "QUEUE_WATCH_CLOSED"].includes(
      disconnected.synchronization.diagnostic?.code ?? "",
    ),
  );

  daemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(daemon, /Queue daemon ready:/u, "restarted Queue daemon");
  const reconnected = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.synchronization.resynchronizedFor === "source_changed",
    "acknowledged watch reconnect",
  );
  const secondOwner = reconnected.status?.daemon.ownerId;
  assert.ok(secondOwner !== undefined);
  assert.notEqual(secondOwner, firstOwner);
  assert.equal(reconnected.synchronization.previousSourceOwnerId, firstOwner);

  await stopCommand(daemon);
  await stream.next(
    (projection) =>
      projection.phase === "stale" &&
      projection.synchronization.reason === "disconnect",
    "second explicit disconnected projection",
  );
  // Retain one event so the next writes expire the console's cursor.
  const lowRetention = JSON.parse(
    await readFile(installation.configFile, "utf8"),
  ) as HostConfiguration;
  (lowRetention.retention as { eventCount: number }).eventCount = 1;
  const lowRetentionDocument = join(installation.root, "low-retention.json");
  await writeFile(lowRetentionDocument, JSON.stringify(lowRetention), "utf8");
  const lowered = await runCommand(
    ["config", "apply", lowRetentionDocument, "--json"],
    installation.env,
  );
  assert.equal(lowered.code, 0, lowered.stderr);
  daemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(
    daemon,
    /Queue daemon ready:/u,
    "second restarted Queue daemon",
  );
  await Promise.all(
    Array.from({ length: 8 }, (_, index) =>
      requestQueueDefinitionApply(
        installation.env,
        definitionDocument(`cursor-expiry-${index}`),
      ),
    ),
  );
  const expired = await stream.next(
    (projection) =>
      projection.phase === "stale" &&
      projection.synchronization.reason === "cursor_expired",
    "expired cursor projection",
  );
  assert.equal(
    expired.synchronization.diagnostic?.code,
    "EVENT_CURSOR_EXPIRED",
  );
  assert.ok(
    Number(expired.synchronization.diagnostic?.evidence.firstLostSequence) >= 1,
  );
  assert.match(
    expired.synchronization.diagnostic?.nextAction ?? "",
    /resynchronize current durable Queue state/u,
  );

  const resynchronized = await stream.next(
    (projection) =>
      projection.phase === "current" &&
      projection.synchronization.reason === "source_changed",
    "source-changed complete resynchronization",
  );
  assert.notEqual(resynchronized.status?.daemon.ownerId, secondOwner);
  assert.equal(
    resynchronized.synchronization.resynchronizedFor,
    "source_changed",
  );
  assert.equal(
    resynchronized.synchronization.previousSourceOwnerId,
    secondOwner,
  );
  assert.ok(
    resynchronized.synchronization.resynchronizationCompletedAt !== undefined,
  );
  assert.equal(
    resynchronized.status?.durableRecords.counts?.definitions,
    definitions + 8,
  );
  assert.ok(resynchronized.synchronization.completedAt !== undefined);
  assert.ok(resynchronized.synchronization.confirmedCursor !== undefined);
  assert.equal(
    resynchronized.synchronization.discontinuity?.code,
    "EVENT_CURSOR_EXPIRED",
  );
});

test("Schedules browser preserves bounded filters, continuation, canonical summaries, and selected detail", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const controller = new AbortController();
  let ready!: () => void;
  const daemonReady = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: ready,
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await daemonReady;
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;

  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.exit(0)"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const recurring = await requestQueueScheduleApply(installation.env, {
    label: "Shared Schedule Label",
    definitionId: definition.definitionId,
    triggerInput: { kind: "recurring", unsafe: "<input>" },
    timeZone: "America/Sao_Paulo",
    cron: "15 9 * * *",
    latePolicy: "skip",
  });
  await requestQueueScheduleEnable(installation.env, recurring.scheduleId);
  const duplicate = await requestQueueScheduleApply(installation.env, {
    label: "Shared Schedule Label",
    definitionId: definition.definitionId,
    triggerInput: { kind: "duplicate" },
    timeZone: "UTC",
    cron: "0 12 * * 1-5",
    latePolicy: "fire_once",
  });
  await requestQueueScheduleEnable(installation.env, duplicate.scheduleId);
  const archived = await requestQueueScheduleApply(installation.env, {
    label: "Archived direct identity",
    definitionId: definition.definitionId,
    triggerInput: { archived: true },
    timeZone: "UTC",
    cron: "0 0 1 1 *",
    latePolicy: "skip",
  });
  await requestQueueScheduleArchive(installation.env, archived.scheduleId);
  const now = clock.now().getTime();
  const due = Math.ceil(now / 60_000) * 60_000 + 60_000;
  const oneTime = await requestQueueScheduleApply(installation.env, {
    label: "Completed once",
    definitionId: definition.definitionId,
    triggerInput: { kind: "one-time" },
    timeZone: "UTC",
    at: new Date(due).toISOString(),
    latePolicy: "fire_once",
  });
  await requestQueueScheduleEnable(installation.env, oneTime.scheduleId);
  clock.advance(due - now);
  let completed = await requestQueueScheduleInspect(
    installation.env,
    oneTime.scheduleId,
  );
  for (
    let attempt = 0;
    completed.status !== "completed" && attempt < 100;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 20));
    completed = await requestQueueScheduleInspect(
      installation.env,
      oneTime.scheduleId,
    );
  }
  assert.equal(completed.status, "completed");
  assert.ok(completed.completion?.occurrence.occurrenceId !== undefined);

  const empty = await httpRequest(
    new URL(
      "schedules-data?status=disabled&label=No%20match",
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(empty.statusCode, 200);
  assert.deepEqual(
    (JSON.parse(empty.body) as { page: { schedules: unknown[] } }).page
      .schedules,
    [],
  );

  const filteredUrl = new URL("schedules-data", authorized.pageUrl);
  filteredUrl.searchParams.set("limit", "1");
  filteredUrl.searchParams.set("status", "enabled");
  filteredUrl.searchParams.set("label", "Shared Schedule Label");
  const first = await httpRequest(filteredUrl, { headers: authorized.headers });
  assert.equal(first.statusCode, 200, first.body);
  const firstBody = JSON.parse(first.body) as {
    page: {
      schedules: Array<Record<string, unknown>>;
      hasMore: boolean;
      nextCursor?: string;
    };
  };
  assert.equal(firstBody.page.schedules.length, 1);
  assert.equal(firstBody.page.hasMore, true);
  assert.ok(firstBody.page.nextCursor !== undefined);
  assert.equal(firstBody.page.schedules[0]?.label, "Shared Schedule Label");
  assert.equal(firstBody.page.schedules[0]?.status, "enabled");
  assert.equal(
    Object.hasOwn(firstBody.page.schedules[0] ?? {}, "triggerInput"),
    false,
  );
  assert.equal(
    Object.hasOwn(firstBody.page.schedules[0] ?? {}, "command"),
    false,
  );

  const continuation = new URL(filteredUrl);
  continuation.searchParams.set("cursor", firstBody.page.nextCursor);
  const secondBody = JSON.parse(
    (await httpRequest(continuation, { headers: authorized.headers })).body,
  ) as { page: { schedules: Array<{ scheduleId: string }> } };
  assert.equal(secondBody.page.schedules.length, 1);
  assert.notEqual(
    secondBody.page.schedules[0]?.scheduleId,
    firstBody.page.schedules[0]?.scheduleId,
  );

  const mismatch = new URL(continuation);
  mismatch.searchParams.set("status", "completed");
  const rejected = await httpRequest(mismatch, { headers: authorized.headers });
  assert.equal(rejected.statusCode, 400);
  assert.match(rejected.body, /PROTOCOL_CURSOR_MISMATCH/u);

  const unfilteredPage = await httpRequest(
    new URL("schedules-data?limit=25", authorized.pageUrl),
    { headers: authorized.headers },
  );
  const discoverableIdentities = (
    JSON.parse(unfilteredPage.body) as {
      page: { schedules: Array<{ scheduleId: string }> };
    }
  ).page.schedules.map(({ scheduleId }) => scheduleId);
  assert.equal(discoverableIdentities.includes(archived.scheduleId), false);

  const completedPage = await httpRequest(
    new URL("schedules-data?status=completed", authorized.pageUrl),
    { headers: authorized.headers },
  );
  const completedSummary = (
    JSON.parse(completedPage.body) as {
      page: { schedules: Array<Record<string, unknown>> };
    }
  ).page.schedules[0];
  assert.equal(completedSummary?.scheduleId, oneTime.scheduleId);
  assert.ok(completedSummary?.completion !== null);

  const linkedSchedulePage = await httpRequest(
    new URL(
      `schedules?scheduleId=${encodeURIComponent(oneTime.scheduleId)}`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(linkedSchedulePage.statusCode, 200);
  assert.match(linkedSchedulePage.body, /See what runs later/u);
  const completedJobId = completed.completion?.occurrence.jobId;
  assert.ok(completedJobId !== null && completedJobId !== undefined);
  const linkedJobPage = await httpRequest(
    new URL(
      `jobs?jobId=${encodeURIComponent(completedJobId)}`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(linkedJobPage.statusCode, 200);
  assert.match(linkedJobPage.body, /Browse Jobs/u);

  const recurringDetail = await httpRequest(
    new URL(
      `schedule-data?scheduleId=${encodeURIComponent(recurring.scheduleId)}`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(recurringDetail.statusCode, 200, recurringDetail.body);
  const detailBody = JSON.parse(recurringDetail.body) as {
    inspection: {
      revision: number;
      triggerInput: unknown;
      completion: unknown;
    };
    definition: { definitionId: string; revision: number; command: unknown };
  };
  assert.equal(detailBody.inspection.revision, 1);
  assert.deepEqual(detailBody.inspection.triggerInput, {
    kind: "recurring",
    unsafe: "<input>",
  });
  assert.equal(detailBody.inspection.completion, null);
  assert.equal(detailBody.definition.definitionId, definition.definitionId);
  assert.ok(detailBody.definition.command !== undefined);

  const archivedDetail = await httpRequest(
    new URL(
      `schedule-data?scheduleId=${encodeURIComponent(archived.scheduleId)}`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(archivedDetail.statusCode, 200, archivedDetail.body);
  assert.equal(
    (JSON.parse(archivedDetail.body) as { inspection: { status: string } })
      .inspection.status,
    "archived",
  );

  const badQuery = await httpRequest(
    new URL("schedules-data?operation=schedule%20archive", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(badQuery.statusCode, 400);
  assert.match(badQuery.body, /WEB_SCHEDULE_QUERY_INVALID/u);

  controller.abort();
  await daemon;
  const unavailable = await httpRequest(
    new URL("schedules-data?limit=1", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(unavailable.statusCode, 503);
  assert.match(unavailable.body, /QUEUE_DAEMON_UNAVAILABLE/u);
});

test("Job direct links inspect without a source row and fence unavailable and late selections", async (t) => {
  const installation = await createInstallation();
  const authorized = await startAuthorizedWeb(installation.env);
  t.after(async () => {
    await stopCommand(authorized.web);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  const browser = jobBrowserFixture(script.body);
  const jobA = "a1000000-0000-4000-8000-000000000001";
  const paths: string[] = [];
  browser.setFetch(async (path) => {
    paths.push(path);
    return browserJob(jobA);
  });
  await browser.api.loadJob(jobA);
  assert.deepEqual(paths, [`job-data?jobId=${jobA}`]);
  assert.equal(browser.element("job-detail-title").textContent, jobA);
  assert.equal(browser.element("cancel-action").hidden, false);
  browser.api.openCancellation();
  assert.equal(browser.element("cancel-dialog").modalOpen, true);
  browser.api.startOutput();
  const source = browser.sources[0]!;
  const lateA = deferred<unknown>();
  browser.setFetch(async () => lateA.promise);
  const loadingA = browser.api.loadJob(jobA);
  assert.equal(browser.element("cancel-action").hidden, true);
  assert.equal(browser.element("cancel-dialog").modalOpen, false);
  assert.equal(browser.element("output-start").disabled, true);
  const jobB = "b1000000-0000-4000-8000-000000000002";
  browser.setFetch(async () => {
    throw new Error("Missing Job");
  });
  await browser.api.loadJob(jobB);
  browser.api.openCancellation();
  await browser.api.submitCancellation();
  browser.api.openRecovery("retry");
  browser.api.startOutput();
  assert.equal(browser.element("cancel-dialog").modalOpen, false);
  assert.equal(browser.element("recovery-dialog").modalOpen, false);
  assert.equal(browser.element("cancel-action").hidden, true);
  assert.equal(browser.element("recovery-action").hidden, true);
  assert.equal(browser.sources.length, 1);
  lateA.resolve(browserJob(jobA));
  await loadingA;
  source.emit("output-end", {
    state: "complete",
    jobId: jobA,
    completion: {
      inspection: browserJob(jobA, "failed").inspection,
      attempts: [],
    },
  });
  assert.equal(
    browser.element("job-detail-title").textContent,
    "Selected Job is unavailable",
  );
  assert.equal(browser.element("cancel-action").hidden, true);
  assert.equal(browser.element("recovery-action").hidden, true);
  const row = new BrowserTestElement();
  browser.setFetch(async () => browserJob(jobB));
  await browser.api.loadJob(jobB, row);
  assert.equal(row.attributes.get("aria-current"), "true");
  assert.equal(browser.element("job-detail-title").textContent, jobB);
  browser.api.startOutput();
  const currentSource = browser.sources[1]!;
  currentSource.emit("output-end", {
    state: "complete",
    jobId: jobB,
    observedAt: "2030-01-01T00:01:00.000Z",
    completion: {
      inspection: browserJob(jobB, "failed").inspection,
      attempts: [],
    },
  });
  assert.match(browser.element("job-detail-summary").textContent, /^failed/u);
  assert.equal(browser.element("cancel-action").hidden, true);
  assert.equal(browser.element("recovery-action").hidden, false);
  browser.api.openCancellation();
  assert.equal(browser.element("cancel-dialog").modalOpen, false);
  browser.api.openRecovery("retry");
  assert.equal(browser.element("recovery-dialog").modalOpen, true);
  assert.equal(browser.element("recovery-job-identity").textContent, jobB);
});

test("Job mutation responses cannot restore a previous selection or superseded Output lifecycle", async (t) => {
  const installation = await createInstallation();
  const authorized = await startAuthorizedWeb(installation.env);
  t.after(async () => {
    await stopCommand(authorized.web);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  for (const action of ["cancel", "retry"] as const) {
    for (const lost of [false, true]) {
      const browser = jobBrowserFixture(script.body);
      browser.setFetch(async () =>
        browserJob("job-a", action === "cancel" ? "running" : "failed"),
      );
      await browser.api.loadJob("job-a");
      if (action === "cancel") browser.api.openCancellation();
      else browser.api.openRecovery("retry");
      const delayed = deferred<unknown>();
      const intents: string[] = [];
      browser.setFetch(async (_path, body) => {
        intents.push(body!);
        const value = await delayed.promise;
        if (lost) throw new Error("lost");
        return value;
      });
      const submission =
        action === "cancel"
          ? browser.api.submitCancellation()
          : browser.api.submitRecovery();
      browser.setFetch(async () => browserJob("job-b", "succeeded"));
      await browser.api.loadJob("job-b");
      delayed.resolve({
        ...browserJob("job-a", "queued"),
        cancellation: { changed: true },
        recovery: { changed: true },
      });
      await submission;
      assert.equal(
        browser.element("job-detail-title").textContent,
        "job-b",
        `${action}, lost=${lost}`,
      );
      assert.equal(browser.element("cancel-action").hidden, true);
      assert.equal(browser.element("recovery-action").hidden, true);
      assert.equal(browser.element("cancel-result").hidden, true);
      assert.equal(browser.element("recovery-result").hidden, true);
      browser.setFetch(async () =>
        browserJob("job-a", action === "cancel" ? "running" : "failed"),
      );
      await browser.api.loadJob("job-a");
      if (action === "cancel") browser.api.openCancellation();
      else browser.api.openRecovery("retry");
      browser.setFetch(async (_path, body) => {
        intents.push(body!);
        return {
          ...browserJob("job-a", "queued"),
          cancellation: { changed: true },
          recovery: { changed: true },
        };
      });
      if (action === "cancel") await browser.api.submitCancellation();
      else await browser.api.submitRecovery();
      assert.equal(
        intents[0],
        intents[1],
        "returning to a Job retains its unchanged pending interaction",
      );
    }
  }
  const browser = jobBrowserFixture(script.body);
  browser.setFetch(async () => browserJob("job-a", "running"));
  await browser.api.loadJob("job-a");
  browser.api.openCancellation();
  browser.setFetch(async () => ({
    ...browserJob("job-a", "cancel_requested"),
    cancellation: { changed: true },
  }));
  await browser.api.submitCancellation();
  const refreshing = deferred<unknown>();
  browser.setFetch(async () => {
    await refreshing.promise;
    throw new Error("old refresh failed");
  });
  browser.timers.shift()!();
  await new Promise<void>((resolve) => setImmediate(resolve));
  browser.setFetch(async () => browserJob("job-b", "failed"));
  await browser.api.loadJob("job-b");
  refreshing.resolve(undefined);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(
    browser.element("cancel-evidence").textContent,
    "No Cancellation requested from this selected Job view.",
  );
  browser.api.startOutput();
  const oldOutput = browser.sources[0]!;
  browser.api.openRecovery("retry");
  browser.setFetch(async () => ({
    ...browserJob("job-b", "queued"),
    recovery: { changed: true },
  }));
  await browser.api.submitRecovery();
  oldOutput.emit("output-end", {
    state: "complete",
    jobId: "job-b",
    completion: {
      inspection: browserJob("job-b", "failed").inspection,
      attempts: [],
    },
  });
  assert.match(browser.element("job-detail-summary").textContent, /^queued/u);
  assert.equal(browser.element("recovery-action").hidden, true);

  browser.setFetch(async () => browserJob("job-c", "running"));
  await browser.api.loadJob("job-c");
  browser.api.startOutput();
  browser.api.openCancellation();
  const cancelling = deferred<unknown>();
  browser.setFetch(async () => cancelling.promise);
  const cancellation = browser.api.submitCancellation();
  browser.sources[1]!.emit("output-end", {
    state: "complete",
    jobId: "job-c",
    completion: {
      inspection: browserJob("job-c", "succeeded").inspection,
      attempts: [],
    },
  });
  cancelling.resolve({
    ...browserJob("job-c", "running"),
    cancellation: { changed: true },
  });
  await cancellation;
  assert.match(
    browser.element("job-detail-summary").textContent,
    /^succeeded/u,
  );
  assert.equal(browser.element("cancel-action").hidden, true);

  for (const terminalFirst of [true, false]) {
    const recovering = jobBrowserFixture(script.body);
    recovering.setFetch(async () => browserJob("retry-race", "failed"));
    await recovering.api.loadJob("retry-race");
    recovering.api.openRecovery("retry");
    const delayed = deferred<unknown>();
    recovering.setFetch(async () => delayed.promise);
    const recovery = recovering.api.submitRecovery();
    recovering.element("recovery-dialog").close();
    assert.equal(recovering.element("output-start").disabled, false);
    recovering.api.startOutput();
    const newerOutput = recovering.sources[0]!;
    const completed = () =>
      newerOutput.emit("output-end", {
        state: "complete",
        jobId: "retry-race",
        completion: {
          inspection: browserJob("retry-race", "succeeded").inspection,
          attempts: [],
        },
      });
    if (terminalFirst) completed();
    delayed.resolve({
      ...browserJob("retry-race", "queued"),
      recovery: { changed: true },
    });
    await recovery;
    if (!terminalFirst) {
      assert.equal(
        newerOutput.closed,
        false,
        "recovery must not stop an observation started while its response was pending",
      );
      completed();
    }
    assert.match(
      recovering.element("job-detail-summary").textContent,
      /^succeeded/u,
    );
    assert.equal(recovering.element("cancel-action").hidden, true);
    assert.equal(recovering.element("recovery-action").hidden, true);
    assert.equal(recovering.element("recovery-result").hidden, false);
    const evidence = JSON.parse(
      recovering.element("recovery-evidence").textContent,
    );
    assert.equal(evidence.recovery.changed, true);
    assert.equal(
      evidence.inspection.job.state,
      "queued",
      "mutation evidence remains separate from newer selected evidence",
    );
  }
});

test("Quick Run freezes the previewed form and explicitly edits a new request", async (t) => {
  const installation = await createInstallation();
  const authorized = await startAuthorizedWeb(installation.env);
  t.after(async () => {
    await stopCommand(authorized.web);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  const browser = triggerBrowserFixture(script.body);
  const element = (id: string) => browser.elements.get("quick-run-" + id)!;
  element("executable").value = "/usr/bin/printf";
  element("cwd").value = installation.root;
  element("stdin").value = "opaque <input>";
  element("label").value = "exact Label";
  element("concurrency").value = "key";
  element("timing").value = "relative";
  element("delay").value = "15";
  element("delay-unit").value = "minutes";
  element("zone").value = "UTC";
  element("late-policy").value = "skip";
  element("enable").checked = true;
  const arg = new BrowserTestElement();
  arg.value = "literal * ;";
  browser.quickRunArguments.push(arg);
  const pending = deferred<Readonly<Record<string, unknown>>>();
  browser.setFetch(async () => pending.promise);
  const preview = browser.api.submitQuickRun();
  assert.equal(element("fields").disabled, true);
  browser.api.startNewQuickRun();
  await browser.api.submitQuickRun();
  assert.equal(browser.requests.length, 1);
  pending.resolve({
    ok: true,
    relativeConversion: { convertedAt: "2030-01-01T00:15:00.000Z" },
  });
  await preview;
  assert.equal(element("fields").disabled, true);
  assert.equal(element("new").hidden, false);
  assert.equal(element("new").disabled, false);
  assert.equal(element("new").textContent, "Edit as new request");
  assert.equal(element("submit").textContent, "Confirm Schedule");
  assert.equal(element("preview-time").textContent, "2030-01-01T00:15:00.000Z");
  const previewBody = JSON.parse(browser.requests[0]!.body) as Record<
    string,
    unknown
  >;
  browser.api.startNewQuickRun();
  assert.equal(element("fields").disabled, false);
  assert.equal(element("preview").hidden, true);
  element("timing").value = "now";
  element("executable").value = "/usr/bin/true";
  browser.setFetch(async () => {
    throw new Error("lost response");
  });
  await browser.api.submitQuickRun();
  const submitted = JSON.parse(browser.requests[1]!.body) as Record<
    string,
    unknown
  >;
  assert.notEqual(submitted.interactionId, previewBody.interactionId);
  assert.equal(submitted.timing, undefined);
  assert.equal(submitted.executable, "/usr/bin/true");
  assert.equal(submitted.stdin, "opaque <input>");
  assert.deepEqual(submitted.argv, ["literal * ;"]);
  assert.equal(element("fields").disabled, true);
  browser.api.startNewQuickRun();
  assert.match(browser.confirmations[0]!, /duplicate/u);
  browser.setFetch(async () => ({
    ok: true,
    result: {
      outcome: "job_accepted",
      job: { jobId: "created-job", state: "queued" },
    },
  }));
  await browser.api.submitQuickRun();
  assert.equal(browser.requests[1]!.body, browser.requests[2]!.body);
  browser.api.startNewQuickRun();
  browser.setFetch(async () => {
    throw new Error("unconfirmed request");
  });
  await browser.api.submitQuickRun();
  browser.confirmNewRequest(true);
  browser.api.startNewQuickRun();
  assert.equal(element("fields").disabled, false);
  assert.equal(browser.api.pendingQuickRunIntent(), undefined);
  assert.equal(browser.requests.length, 4, "editing never submits new work");
});

test("Quick Run links known acceptance to real Job and Schedule evidence without promoting resubmission", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  const browser = triggerBrowserFixture(script.body);
  const element = (id: string) => browser.elements.get("quick-run-" + id)!;
  element("executable").value = process.execPath;
  element("cwd").value = installation.root;
  element("label").value = "linked Quick Run";
  element("timing").value = "now";
  for (const value of ["-e", "process.stdout.write('literal <output>')"]) {
    const arg = new BrowserTestElement();
    arg.value = value;
    browser.quickRunArguments.push(arg);
  }
  let loseResponse = true;
  browser.setFetch(async (path, body) => {
    const result = await httpRequest(new URL(path, authorized.pageUrl), {
      method: "POST",
      headers: authorized.headers,
      body: body!,
    });
    assert.equal(result.statusCode, 200, result.body);
    if (loseResponse) {
      loseResponse = false;
      throw new Error("accepted response lost");
    }
    return JSON.parse(result.body) as Record<string, unknown>;
  });
  await browser.api.submitQuickRun();
  assert.equal(element("submit").hidden, false);
  await browser.api.submitQuickRun();
  assert.equal(browser.requests[0]!.body, browser.requests[1]!.body);
  assert.equal(element("destination").hidden, false);
  assert.equal(element("destination").textContent, "Open Job and logs");
  const jobId = new URL(
    element("destination").href,
    authorized.pageUrl,
  ).searchParams.get("jobId")!;
  assert.equal(
    (await requestQueueJobInspect(installation.env, jobId)).job.label,
    "linked Quick Run",
  );
  assert.equal(element("submit").hidden, true);
  await browser.api.submitQuickRun();
  assert.equal(browser.requests.length, 2);
  const jobs = await requestQueueJobList(
    installation.env,
    25,
    undefined,
    undefined,
    undefined,
    "linked Quick Run",
  );
  assert.equal(jobs.jobs.length, 1);
  const jobBrowser = jobBrowserFixture(script.body);
  jobBrowser.setFetch(
    async (path) =>
      JSON.parse(
        (
          await httpRequest(new URL(path, authorized.pageUrl), {
            headers: authorized.headers,
          })
        ).body,
      ) as unknown,
  );
  await jobBrowser.api.loadJob(jobId);
  assert.equal(
    jobBrowser.element("job-detail-title").textContent,
    "linked Quick Run",
  );
  assert.equal(jobBrowser.element("output-start").disabled, false);

  browser.api.startNewQuickRun();
  assert.equal(element("submit").hidden, false);
  assert.equal(element("destination").hidden, true);
  element("timing").value = "relative";
  element("delay").value = "60";
  element("delay-unit").value = "minutes";
  element("zone").value = "UTC";
  element("late-policy").value = "skip";
  element("enable").checked = true;
  await browser.api.submitQuickRun();
  const converted = element("preview-time").textContent;
  await browser.api.submitQuickRun();
  assert.equal(browser.requests[2]!.body, browser.requests[3]!.body);
  assert.equal(element("destination").textContent, "Open Schedule");
  const scheduleId = new URL(
    element("destination").href,
    authorized.pageUrl,
  ).searchParams.get("scheduleId")!;
  const schedule = await requestQueueScheduleInspect(
    installation.env,
    scheduleId,
  );
  assert.equal(schedule.at, converted);
  assert.equal(schedule.status, "enabled");
  assert.equal(element("submit").hidden, true);
  await browser.api.submitQuickRun();
  assert.equal(browser.requests.length, 4);
  // Stopping the daemon does not stop an independent Attempt supervisor.
  await waitForJobState(installation.env, jobId, "succeeded");
});

test("Job and Schedule Next keep applied filters while draft changes wait for Apply", async (t) => {
  const installation = await createInstallation();
  const authorized = await startAuthorizedWeb(installation.env);
  t.after(async () => {
    await stopCommand(authorized.web);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  for (const kind of ["jobs", "schedules"] as const) {
    const browser = jobBrowserFixture(script.body);
    const state = new BrowserTestElement();
    state.value = kind === "jobs" ? "running" : "enabled";
    browser.selectors.set(
      kind === "jobs"
        ? 'input[name="state"]:checked'
        : 'input[name="schedule-status"]:checked',
      [state],
    );
    const label = browser.element(
      kind === "jobs" ? "label-filter" : "schedule-label-filter",
    );
    label.value = " applied <Label> ";
    browser.element("concurrency-filter").value = " exact Key ";
    const paths: string[] = [];
    browser.setFetch(async (path) => {
      paths.push(path);
      return {
        ok: true,
        page: { [kind]: [], hasMore: true, nextCursor: "opaque+cursor/=" },
      };
    });
    const load =
      kind === "jobs" ? browser.api.loadJobs : browser.api.loadSchedules;
    await load();
    label.value = "draft Label";
    state.value = kind === "jobs" ? "failed" : "disabled";
    browser.element("concurrency-filter").value = "draft Key";
    await load("opaque+cursor/=");
    const next = new URL(paths[1]!, "http://fixture.invalid").searchParams;
    assert.equal(next.get("label"), " applied <Label> ", kind);
    assert.equal(
      next.get(kind === "jobs" ? "state" : "status"),
      kind === "jobs" ? "running" : "enabled",
    );
    assert.equal(next.get("cursor"), "opaque+cursor/=");
    assert.equal(next.get("limit"), "25");
    if (kind === "jobs")
      assert.equal(next.get("concurrencyKey"), " exact Key ");
    await load();
    const applied = new URL(paths[2]!, "http://fixture.invalid").searchParams;
    assert.equal(applied.get("label"), "draft Label");
    assert.equal(applied.get("cursor"), null);
    assert.equal(
      applied.get(kind === "jobs" ? "state" : "status"),
      kind === "jobs" ? "failed" : "disabled",
    );
    label.value = "";
    browser.selectors.clear();
    browser.element("concurrency-filter").value = "";
    await load();
    assert.equal(
      new URL(paths[3]!, "http://fixture.invalid").search,
      "?limit=25",
    );
  }
});

async function scheduledCommandBrowser(t: TestContext, recurring = false) {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: ready,
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web) await stopCommand(web);
    controller.abort();
    await daemon;
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await readyPromise;
  const created = await runCommand(
    [
      "run",
      "--json",
      "--cwd",
      installation.root,
      "--label",
      "Scheduled command",
      ...(recurring
        ? ["--cron", "* * * * *", "--tz", "UTC"]
        : ["--at", "2099-01-01T00:00:00Z"]),
      "--",
      process.execPath,
      "-e",
      "process.exit(0)",
      "",
      " literal * ; $HOME 👋 ",
    ],
    installation.env,
  );
  assert.equal(created.code, 0, created.stderr);
  const { result } = JSON.parse(created.stdout) as {
    result: {
      schedule: { scheduleId: string };
      definition: { definitionId: string };
    };
  };
  const original = await requestQueueScheduleInspect(
    installation.env,
    result.schedule.scheduleId,
  );
  const definition = await requestQueueDefinitionInspect(
    installation.env,
    original.definitionId,
  );
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  const submitted: string[] = [];
  let loseResponse = false;
  let selectedRefreshGate: Promise<void> | undefined;
  const browser = scheduleEditorBrowserFixture(
    script.body,
    async (path, body) => {
      if (body !== undefined) {
        assert.equal(path, "schedule-apply");
        submitted.push(body);
      }
      const gate = path.startsWith("schedule-data?")
        ? selectedRefreshGate
        : undefined;
      if (gate) selectedRefreshGate = undefined;
      const response = await httpRequest(new URL(path, authorized.pageUrl), {
        headers: authorized.headers,
        ...(body === undefined ? {} : { method: "POST", body }),
      });
      if (gate) await gate;
      if (body !== undefined && loseResponse) {
        loseResponse = false;
        throw new Error("Lost saved response");
      }
      return response;
    },
  );
  await browser.api.load(original.scheduleId);
  browser.api.openSelected();
  await browser.drain();
  return {
    installation,
    clock,
    original,
    definition,
    browser,
    submitted,
    loseNextSave() {
      loseResponse = true;
    },
    holdNextSelectedRefresh() {
      const gate = deferred<void>();
      selectedRefreshGate = gate.promise;
      return () => gate.resolve(undefined);
    },
  };
}

test("Scheduled command editing retains keyboard focus when a post-save inspection arrives", async (t) => {
  const { installation, original, browser, holdNextSelectedRefresh } =
    await scheduledCommandBrowser(t);
  let focused = "";
  for (const id of [
    "schedule-detail",
    "schedule-editor-result",
    "schedule-command-cwd",
  ]) {
    browser.element(id).focus = () => {
      focused = id;
    };
  }
  await browser.api.load(original.scheduleId);
  assert.equal(
    focused,
    "schedule-detail",
    "deliberate inspection still receives focus",
  );
  browser.api.openSelected();
  await browser.drain();
  const releaseRefresh = holdNextSelectedRefresh();
  await browser.api.save();
  assert.equal(focused, "schedule-editor-result");
  browser.element("schedule-command-cwd").focus();
  releaseRefresh();
  await browser.drain();
  assert.equal(
    focused,
    "schedule-command-cwd",
    "background evidence must not interrupt the next keyboard edit",
  );
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, original.scheduleId))
      .currentRevision,
    original.currentRevision,
  );
  await browser.api.load(original.scheduleId);
  assert.equal(focused, "schedule-detail");
});

test("Scheduled Quick Run command fields preserve literal values and edit only one shared-Definition Schedule", async (t) => {
  const { installation, clock, original, definition, browser } =
    await scheduledCommandBrowser(t, true);
  const sibling = await requestQueueScheduleApply(installation.env, {
    definitionId: original.definitionId,
    triggerInput: original.triggerInput,
    at: "2099-01-02T00:00:00Z",
    timeZone: "UTC",
    latePolicy: "skip",
    label: "Sibling",
  });
  const siblingBefore = await requestQueueScheduleInspect(
    installation.env,
    sibling.scheduleId,
  );
  clock.advance(60_000 - (clock.now().getTime() % 60_000));
  let jobs = await requestQueueJobList(installation.env);
  for (let attempt = 0; jobs.jobs.length === 0 && attempt < 100; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 20));
    jobs = await requestQueueJobList(installation.env);
  }
  assert.equal(
    jobs.jobs.length,
    1,
    "the original Schedule Occurrence creates one Job",
  );
  const pastJob = jobs.jobs[0]!;
  await waitForJobState(installation.env, pastJob.jobId, "succeeded");
  const pastSnapshot = (
    await requestQueueJobInspect(installation.env, pastJob.jobId)
  ).snapshot;
  assert.equal(browser.element("schedule-command-fields").hidden, false);
  assert.equal(
    browser.element("schedule-command-executable").value,
    process.execPath,
  );
  assert.match(
    browser.element("schedule-definition-revision").textContent,
    /launcher.*Edit schedule/u,
  );
  assert.equal(
    browser.element("schedule-command-cwd").value,
    (original.triggerInput as { cwd: string }).cwd,
  );
  assert.equal(browser.element("schedule-editor-input").readOnly, true);
  assert.equal(
    browser.element("schedule-command-stdin-present").checked,
    false,
  );
  const argument = (index: number) =>
    browser.element("schedule-command-argv").children[index]!.children[0]!;
  assert.equal(argument(2).value, "");
  assert.equal(argument(3).value, " literal * ; $HOME 👋 ");
  await browser.api.save();
  await browser.drain();
  assert.equal(
    browser.element("schedule-editor-base").value,
    "1",
    "no-op converges",
  );
  browser.element("schedule-command-executable").value = "/usr/bin/printf";
  browser.element("schedule-command-stdin-present").checked = true;
  browser.element("schedule-command-stdin").value = "";
  browser.api.addArgument(" extra | $(literal) ");
  browser.api.editCommand();
  await browser.api.save();
  await browser.drain();
  let saved = await requestQueueScheduleInspect(
    installation.env,
    original.scheduleId,
  );
  assert.equal(saved.currentRevision, 2);
  assert.equal(saved.status, "enabled");
  assert.equal(saved.at, original.at);
  assert.equal(saved.cron, original.cron);
  assert.equal(saved.label, original.label);
  assert.deepEqual(saved.triggerInput, {
    ...(original.triggerInput as object),
    executable: "/usr/bin/printf",
    argv: [
      "-e",
      "process.exit(0)",
      "",
      " literal * ; $HOME 👋 ",
      " extra | $(literal) ",
    ],
    stdin: "",
  });
  argument(0).value = "first\nsecond";
  browser.element("schedule-command-argv").children[4]!.children[1]!.click();
  browser.element("schedule-command-stdin").value = " input\n👋 ";
  browser.api.editCommand();
  await browser.api.save();
  await browser.drain();
  saved = await requestQueueScheduleInspect(
    installation.env,
    original.scheduleId,
  );
  assert.equal(saved.currentRevision, 3);
  assert.equal(
    (saved.triggerInput as { argv: string[] }).argv[0],
    "first\nsecond",
  );
  assert.equal((saved.triggerInput as { argv: string[] }).argv.length, 4);
  assert.equal((saved.triggerInput as { stdin: string }).stdin, " input\n👋 ");
  await browser.api.save();
  await browser.drain();
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, original.scheduleId))
      .currentRevision,
    3,
  );
  browser.element("schedule-command-stdin-present").checked = false;
  browser.api.editCommand();
  await browser.api.save();
  await browser.drain();
  assert.equal(
    Object.hasOwn(
      (await requestQueueScheduleInspect(installation.env, original.scheduleId))
        .triggerInput as object,
      "stdin",
    ),
    false,
  );
  assert.deepEqual(
    (
      await requestQueueScheduleInspect(
        installation.env,
        original.scheduleId,
        1,
      )
    ).triggerInput,
    original.triggerInput,
  );
  assert.deepEqual(
    await requestQueueScheduleInspect(installation.env, sibling.scheduleId),
    siblingBefore,
  );
  assert.deepEqual(
    await requestQueueDefinitionInspect(
      installation.env,
      original.definitionId,
    ),
    definition,
  );
  assert.deepEqual(
    (await requestQueueJobInspect(installation.env, pastJob.jobId)).snapshot,
    pastSnapshot,
  );
  assert.equal(
    (await requestQueueJobList(installation.env)).jobs.length,
    1,
    "editing never reruns accepted work",
  );
});

test("Scheduled command edits reject unsupported guided values before apply and preserve corrected drafts through unknown and stale saves", async (t) => {
  const {
    installation,
    original,
    definition,
    browser,
    submitted,
    loseNextSave,
  } = await scheduledCommandBrowser(t);
  browser.element("schedule-command-executable").value = "bad\0executable";
  browser.api.editCommand();
  await browser.api.save();
  await browser.drain();
  assert.equal(
    submitted.length,
    0,
    "invalid guided command must not be saved as future work",
  );
  assert.match(
    browser.element("schedule-command-error").textContent,
    /executable|command/u,
  );
  browser.element("schedule-command-executable").value = "/usr/bin/printf";
  browser.api.editCommand();
  loseNextSave();
  await browser.api.save();
  const frozen = submitted.at(-1);
  browser.element("schedule-command-executable").value = "/usr/bin/true";
  browser.api.editCommand();
  await browser.api.save();
  await browser.drain();
  assert.equal(submitted.at(-1), frozen);
  assert.equal(
    browser.element("schedule-command-executable").value,
    "/usr/bin/true",
  );
  assert.equal(browser.element("schedule-editor-base").value, "2");
  await browser.api.save();
  await browser.drain();
  assert.equal(browser.element("schedule-editor-base").value, "3");
  await requestQueueScheduleApply(installation.env, {
    scheduleId: original.scheduleId,
    baseRevision: 3,
    definitionId: original.definitionId,
    triggerInput: original.triggerInput,
    at: "2099-01-02T00:00:00Z",
    timeZone: original.timeZone,
    latePolicy: original.latePolicy,
    label: "Concurrent edit",
  });
  browser.element("schedule-command-executable").value = "/usr/bin/printf";
  browser.api.editCommand();
  await browser.api.save();
  assert.match(
    browser.element("schedule-editor-result").textContent,
    /Reload/u,
  );
  assert.equal(browser.element("schedule-editor-base").value, "3");
  assert.equal(
    browser.element("schedule-command-executable").value,
    "/usr/bin/printf",
  );
  await requestQueueScheduleDisable(installation.env, original.scheduleId);
  browser.api.open(
    await requestQueueScheduleInspect(installation.env, original.scheduleId),
    definition,
  );
  await browser.drain();
  browser.element("schedule-command-stdin-present").checked = true;
  browser.element("schedule-command-stdin").value = "";
  browser.api.editCommand();
  await browser.api.save();
  await browser.drain();
  const disabled = await requestQueueScheduleInspect(
    installation.env,
    original.scheduleId,
  );
  assert.equal(disabled.status, "disabled");
  assert.equal(disabled.currentRevision, 5);
  assert.equal((disabled.triggerInput as { stdin: string }).stdin, "");
});

test("Scheduled command raw/guided transitions keep one draft and explicitly leave guided mode on Definition changes", async (t) => {
  const { installation, original, definition, browser } =
    await scheduledCommandBrowser(t);
  browser.element("schedule-command-executable").value = "/usr/bin/printf";
  browser.api.editCommand();
  browser.api.raw();
  assert.equal(browser.element("schedule-command-fields").hidden, true);
  assert.equal(browser.element("schedule-editor-input").readOnly, false);
  assert.equal(
    JSON.parse(browser.element("schedule-editor-input").value).executable,
    "/usr/bin/printf",
  );
  const document =
    '{ "argv": ["", "raw\\nline", " ; $HOME * "], "cwd": "/tmp", "executable": "/usr/bin/true", "stdin": "" }';
  browser.element("schedule-editor-input").value = document;
  browser.api.guided();
  assert.equal(browser.element("schedule-command-fields").hidden, false);
  assert.equal(
    browser.element("schedule-command-executable").value,
    "/usr/bin/true",
  );
  assert.equal(browser.element("schedule-command-stdin-present").checked, true);
  assert.equal(
    browser.element("schedule-command-argv").children[1]!.children[0]!.value,
    "raw\nline",
  );
  assert.equal(
    browser.element("schedule-editor-input").value,
    document,
    "entering guided mode does not rewrite raw text",
  );
  browser.element("schedule-editor-label").value = "Name only";
  await browser.api.save();
  await browser.drain();
  assert.deepEqual(
    (await requestQueueScheduleInspect(installation.env, original.scheduleId))
      .triggerInput,
    JSON.parse(document),
  );

  const other = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: { ...DEFAULT_HOST_CONFIGURATION.resources },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, other.definitionId);
  browser.api.open(
    await requestQueueScheduleInspect(installation.env, original.scheduleId),
    definition,
  );
  await browser.drain();
  browser.element("schedule-command-executable").value = "/usr/bin/printf";
  browser.api.editCommand();
  const commandDraft = browser.element("schedule-editor-input").value;
  browser.element("schedule-editor-definition").value = other.definitionId;
  browser.api.changeDefinition();
  assert.match(
    browser.element("schedule-command-mode").textContent,
    /Definition selection changed/u,
  );
  assert.equal(browser.element("schedule-command-fields").hidden, true);
  assert.equal(browser.element("schedule-editor-input").value, commandDraft);
  browser.api.guided();
  assert.equal(browser.element("schedule-command-fields").hidden, true);
  browser.element("schedule-editor-input").value =
    '{ "application": ["opaque", ""] }';
  await browser.api.save();
  await browser.drain();
  const saved = await requestQueueScheduleInspect(
    installation.env,
    original.scheduleId,
  );
  assert.equal(saved.definitionId, other.definitionId);
  assert.deepEqual(saved.triggerInput, { application: ["opaque", ""] });
  assert.equal(saved.status, "enabled");
});

test("Scheduled command recognition requires matching marker and closed shape and preserves browser-normalized values through exact JSON", async (t) => {
  const { installation, original, definition, browser } =
    await scheduledCommandBrowser(t);
  const input = original.triggerInput as {
    executable: string;
    argv: string[];
    cwd: string;
  };
  for (const candidate of [
    { ...input, extra: true },
    { ...input, stdin: null },
    { ...input, argv: [1] },
    { ...input, executable: "" },
    { ...input, cwd: "relative" },
    { executable: input.executable, argv: [] },
    { bq: { command: input.executable } },
    null,
    [input],
  ]) {
    browser.api.open({ ...original, triggerInput: candidate }, definition);
    await browser.drain();
    assert.equal(browser.element("schedule-command-fields").hidden, true);
    assert.equal(browser.element("schedule-editor-input").readOnly, false);
    assert.deepEqual(
      JSON.parse(browser.element("schedule-editor-input").value),
      candidate,
    );
  }
  for (const evidence of [
    undefined,
    null,
    { ...definition, definitionId: "another-definition" },
    {
      ...definition,
      command: {
        ...definition.command,
        arguments: ["launcher", "omqueue:managed-quick-run:v2"],
      },
    },
    {
      ...definition,
      command: { ...definition.command, arguments: ["bq", "run"] },
    },
    {
      ...definition,
      command: {
        ...definition.command,
        arguments: ["launcher", "omqueue:managed-quick-run:v1", "extra"],
      },
    },
  ]) {
    browser.api.open(original, evidence);
    await browser.drain();
    assert.equal(browser.element("schedule-command-fields").hidden, true);
    assert.equal(browser.element("schedule-editor-input").readOnly, false);
    assert.deepEqual(
      JSON.parse(browser.element("schedule-editor-input").value),
      input,
    );
  }
  for (const candidate of [
    { ...input, argv: ["first\r\nsecond", "", "tail\r"] },
    { ...input, stdin: "\r\nline\rfinal\n" },
    { ...input, executable: "/tmp/exe\nname" },
    { ...input, cwd: "/tmp/dir\rname" },
  ]) {
    const created = await requestQueueScheduleApply(installation.env, {
      definitionId: original.definitionId,
      triggerInput: candidate,
      at: "2099-01-01T00:00:00Z",
      timeZone: "UTC",
      latePolicy: "skip",
    });
    const inspection = await requestQueueScheduleInspect(
      installation.env,
      created.scheduleId,
    );
    browser.api.open(inspection, definition);
    await browser.drain();
    assert.equal(browser.element("schedule-command-fields").hidden, true);
    assert.match(
      browser.element("schedule-command-mode").textContent,
      /line endings/u,
    );
    const raw = browser.element("schedule-editor-input").value;
    browser.element("schedule-editor-label").value = "Only name changed";
    await browser.api.save();
    await browser.drain();
    assert.equal(browser.element("schedule-editor-input").value, raw);
    const saved = await requestQueueScheduleInspect(
      installation.env,
      created.scheduleId,
    );
    assert.deepEqual(saved.triggerInput, candidate);
    assert.equal(saved.status, "disabled");
    assert.equal(saved.at, inspection.at);
  }
});

test("Scheduled command-only edits preserve an unedited Label even when its input control normalizes line breaks", async (t) => {
  const { installation, original, definition, browser } =
    await scheduledCommandBrowser(t);
  const label = " first\r\nsecond 👋 ";
  await requestQueueScheduleApply(installation.env, {
    scheduleId: original.scheduleId,
    baseRevision: 1,
    definitionId: original.definitionId,
    triggerInput: original.triggerInput,
    at: original.at!,
    timeZone: original.timeZone,
    latePolicy: original.latePolicy,
    label,
  });
  browser.api.open(
    await requestQueueScheduleInspect(installation.env, original.scheduleId),
    definition,
  );
  await browser.drain();
  assert.equal(
    browser.element("schedule-editor-label").value,
    " firstsecond 👋 ",
  );
  browser.element("schedule-command-executable").value = "/usr/bin/printf";
  browser.api.editCommand();
  await browser.api.save();
  await browser.drain();
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, original.scheduleId))
      .label,
    label,
  );
});

test("Selected Schedule retains opaque editing when its related Definition evidence is unavailable", async (t) => {
  const { original } = await scheduledCommandBrowser(t);
  const installation = await createInstallation("oq-");
  const runtimeRoot = join(
    installation.env.XDG_RUNTIME_DIR as string,
    "omqueue",
  );
  await mkdir(runtimeRoot, { recursive: true, mode: 0o700 });
  const operations: string[] = [];
  const queue = createNetServer((socket) => {
    const chunks: Buffer[] = [];
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.on("end", () => {
      const request = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
        operation: string;
      };
      operations.push(request.operation);
      socket.end(
        JSON.stringify(
          request.operation === "schedule inspect"
            ? { protocolVersion: 1, ok: true, result: original }
            : {
                protocolVersion: 1,
                ok: false,
                error: {
                  code: "QUEUE_DAEMON_UNAVAILABLE",
                  message: "Definition evidence unavailable.",
                  evidence: {},
                  nextAction: "Restore the Queue and reload selected evidence.",
                },
              },
        ) + "\n",
      );
    });
  });
  const socketPath = join(runtimeRoot, "queue.sock");
  await new Promise<void>((resolve, reject) => {
    queue.once("error", reject);
    queue.listen(socketPath, resolve);
  });
  await chmod(socketPath, 0o600);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web) await stopCommand(web);
    await new Promise<void>((resolve) => queue.close(() => resolve()));
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const response = await httpRequest(
    new URL(
      "schedule-data?scheduleId=" + original.scheduleId,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(response.statusCode, 200, response.body);
  assert.deepEqual(operations, ["schedule inspect", "definition inspect"]);
  const projection = JSON.parse(response.body) as {
    definition: unknown;
    definitionDiagnostic: { code: string };
  };
  assert.equal(projection.definition, null);
  assert.equal(
    projection.definitionDiagnostic.code,
    "QUEUE_DAEMON_UNAVAILABLE",
  );
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  const browser = scheduleEditorBrowserFixture(script.body, async (path) =>
    httpRequest(new URL(path, authorized.pageUrl), {
      headers: authorized.headers,
    }),
  );
  await browser.api.load(original.scheduleId);
  assert.equal(
    browser.element("schedule-detail-title").textContent,
    original.label,
  );
  browser.api.openSelected();
  await browser.drain();
  assert.equal(browser.element("schedule-command-fields").hidden, true);
  assert.equal(browser.element("schedule-editor-input").readOnly, false);
  assert.deepEqual(
    JSON.parse(browser.element("schedule-editor-input").value),
    original.triggerInput,
  );
  assert.match(
    browser.element("schedule-definition-command").textContent,
    /unavailable/u,
  );
});

test("Schedule editor creates then saves consecutive edits on the same identity through real Web and Queue boundaries", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  const submitted: string[] = [];
  let loseSaveResponse = false;
  let unavailableDefinitionDiscovery = false;
  const browser = scheduleEditorBrowserFixture(
    script.body,
    async (path, body) => {
      if (
        path.startsWith("run-definitions-data") &&
        unavailableDefinitionDiscovery
      ) {
        return {
          statusCode: 503,
          headers: {},
          body: JSON.stringify({
            ok: false,
            diagnostic: {
              message: "Unavailable",
              nextAction: "Retry discovery.",
            },
          }),
        };
      }
      if (body !== undefined) submitted.push(body);
      const response = await httpRequest(new URL(path, authorized.pageUrl), {
        headers: authorized.headers,
        ...(body === undefined ? {} : { method: "POST", body }),
      });
      if (body !== undefined && loseSaveResponse) {
        loseSaveResponse = false;
        throw new Error("Simulated browser response loss after durable save.");
      }
      return response;
    },
  );
  browser.api.open();
  await browser.drain();
  browser.element("schedule-editor-definition").value = definition.definitionId;
  const rawInput =
    '{\n  "literal": [null, " keep spacing ", {"opaque": true}]\n}';
  browser.element("schedule-editor-input").value = rawInput;
  browser.element("schedule-editor-mode").value = "cron";
  browser.element("schedule-editor-cron").value = "0 9 * * 1-5";
  browser.element("schedule-editor-zone").value = "UTC";
  browser.element("schedule-editor-enable").checked = true;
  await browser.api.save();
  await browser.drain();
  const scheduleId = browser.element("schedule-editor-id").value;
  assert.notEqual(
    scheduleId,
    "",
    "successful creation must become editing the returned identity",
  );
  assert.equal(browser.element("schedule-editor-base").value, "1");
  assert.equal(
    browser.element("schedule-editor-submit").textContent,
    "Save changes",
  );
  assert.equal(browser.element("schedule-editor-enable-choice").hidden, true);
  await browser.api.save();
  await browser.drain();
  assert.equal(
    submitted[1],
    submitted[0],
    "unchanged save replays the frozen creation request",
  );
  for (const [index, cron] of ["30 9 * * 1-5", "0 10 * * 1-5"].entries()) {
    browser.element("schedule-editor-cron").value = cron;
    await browser.api.save();
    await browser.drain();
    assert.equal(
      browser.element("schedule-editor-base").value,
      String(index + 2),
    );
    const current = await requestQueueScheduleInspect(
      installation.env,
      scheduleId,
    );
    assert.equal(current.currentRevision, index + 2);
    assert.equal(current.status, "enabled");
    assert.deepEqual(current.triggerInput, JSON.parse(rawInput));
    assert.equal(current.definitionId, definition.definitionId);
    assert.equal(browser.element("schedule-editor-input").value, rawInput);
    assert.equal(browser.element("schedule-editor-id").value, scheduleId);
  }
  assert.equal(
    new Set(submitted.map((body) => JSON.parse(body).interactionId)).size,
    3,
  );
  browser.api.open(
    await requestQueueScheduleInspect(installation.env, scheduleId),
  );
  await browser.drain();
  assert.equal(
    browser.element("schedule-editor-cron").value,
    "0 10 * * 1,2,3,4,5",
  );
  assert.equal(browser.element("schedule-editor-base").value, "3");
  assert.equal(
    browser.element("schedule-editor-heading").textContent,
    "Edit schedule",
  );

  browser.element("schedule-editor-cron").value = "30 10 * * 1-5";
  loseSaveResponse = true;
  await browser.api.save();
  assert.match(
    browser.element("schedule-editor-result").textContent,
    /Retry unchanged/u,
  );
  assert.equal(
    browser.element("schedule-editor-submit").textContent,
    "Retry unchanged save",
  );
  const lostRequest = submitted.at(-1);
  browser.element("schedule-editor-label").value = "Draft after interruption";
  await browser.api.save();
  await browser.drain();
  assert.equal(
    submitted.at(-1),
    lostRequest,
    "unknown outcome must replay the original request even when draft fields changed",
  );
  assert.equal(browser.element("schedule-editor-base").value, "4");
  assert.equal(
    browser.element("schedule-editor-label").value,
    "Draft after interruption",
  );
  await browser.api.save();
  await browser.drain();
  const afterDraft = await requestQueueScheduleInspect(
    installation.env,
    scheduleId,
  );
  assert.equal(afterDraft.currentRevision, 5);
  assert.equal(afterDraft.label, "Draft after interruption");

  browser.element("schedule-editor-input").value = "{ invalid json";
  await browser.api.save();
  assert.equal(
    browser.element("schedule-editor-input").value,
    "{ invalid json",
  );
  assert.equal(browser.element("schedule-editor-base").value, "5");
  browser.element("schedule-editor-input").value = rawInput;
  browser.element("schedule-editor-label").value = "Repaired input";
  await browser.api.save();
  await browser.drain();
  assert.equal(browser.element("schedule-editor-base").value, "6");
  await requestQueueScheduleApply(installation.env, {
    scheduleId,
    baseRevision: 6,
    definitionId: definition.definitionId,
    triggerInput: JSON.parse(rawInput) as unknown,
    cron: "0 11 * * *",
    timeZone: "UTC",
    latePolicy: "skip",
    label: "Concurrent edit",
  });
  browser.element("schedule-editor-cron").value = "0 12 * * *";
  await browser.api.save();
  assert.match(
    browser.element("schedule-editor-result").textContent,
    /changed[\s\S]*Reload/u,
  );
  assert.equal(browser.element("schedule-editor-cron").value, "0 12 * * *");
  assert.equal(browser.element("schedule-editor-base").value, "6");
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, scheduleId)).label,
    "Concurrent edit",
  );

  await requestQueueScheduleDisable(installation.env, scheduleId);
  unavailableDefinitionDiscovery = true;
  browser.api.open(
    await requestQueueScheduleInspect(installation.env, scheduleId),
  );
  await browser.drain();
  assert.equal(
    browser.element("schedule-editor-definition").value,
    definition.definitionId,
    "failed discovery must not discard the selected Schedule's reference",
  );
  browser.element("schedule-editor-label").value = "";
  await browser.api.save();
  await browser.drain();
  const disabled = await requestQueueScheduleInspect(
    installation.env,
    scheduleId,
  );
  assert.equal(disabled.status, "disabled");
  assert.equal(disabled.label, undefined);
  assert.equal(disabled.definitionId, definition.definitionId);
  assert.deepEqual(disabled.triggerInput, JSON.parse(rawInput));
  await browser.api.save();
  await browser.drain();
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, scheduleId))
      .currentRevision,
    disabled.currentRevision,
  );

  unavailableDefinitionDiscovery = false;
  browser.api.open();
  await browser.drain();
  browser.element("schedule-editor-definition").value = definition.definitionId;
  browser.element("schedule-editor-mode").value = "relative";
  browser.element("schedule-editor-delay").value = "10";
  browser.element("schedule-editor-delay-unit").value = "minutes";
  await browser.api.save();
  await browser.drain();
  const relativeId = browser.element("schedule-editor-id").value;
  const relative = await requestQueueScheduleInspect(
    installation.env,
    relativeId,
  );
  assert.equal(
    browser.element("schedule-editor-mode").value,
    "at",
    "a later name-only save must not reinterpret the original relative delay",
  );
  assert.equal(browser.element("schedule-editor-at").value, relative.at);
  const relativeRequest = submitted.at(-1);
  await browser.api.save();
  await browser.drain();
  assert.equal(
    submitted.at(-1),
    relativeRequest,
    "unchanged replay must still use the frozen relative request",
  );
  browser.element("schedule-editor-label").value =
    "Name only after relative creation";
  await browser.api.save();
  await browser.drain();
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, relativeId)).at,
    relative.at,
  );
});

test("Schedule editor accepts corrected input after explicit Queue frame rejection", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["--version"],
        workingDirectory: installation.root,
      },
      triggerInputSchema: true,
      resourceLimits: { ...DEFAULT_HOST_CONFIGURATION.resources },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  const submissions: string[] = [];
  const outcomes: { ok: boolean; diagnostic?: { code: string } }[] = [];
  const browser = scheduleEditorBrowserFixture(
    script.body,
    async (path, body) => {
      const response = await httpRequest(new URL(path, authorized.pageUrl), {
        headers: authorized.headers,
        ...(body === undefined ? {} : { method: "POST", body }),
      });
      if (body !== undefined) {
        submissions.push(body);
        outcomes.push(JSON.parse(response.body));
      }
      return response;
    },
  );
  browser.api.open();
  await browser.drain();
  browser.element("schedule-editor-definition").value = definition.definitionId;
  browser.element("schedule-editor-mode").value = "cron";
  browser.element("schedule-editor-cron").value = "0-58 0-22 1-30 1-11 0-5";
  browser.element("schedule-editor-zone").value = "UTC";
  const envelope = {
    interactionId: "a0000000-0000-4000-8000-000000000001",
    enable: false,
    schedule: {
      definitionId: definition.definitionId,
      inputDocument: JSON.stringify(""),
      timeZone: "UTC",
      latePolicy: "skip",
      timing: { mode: "cron", cron: "0-58 0-22 1-30 1-11 0-5" },
    },
  };
  // The browser body fits, but canonical cron expansion crosses the Queue frame.
  const padding =
    PROTOCOL_FRAME_BYTES - Buffer.byteLength(JSON.stringify(envelope)) - 104;
  browser.element("schedule-editor-input").value = JSON.stringify(
    "x".repeat(padding),
  );
  await browser.api.save();
  assert.ok(Buffer.byteLength(submissions[0]!) < PROTOCOL_FRAME_BYTES);
  assert.equal(outcomes[0]?.diagnostic?.code, "PROTOCOL_FRAME_TOO_LARGE");

  browser.element("schedule-editor-input").value = "{}";
  await browser.api.save();
  await browser.drain();
  assert.equal(
    outcomes[1]?.ok,
    true,
    "an explicit rejection must allow a corrected request",
  );
  assert.notEqual(
    JSON.parse(submissions[0]!).interactionId,
    JSON.parse(submissions[1]!).interactionId,
  );
  const saved = await requestQueueScheduleInspect(
    installation.env,
    browser.element("schedule-editor-id").value,
  );
  assert.deepEqual(saved.triggerInput, {});
  assert.equal(saved.status, "disabled");
});

test("Schedule editor applies exact, relative, and cron timing with convergence, stale protection, partial enablement, and retry safety", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;

  const schedulePage = await httpRequest(
    new URL("schedules", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(schedulePage.statusCode, 200);
  for (const field of ["id", "base"]) {
    assert.match(
      schedulePage.body,
      new RegExp(`<input id="schedule-editor-${field}"[^>]*readonly`, "u"),
    );
  }
  assert.match(
    schedulePage.body,
    /<details[^>]*><summary>Advanced: execution and missed times<\/summary>[\s\S]*?id="schedule-editor-definition"[\s\S]*?id="schedule-editor-input"[\s\S]*?<\/details>/u,
  );
  assert.match(
    schedulePage.body,
    /<details[^>]*><summary>Technical details<\/summary>[\s\S]*?id="schedule-editor-base"[\s\S]*?<\/details>/u,
  );
  assert.match(
    schedulePage.body,
    /<details[^>]*><summary>Advanced: find by identity<\/summary>[\s\S]*?id="schedule-direct"[\s\S]*?<\/details>/u,
  );
  assert.doesNotMatch(schedulePage.body, /Schedule workbench/u);
  assert.match(
    schedulePage.body,
    /id="schedule-edit-current"[^>]*>Edit schedule<\/button>/u,
  );
  assert.ok(
    schedulePage.body.indexOf('id="schedule-editor-label"') <
      schedulePage.body.indexOf('id="schedule-editor-definition"'),
  );
  assert.ok(
    schedulePage.body.indexOf('id="schedule-editor-mode"') <
      schedulePage.body.indexOf('id="schedule-editor-definition"'),
  );
  assert.match(
    schedulePage.body,
    /<h2 id="schedule-editor-heading" tabindex="-1">Create a Schedule/u,
  );
  assert.match(
    schedulePage.body,
    /<form id="schedule-editor"[^>]+novalidate hidden>/u,
  );
  assert.match(schedulePage.body, /Enabled Job Definition/u);
  assert.match(schedulePage.body, /Trigger input \(exact JSON\)/u);
  assert.match(schedulePage.body, /Exact one-time instant/u);
  assert.match(schedulePage.body, /Relative delay/u);
  assert.match(schedulePage.body, /Five-field numeric cron/u);
  assert.match(
    schedulePage.body,
    /After apply succeeds, separately enable future Occurrences/u,
  );
  assert.match(schedulePage.body, /role="status" tabindex="-1" hidden/u);
  assert.match(
    schedulePage.body,
    /data-schedule-editor-error[^>]+role="alert"/u,
  );
  const scheduleScript = await httpRequest(
    new URL("app.js", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.match(
    scheduleScript.body,
    /selectedScheduleInspection = undefined;[\s\S]*schedule-edit-current["']\)\.hidden = true/u,
  );
  assert.match(
    scheduleScript.body,
    /schedule\.status === ["']completed["'] \|\| schedule\.status === ["']archived["']/u,
  );
  assert.match(
    scheduleScript.body,
    /diagnostic\.code === ["']SCHEDULE_UPDATE_REJECTED["'][\s\S]*schedule\/baseRevision/u,
  );
  assert.match(scheduleScript.body, /scheduleDefinitionRequestSequence/u);
  assert.match(
    scheduleScript.body,
    /definition\.commandExecutable \+ ["'] · revision /u,
  );

  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: process.execPath,
        arguments: ["-e", "process.exit(0)"],
        workingDirectory: tmpdir(),
      },
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: { subject: { type: "string" } },
        required: ["subject"],
        additionalProperties: false,
      },
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  const post = async (body: unknown, headers = authorized.headers) =>
    await httpRequest(new URL("schedule-apply", authorized.pageUrl), {
      method: "POST",
      headers,
      body: JSON.stringify(body),
    });
  const schedule = (
    timing: unknown,
    inputDocument = '{"subject":"accepted"}',
  ) => ({
    definitionId: definition.definitionId,
    inputDocument,
    timeZone: "America/New_York",
    latePolicy: "skip",
    timing,
  });

  const exactIntent = {
    interactionId: "a0000000-0000-4000-8000-000000000101",
    enable: true,
    schedule: {
      ...schedule({ mode: "at", at: "2035-11-04T01:30:00-04:00" }),
      label: "DST first instant",
    },
  };
  const exactResponse = await post(exactIntent);
  assert.equal(exactResponse.statusCode, 200, exactResponse.body);
  const exactBody = JSON.parse(exactResponse.body) as {
    outcome: string;
    apply: { scheduleId: string; revision: number };
    enable: { status: string };
  };
  assert.equal(exactBody.outcome, "applied_and_enabled");
  assert.equal(exactBody.enable.status, "enabled");
  const exactReplay = JSON.parse((await post(exactIntent)).body) as {
    apply: { scheduleId: string; revision: number };
  };
  assert.deepEqual(exactReplay.apply, exactBody.apply);

  const enabledRevision = JSON.parse(
    (
      await post({
        ...exactIntent,
        interactionId: "a0000000-0000-4000-8000-000000000109",
        enable: false,
        schedule: {
          ...exactIntent.schedule,
          scheduleId: exactBody.apply.scheduleId,
          baseRevision: exactBody.apply.revision,
          label: "DST first instant revised",
        },
      })
    ).body,
  ) as {
    outcome: string;
    apply: { revision: number; status: string };
  };
  assert.equal(enabledRevision.outcome, "applied");
  assert.equal(enabledRevision.apply.revision, 2);
  assert.equal(enabledRevision.apply.status, "enabled");

  const relativeIntent = {
    interactionId: "a0000000-0000-4000-8000-000000000102",
    enable: false,
    schedule: schedule({ mode: "relative", delay: "1.25", unit: "minutes" }),
  };
  const relativeBody = JSON.parse((await post(relativeIntent)).body) as {
    outcome: string;
    apply: { scheduleId: string };
    relativeConversion: { convertedAt: string; rounding: string };
  };
  assert.equal(relativeBody.outcome, "applied_disabled");
  assert.equal(relativeBody.relativeConversion.rounding, "up_to_whole_minute");
  assert.match(relativeBody.relativeConversion.convertedAt, /:00\.000Z$/u);
  assert.equal(
    (
      await requestQueueScheduleInspect(
        installation.env,
        relativeBody.apply.scheduleId,
      )
    ).at,
    relativeBody.relativeConversion.convertedAt,
  );

  const cronIntent = {
    interactionId: "a0000000-0000-4000-8000-000000000103",
    enable: false,
    schedule: schedule({ mode: "cron", cron: "0,30 9-17 * * 1-5" }),
  };
  const cronBody = JSON.parse((await post(cronIntent)).body) as {
    apply: { scheduleId: string; revision: number };
  };
  const inspectedCron = await requestQueueScheduleInspect(
    installation.env,
    cronBody.apply.scheduleId,
  );
  assert.equal(
    inspectedCron.cron,
    "0,30 9,10,11,12,13,14,15,16,17 * * 1,2,3,4,5",
  );
  assert.equal(inspectedCron.timeZone, "America/New_York");
  const convergedIntent = {
    ...cronIntent,
    interactionId: "a0000000-0000-4000-8000-000000000104",
    schedule: {
      ...cronIntent.schedule,
      scheduleId: cronBody.apply.scheduleId,
      baseRevision: cronBody.apply.revision,
    },
  };
  const converged = JSON.parse((await post(convergedIntent)).body) as {
    apply: { changed: boolean; revision: number };
  };
  assert.equal(converged.apply.changed, false);
  assert.equal(converged.apply.revision, 1);

  const revisionIntent = {
    ...convergedIntent,
    interactionId: "a0000000-0000-4000-8000-000000000105",
    schedule: {
      ...convergedIntent.schedule,
      label: "revised",
    },
  };
  const revised = JSON.parse((await post(revisionIntent)).body) as {
    apply: { revision: number };
  };
  assert.equal(revised.apply.revision, 2);
  const newer = await post({
    ...revisionIntent,
    interactionId: "a0000000-0000-4000-8000-000000000110",
    schedule: {
      ...revisionIntent.schedule,
      baseRevision: revised.apply.revision,
      label: "newer revision",
    },
  });
  assert.equal(newer.statusCode, 200, newer.body);
  const identifiedReplay = await post(revisionIntent);
  assert.equal(identifiedReplay.statusCode, 409);
  assert.match(identifiedReplay.body, /SCHEDULE_UPDATE_REJECTED/u);
  const stale = await post({
    ...convergedIntent,
    interactionId: "a0000000-0000-4000-8000-000000000106",
    schedule: { ...convergedIntent.schedule, label: "stale different" },
  });
  assert.equal(stale.statusCode, 409);
  assert.match(stale.body, /SCHEDULE_UPDATE_REJECTED/u);
  assert.equal(
    (
      await requestQueueScheduleInspect(
        installation.env,
        cronBody.apply.scheduleId,
      )
    ).revision,
    3,
  );

  const partialIntent = {
    interactionId: "a0000000-0000-4000-8000-000000000107",
    enable: true,
    schedule: schedule({ mode: "cron", cron: "15 8 * * *" }, '{"subject":42}'),
  };
  const partial = JSON.parse((await post(partialIntent)).body) as {
    outcome: string;
    durableSchedule: { scheduleId: string; revision: number; status: string };
    enableDiagnostic: { code: string; nextAction: string };
  };
  assert.equal(partial.outcome, "partial_success");
  assert.equal(partial.durableSchedule.revision, 1);
  assert.equal(partial.durableSchedule.status, "disabled");
  assert.equal(partial.enableDiagnostic.code, "SCHEDULE_TRIGGER_INPUT_INVALID");
  assert.ok(partial.enableDiagnostic.nextAction.length > 0);
  const partialReplay = JSON.parse(
    (await post(partialIntent)).body,
  ) as typeof partial;
  assert.deepEqual(partialReplay.durableSchedule, partial.durableSchedule);
  assert.equal(
    (
      await requestQueueScheduleInspect(
        installation.env,
        partial.durableSchedule.scheduleId,
      )
    ).revision,
    1,
  );

  const oversized = JSON.parse(
    (
      await post({
        ...partialIntent,
        interactionId: "a0000000-0000-4000-8000-000000000111",
        schedule: schedule(
          { mode: "cron", cron: "20 8 * * *" },
          JSON.stringify({ subject: "x".repeat(1_100) }),
        ),
      })
    ).body,
  ) as {
    outcome: string;
    enableDiagnostic: { code: string };
  };
  assert.equal(oversized.outcome, "partial_success");
  assert.equal(
    oversized.enableDiagnostic.code,
    "SCHEDULE_TRIGGER_INPUT_TOO_LARGE",
  );

  const changedReplay = await post({ ...partialIntent, enable: false });
  assert.equal(changedReplay.statusCode, 409);
  assert.match(changedReplay.body, /WEB_SCHEDULE_APPLY_INTENT_CONFLICT/u);
  const invalidZone = await post({
    ...cronIntent,
    interactionId: "a0000000-0000-4000-8000-000000000108",
    schedule: { ...cronIntent.schedule, timeZone: "Not/A_Zone" },
  });
  assert.equal(invalidZone.statusCode, 400);
  assert.match(invalidZone.body, /SCHEDULE_APPLY_INVALID.*timeZone/u);

  const unauthorized = await post(exactIntent, {
    Origin: authorized.pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  });
  assert.equal(unauthorized.statusCode, 403);
  const closedShape = await post({
    ...exactIntent,
    operation: "schedule enable",
  });
  assert.equal(closedShape.statusCode, 400);
  assert.match(closedShape.body, /WEB_SCHEDULE_APPLY_INTENT_INVALID/u);
});

test("Schedule lifecycle preserves compatibility, completed and existing Job evidence, stable no-ops, restore, and browser authority", async (t) => {
  const installation = await createInstallation(
    "oq-",
    undefined,
    (configuration) => {
      Object.assign(
        configuration.supervision as {
          leaseHeartbeatMs: number;
          leaseStaleAfterMs: number;
          reconciliationWindowMs: number;
        },
        {
          leaseHeartbeatMs: 20,
          leaseStaleAfterMs: 40,
          reconciliationWindowMs: 40,
        },
      );
    },
  );
  const clock = new ControlledClock();
  const controller = new AbortController();
  let ready!: () => void;
  const daemonReady = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    attemptRunnerOptions: {
      afterClaim: async () => {
        throw new Error("controlled crash before supervisor launch");
      },
    },
    onReady: ready,
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await daemonReady;
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const lifecycleUrl = new URL("schedule-lifecycle", authorized.pageUrl);
  const lifecycle = async (
    interactionId: string,
    scheduleId: string,
    action: "enable" | "disable" | "archive" | "restore",
    headers = authorized.headers,
  ): Promise<HttpResult> =>
    await httpRequest(lifecycleUrl, {
      method: "POST",
      headers,
      body: JSON.stringify({ interactionId, scheduleId, action }),
    });

  const page = await httpRequest(new URL("schedules", authorized.pageUrl), {
    headers: authorized.headers,
  });
  assert.equal(page.statusCode, 200, page.body);
  assert.match(page.body, /Future Occurrence administration/u);
  assert.match(page.body, /separate Job Cancellation/u);
  assert.match(
    page.body,
    /never Cancels or rewrites an accepted Job or Execution hold/u,
  );
  assert.match(
    page.body,
    /Lifecycle interaction, blocker, and refreshed evidence/u,
  );
  assert.match(
    page.body,
    /<dialog[^>]+aria-labelledby="schedule-lifecycle-dialog-title"/u,
  );
  assert.doesNotMatch(page.body, /<button[^>]*>Delete Schedule</u);
  const script = await httpRequest(new URL("app.js", authorized.pageUrl), {
    headers: authorized.headers,
  });
  assert.match(
    script.body,
    /schedule-enable["']\)\.hidden = status !== ["']disabled/u,
  );
  assert.match(
    script.body,
    /schedule-disable["']\)\.hidden = status !== ["']enabled/u,
  );
  assert.match(
    script.body,
    /schedule-restore["']\)\.hidden = status !== ["']archived/u,
  );
  assert.match(
    script.body,
    /This one-time Schedule is completed[\s\S]*no lifecycle action is valid/u,
  );

  const definition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      ...executableDefinitionDocument("process.exit(0)"),
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: { subject: { type: "string" } },
        required: ["subject"],
        additionalProperties: false,
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  const drifted = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { subject: "ready" },
    timeZone: "UTC",
    cron: "0 6 * * *",
    latePolicy: "skip",
  });
  await requestQueueDefinitionDisable(
    installation.env,
    definition.definitionId,
  );
  const drift = await lifecycle(
    "b0000000-0000-4000-8000-000000000001",
    drifted.scheduleId,
    "enable",
  );
  assert.equal(drift.statusCode, 409, drift.body);
  const driftBody = JSON.parse(drift.body) as {
    diagnostic: { code: string };
    schedule: { inspection: { scheduleId: string; status: string } };
  };
  assert.equal(driftBody.diagnostic.code, "SCHEDULE_DEFINITION_NOT_ENABLED");
  assert.equal(driftBody.schedule.inspection.scheduleId, drifted.scheduleId);
  assert.equal(driftBody.schedule.inspection.status, "disabled");

  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const incompatible = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { subject: 42 },
    timeZone: "UTC",
    cron: "5 6 * * *",
    latePolicy: "skip",
  });
  const blocked = await lifecycle(
    "b0000000-0000-4000-8000-000000000002",
    incompatible.scheduleId,
    "enable",
  );
  assert.equal(blocked.statusCode, 409, blocked.body);
  const blockedBody = JSON.parse(blocked.body) as {
    diagnostic: {
      code: string;
      validation: { findings: readonly { evidence: { path: string } }[] };
    };
  };
  assert.equal(blockedBody.diagnostic.code, "SCHEDULE_TRIGGER_INPUT_INVALID");
  assert.equal(
    blockedBody.diagnostic.validation.findings[0]?.evidence.path,
    "/subject",
  );

  const recurringDue =
    Math.floor(clock.now().getTime() / 60_000) * 60_000 + 60_000;
  const recurringDueDate = new Date(recurringDue);
  const recurring = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { subject: "recurring" },
    timeZone: "UTC",
    cron: `${recurringDueDate.getUTCMinutes()} ${recurringDueDate.getUTCHours()} * * *`,
    latePolicy: "skip",
  });
  const enableInteraction = "b0000000-0000-4000-8000-000000000003";
  const enabled = await lifecycle(
    enableInteraction,
    recurring.scheduleId,
    "enable",
  );
  assert.equal(enabled.statusCode, 200, enabled.body);
  const enabledBody = JSON.parse(enabled.body) as {
    lifecycle: { changed: boolean; status: string };
  };
  assert.equal(enabledBody.lifecycle.changed, true);
  assert.equal(enabledBody.lifecycle.status, "enabled");
  const replay = await lifecycle(
    enableInteraction,
    recurring.scheduleId,
    "enable",
  );
  assert.deepEqual(
    (JSON.parse(replay.body) as { lifecycle: unknown }).lifecycle,
    enabledBody.lifecycle,
  );
  const noOp = await lifecycle(
    "b0000000-0000-4000-8000-000000000004",
    recurring.scheduleId,
    "enable",
  );
  assert.equal(
    (JSON.parse(noOp.body) as { lifecycle: { changed: boolean } }).lifecycle
      .changed,
    false,
  );

  clock.advance(recurringDue - clock.now().getTime());
  let heldScheduleJob:
    Awaited<ReturnType<typeof requestQueueJobInspect>> | undefined;
  for (
    let attempt = 0;
    attempt < 100 && heldScheduleJob === undefined;
    attempt += 1
  ) {
    const jobs = await requestQueueJobList(installation.env, 50);
    for (const job of jobs.jobs) {
      const inspection = await requestQueueJobInspect(
        installation.env,
        job.jobId,
      );
      if (
        inspection.job.origin.kind === "schedule" &&
        inspection.job.origin.scheduleId === recurring.scheduleId &&
        inspection.job.state === "unknown" &&
        inspection.executionHold?.status === "active"
      ) {
        heldScheduleJob = inspection;
        break;
      }
    }
    if (heldScheduleJob === undefined) {
      clock.advance(20);
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }
  assert.ok(heldScheduleJob !== undefined);
  const preservedJobId = heldScheduleJob.job.jobId;
  const preservedHold = heldScheduleJob.executionHold;

  const disabled = await lifecycle(
    "b0000000-0000-4000-8000-000000000005",
    recurring.scheduleId,
    "disable",
  );
  assert.equal(disabled.statusCode, 200, disabled.body);
  const afterDisable = await requestQueueJobInspect(
    installation.env,
    preservedJobId,
  );
  assert.equal(afterDisable.job.state, "unknown");
  assert.deepEqual(afterDisable.executionHold, preservedHold);

  const reenabled = await lifecycle(
    "b0000000-0000-4000-8000-000000000012",
    recurring.scheduleId,
    "enable",
  );
  assert.equal(reenabled.statusCode, 200, reenabled.body);
  const archived = await lifecycle(
    "b0000000-0000-4000-8000-000000000006",
    recurring.scheduleId,
    "archive",
  );
  assert.equal(archived.statusCode, 200, archived.body);
  const afterArchive = await requestQueueJobInspect(
    installation.env,
    preservedJobId,
  );
  assert.equal(afterArchive.job.state, "unknown");
  assert.deepEqual(afterArchive.executionHold, preservedHold);
  const archivedInspection = await requestQueueScheduleInspect(
    installation.env,
    recurring.scheduleId,
  );
  assert.equal(archivedInspection.status, "archived");
  assert.equal(archivedInspection.revision, recurring.revision);
  const restored = await lifecycle(
    "b0000000-0000-4000-8000-000000000007",
    recurring.scheduleId,
    "restore",
  );
  assert.equal(restored.statusCode, 200, restored.body);
  assert.equal(
    (JSON.parse(restored.body) as { lifecycle: { status: string } }).lifecycle
      .status,
    "disabled",
  );
  assert.equal(
    (await requestQueueScheduleRestore(installation.env, recurring.scheduleId))
      .changed,
    false,
  );
  const staleReplay = await lifecycle(
    enableInteraction,
    recurring.scheduleId,
    "enable",
  );
  const staleReplayBody = JSON.parse(staleReplay.body) as {
    lifecycle: { status: string };
    schedule: { inspection: { status: string } };
    statusChangedAfterLifecycle: {
      lifecycleStatus: string;
      refreshedStatus: string;
    };
  };
  assert.equal(staleReplayBody.lifecycle.status, "enabled");
  assert.equal(staleReplayBody.schedule.inspection.status, "disabled");
  assert.deepEqual(staleReplayBody.statusChangedAfterLifecycle, {
    lifecycleStatus: "enabled",
    refreshedStatus: "disabled",
  });

  const now = clock.now().getTime();
  const due = Math.ceil(now / 60_000) * 60_000 + 60_000;
  const oneTime = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: { subject: "existing Job" },
    timeZone: "UTC",
    at: new Date(due).toISOString(),
    latePolicy: "fire_once",
  });
  await requestQueueScheduleEnable(installation.env, oneTime.scheduleId);
  clock.advance(due - now);
  let completed = await requestQueueScheduleInspect(
    installation.env,
    oneTime.scheduleId,
  );
  for (
    let attempt = 0;
    completed.status !== "completed" && attempt < 100;
    attempt += 1
  ) {
    await new Promise((resolve) => setTimeout(resolve, 20));
    completed = await requestQueueScheduleInspect(
      installation.env,
      oneTime.scheduleId,
    );
  }
  assert.equal(completed.status, "completed");
  const jobId = completed.completion?.occurrence.jobId;
  assert.ok(jobId !== null && jobId !== undefined);
  const completedDisable = await lifecycle(
    "b0000000-0000-4000-8000-000000000008",
    oneTime.scheduleId,
    "disable",
  );
  assert.equal(completedDisable.statusCode, 200, completedDisable.body);
  assert.deepEqual(
    (
      JSON.parse(completedDisable.body) as {
        lifecycle: { status: string; changed: boolean };
      }
    ).lifecycle,
    {
      scheduleId: oneTime.scheduleId,
      revision: oneTime.revision,
      status: "completed",
      changed: false,
    },
  );
  const completedArchive = await lifecycle(
    "b0000000-0000-4000-8000-000000000009",
    oneTime.scheduleId,
    "archive",
  );
  assert.equal(completedArchive.statusCode, 409, completedArchive.body);
  assert.match(completedArchive.body, /SCHEDULE_COMPLETED/u);
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, oneTime.scheduleId))
      .status,
    "completed",
  );
  assert.notEqual(
    (await requestQueueJobInspect(installation.env, jobId)).job.state,
    "cancelled",
  );

  const unauthorized = await lifecycle(
    "b0000000-0000-4000-8000-000000000010",
    recurring.scheduleId,
    "enable",
    {
      Origin: authorized.pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
  );
  assert.equal(unauthorized.statusCode, 403);
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, recurring.scheduleId))
      .status,
    "disabled",
  );
  const malformed = await httpRequest(lifecycleUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      interactionId: "b0000000-0000-4000-8000-000000000011",
      scheduleId: recurring.scheduleId,
      action: "enable",
      label: "must not select effects",
    }),
  });
  assert.equal(malformed.statusCode, 400);
  assert.match(malformed.body, /WEB_SCHEDULE_LIFECYCLE_INTENT_INVALID/u);
  assert.equal(
    (await requestQueueScheduleInspect(installation.env, recurring.scheduleId))
      .status,
    "disabled",
  );
  const conflict = await lifecycle(
    enableInteraction,
    drifted.scheduleId,
    "enable",
  );
  assert.equal(conflict.statusCode, 409, conflict.body);
  assert.match(conflict.body, /WEB_SCHEDULE_LIFECYCLE_INTENT_CONFLICT/u);

  await requestQueueScheduleDisable(installation.env, drifted.scheduleId);
});

test("Schedules Dashboard discovery uses exactly one bounded Queue list request", async (t) => {
  const installation = await createInstallation("oq-");
  const runtimeRoot = join(
    installation.env.XDG_RUNTIME_DIR as string,
    "omqueue",
  );
  await mkdir(runtimeRoot, { recursive: true, mode: 0o700 });
  const socketPath = join(runtimeRoot, "queue.sock");
  const operations: Array<Record<string, unknown>> = [];
  const queue = createNetServer((socket) => {
    const chunks: Buffer[] = [];
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.on("end", () => {
      const request = JSON.parse(
        Buffer.concat(chunks).toString("utf8"),
      ) as Record<string, unknown>;
      operations.push(request);
      socket.end(
        `${JSON.stringify({
          protocolVersion: 1,
          ok: true,
          result: {
            schedules: [],
            hasMore: false,
            nextAction: "No continuation is required.",
          },
        })}\n`,
      );
    });
  });
  await new Promise<void>((resolve, reject) => {
    queue.once("error", reject);
    queue.listen(socketPath, resolve);
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await new Promise<void>((resolve) => queue.close(() => resolve()));
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const response = await httpRequest(
    new URL("schedules-data?limit=6", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(response.statusCode, 200, response.body);
  assert.deepEqual(
    operations.map(({ operation }) => operation),
    ["schedule list"],
  );
  assert.equal(operations[0]?.limit, 6);
});

test("Jobs browser preserves bounded filters and continuation and inspects complete read-only evidence", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const apiHeaders = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
  };

  const empty = await httpRequest(new URL("jobs-data?limit=1", pageUrl), {
    headers: apiHeaders,
  });
  assert.equal(empty.statusCode, 200);
  const emptyBody = JSON.parse(empty.body) as {
    readonly ok: boolean;
    readonly page: {
      readonly jobs: readonly unknown[];
      readonly hasMore: boolean;
    };
  };
  assert.equal(emptyBody.ok, true);
  assert.deepEqual(emptyBody.page.jobs, []);
  assert.equal(emptyBody.page.hasMore, false);

  const blockingDefinition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("setTimeout(() => {}, 1500)", {
      concurrencyKey: "browser-key",
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    blockingDefinition.definitionId,
  );
  const first = await requestQueueTrigger(
    installation.env,
    blockingDefinition.definitionId,
    "web-first",
    { arbitrary: "<trigger & evidence>" },
    undefined,
    undefined,
    "Shared <unsafe> Label",
  );
  await waitForJobState(installation.env, first.jobId, "running");
  const second = await requestQueueTrigger(
    installation.env,
    blockingDefinition.definitionId,
    "web-second",
    { page: 2 },
    undefined,
    undefined,
    "Shared <unsafe> Label",
  );
  await waitForJobState(installation.env, second.jobId, "queued");

  const filteredUrl = new URL("jobs-data", pageUrl);
  filteredUrl.searchParams.set("limit", "1");
  filteredUrl.searchParams.set("state", "queued");
  filteredUrl.searchParams.set("label", "Shared <unsafe> Label");
  filteredUrl.searchParams.set("concurrencyKey", "browser-key");
  const filtered = await httpRequest(filteredUrl, { headers: apiHeaders });
  assert.equal(filtered.statusCode, 200);
  const filteredBody = JSON.parse(filtered.body) as {
    readonly page: {
      readonly jobs: ReadonlyArray<{
        readonly jobId: string;
        readonly label: string;
        readonly state: string;
        readonly latestAttempt: unknown;
      }>;
      readonly hasMore: boolean;
      readonly nextCursor?: string;
      readonly nextAction: string;
    };
  };
  assert.equal(filteredBody.page.jobs[0]?.jobId, second.jobId);
  assert.equal(filteredBody.page.jobs[0]?.label, "Shared <unsafe> Label");
  assert.equal(filteredBody.page.jobs[0]?.state, "queued");
  assert.equal(filteredBody.page.jobs[0]?.latestAttempt, null);
  assert.match(filteredBody.page.nextAction, /job list/u);

  const firstPageUrl = new URL("jobs-data?limit=1", pageUrl);
  const firstPage = JSON.parse(
    (await httpRequest(firstPageUrl, { headers: apiHeaders })).body,
  ) as {
    readonly page: {
      readonly jobs: ReadonlyArray<{ readonly jobId: string }>;
      readonly hasMore: boolean;
      readonly nextCursor?: string;
    };
  };
  assert.equal(firstPage.page.jobs[0]?.jobId, second.jobId);
  assert.equal(firstPage.page.hasMore, true);
  assert.ok(firstPage.page.nextCursor !== undefined);
  const third = await requestQueueTrigger(
    installation.env,
    blockingDefinition.definitionId,
    "web-third",
    { page: 3 },
    undefined,
    undefined,
    "Newest while paging",
  );
  const nextPageUrl = new URL("jobs-data?limit=1", pageUrl);
  nextPageUrl.searchParams.set("cursor", firstPage.page.nextCursor);
  const nextPage = JSON.parse(
    (await httpRequest(nextPageUrl, { headers: apiHeaders })).body,
  ) as {
    readonly page: {
      readonly jobs: ReadonlyArray<{ readonly jobId: string }>;
    };
  };
  assert.equal(nextPage.page.jobs[0]?.jobId, first.jobId);
  assert.notEqual(nextPage.page.jobs[0]?.jobId, third.jobId);

  const noAttempt = await httpRequest(
    new URL(`job-data?jobId=${encodeURIComponent(second.jobId)}`, pageUrl),
    { headers: apiHeaders },
  );
  assert.equal(noAttempt.statusCode, 200);
  const noAttemptBody = JSON.parse(noAttempt.body) as {
    readonly inspection: {
      readonly snapshot: {
        readonly definition: {
          readonly command: { readonly executable: string };
        };
        readonly triggerInput: unknown;
      };
      readonly attempts: readonly unknown[];
    };
  };
  assert.equal(
    noAttemptBody.inspection.snapshot.definition.command.executable,
    process.execPath,
  );
  assert.deepEqual(noAttemptBody.inspection.snapshot.triggerInput, { page: 2 });
  assert.deepEqual(noAttemptBody.inspection.attempts, []);

  await waitForJobState(installation.env, first.jobId, "succeeded");
  await waitForJobState(installation.env, second.jobId, "succeeded");
  await waitForJobState(installation.env, third.jobId, "succeeded");

  const failingDefinition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument(
      'process.stdout.write("<output & evidence>" + "x".repeat(3000)); process.stderr.write("diagnostic > text"); process.exit(1)',
      { attemptOutputBytes: 8192 },
    ),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    failingDefinition.definitionId,
  );
  const failed = await requestQueueTrigger(
    installation.env,
    failingDefinition.definitionId,
    "web-failed",
    { arbitrary: ["trigger", "data"] },
    undefined,
    undefined,
    "Failed terminal Job",
  );
  const failedOnce = await waitForJobState(
    installation.env,
    failed.jobId,
    "failed",
  );
  assert.equal(failedOnce.attempts.length, 1);
  await requestQueueJobRetry(
    installation.env,
    failed.jobId,
    "web-manual-retry",
  );
  const failedTwice = await waitForJobState(
    installation.env,
    failed.jobId,
    "failed",
  );
  const retryDeadline = Date.now() + 8_000;
  let multiple = failedTwice;
  while (multiple.attempts.length < 2 && Date.now() < retryDeadline) {
    await new Promise((resolve) => setTimeout(resolve, 25));
    multiple = await requestQueueJobInspect(installation.env, failed.jobId);
  }
  assert.equal(multiple.attempts.length, 2);
  const detail = await httpRequest(
    new URL(`job-data?jobId=${encodeURIComponent(failed.jobId)}`, pageUrl),
    { headers: apiHeaders },
  );
  assert.equal(detail.statusCode, 200);
  const detailBody = JSON.parse(detail.body) as {
    readonly inspection: {
      readonly snapshot: {
        readonly definition: {
          readonly retryPolicy: { readonly maxAttempts: number };
        };
        readonly triggerInput: unknown;
      };
      readonly deadLetter: boolean;
      readonly attempts: ReadonlyArray<{
        readonly outcome?: {
          readonly code: string;
          readonly diagnostic: string;
        };
        readonly output: {
          readonly stdout: {
            readonly totalBytes: number;
            readonly omittedBytes: number;
            readonly first: unknown;
            readonly tail: {
              readonly encoding: string;
              readonly text?: string;
            };
          };
        };
      }>;
    };
  };
  assert.equal(
    detailBody.inspection.snapshot.definition.retryPolicy.maxAttempts,
    1,
  );
  assert.deepEqual(detailBody.inspection.snapshot.triggerInput, {
    arbitrary: ["trigger", "data"],
  });
  assert.equal(detailBody.inspection.deadLetter, true);
  assert.equal(detailBody.inspection.attempts.length, 2);
  assert.equal(
    detailBody.inspection.attempts[1]?.outcome?.code,
    "COMMAND_EXITED_NONZERO",
  );
  const stdout = detailBody.inspection.attempts[1]?.output.stdout;
  assert.ok(stdout !== undefined);
  assert.equal(stdout.totalBytes, 3019);
  assert.equal(stdout.omittedBytes, 0);
  assert.equal(stdout.tail.encoding, "utf8");
  assert.equal(stdout.tail.text?.length, 971);
  assert.match(detail.body, /<output & evidence>/u);

  const wrongContinuation = new URL("jobs-data?limit=1&state=failed", pageUrl);
  wrongContinuation.searchParams.set("cursor", firstPage.page.nextCursor);
  const rejectedCursor = await httpRequest(wrongContinuation, {
    headers: apiHeaders,
  });
  assert.equal(rejectedCursor.statusCode, 400);
  assert.match(rejectedCursor.body, /PROTOCOL_CURSOR_MISMATCH/u);

  const unknownQuery = await httpRequest(
    new URL("jobs-data?operation=job%20cancel", pageUrl),
    { headers: apiHeaders },
  );
  assert.equal(unknownQuery.statusCode, 400);
  assert.match(unknownQuery.body, /WEB_JOB_QUERY_INVALID/u);

  await stopCommand(daemon);
  const unavailable = await httpRequest(new URL("jobs-data?limit=1", pageUrl), {
    headers: apiHeaders,
  });
  assert.equal(unavailable.statusCode, 503);
  assert.match(unavailable.body, /QUEUE_DAEMON_UNAVAILABLE/u);
});

test("web Manual Retry preserves one Recovery identity, immutable Job evidence, and lifecycle diagnostics", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;

  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.exit(23)"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const failedJob = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-recovery-failed",
    { accepted: "immutable" },
    undefined,
    undefined,
    "Failed recovery",
  );
  const before = await waitForJobState(
    installation.env,
    failedJob.jobId,
    "failed",
  );
  const interactionId = "a5f783af-2f3c-4ddf-975c-8d18402ea344";
  const retryUrl = new URL("job-recovery", authorized.pageUrl);
  const retryBody = JSON.stringify({
    action: "retry",
    interactionId,
    jobId: failedJob.jobId,
  });
  const accepted = await httpRequest(retryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: retryBody,
  });
  assert.equal(accepted.statusCode, 200, accepted.body);
  const acceptedBody = JSON.parse(accepted.body) as {
    readonly recovery: {
      readonly changed: boolean;
      readonly manualRetry: { readonly attemptId: string };
    };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(acceptedBody.recovery.changed, true);
  assert.equal(acceptedBody.inspection.job.jobId, failedJob.jobId);
  assert.equal(
    acceptedBody.inspection.job.definitionSnapshotSha256,
    before.job.definitionSnapshotSha256,
  );
  assert.deepEqual(acceptedBody.inspection.snapshot, before.snapshot);
  assert.equal(acceptedBody.inspection.manualRetries.length, 1);

  const replay = await httpRequest(retryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: retryBody,
  });
  assert.equal(replay.statusCode, 200, replay.body);
  const replayBody = JSON.parse(replay.body) as typeof acceptedBody;
  assert.equal(replayBody.recovery.changed, false);
  assert.equal(
    replayBody.recovery.manualRetry.attemptId,
    acceptedBody.recovery.manualRetry.attemptId,
  );
  await waitForJobState(installation.env, failedJob.jobId, "failed");

  const deliberate = await httpRequest(retryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "retry",
      interactionId: "b6f783af-2f3c-4ddf-975c-8d18402ea355",
      jobId: failedJob.jobId,
    }),
  });
  assert.equal(deliberate.statusCode, 200, deliberate.body);
  const deliberateBody = JSON.parse(deliberate.body) as typeof acceptedBody;
  assert.notEqual(
    deliberateBody.recovery.manualRetry.attemptId,
    acceptedBody.recovery.manualRetry.attemptId,
  );
  const after = await waitForJobState(
    installation.env,
    failedJob.jobId,
    "failed",
  );
  assert.equal(after.attempts.length, 3);
  assert.equal(after.automaticRetries.length, 0);
  assert.equal(after.manualRetries.length, 2);

  const conflictSource = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-recovery-prior-binding",
    null,
  );
  await waitForJobState(installation.env, conflictSource.jobId, "failed");
  const priorRecoveryIdentity = "f7f783af-2f3c-4ddf-975c-8d18402ea369";
  await requestQueueJobRetry(
    installation.env,
    conflictSource.jobId,
    priorRecoveryIdentity,
  );
  const priorConflict = await httpRequest(retryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "retry",
      interactionId: priorRecoveryIdentity,
      jobId: failedJob.jobId,
    }),
  });
  assert.equal(priorConflict.statusCode, 409);
  const priorConflictBody = JSON.parse(priorConflict.body) as {
    readonly diagnostic: { readonly code: string; readonly nextAction: string };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(
    priorConflictBody.diagnostic.code,
    "RECOVERY_IDEMPOTENCY_CONFLICT",
  );
  assert.match(priorConflictBody.diagnostic.nextAction, /Recovery key/u);
  assert.equal(priorConflictBody.inspection.manualRetries.length, 2);
  await waitForJobState(installation.env, conflictSource.jobId, "failed");

  const activeDefinition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("setTimeout(() => process.exit(0), 600)"),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    activeDefinition.definitionId,
  );
  const activeJob = await requestQueueTrigger(
    installation.env,
    activeDefinition.definitionId,
    "web-recovery-active",
    null,
  );
  await waitForJobState(installation.env, activeJob.jobId, "running");
  const activeBlocked = await httpRequest(retryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "retry",
      interactionId: "d7f783af-2f3c-4ddf-975c-8d18402ea367",
      jobId: activeJob.jobId,
    }),
  });
  assert.equal(activeBlocked.statusCode, 409);
  assert.match(activeBlocked.body, /MANUAL_RETRY_BLOCKED/u);
  assert.match(activeBlocked.body, /running/u);
  await waitForJobState(installation.env, activeJob.jobId, "succeeded");

  const automaticDefinition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.exit(23)", { maxAttempts: 2 }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    automaticDefinition.definitionId,
  );
  const automaticJob = await requestQueueTrigger(
    installation.env,
    automaticDefinition.definitionId,
    "web-recovery-automatic",
    null,
  );
  await waitForJobState(installation.env, automaticJob.jobId, "retry_wait");
  const automaticBlocked = await httpRequest(retryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "retry",
      interactionId: "e7f783af-2f3c-4ddf-975c-8d18402ea368",
      jobId: automaticJob.jobId,
    }),
  });
  assert.equal(automaticBlocked.statusCode, 409);
  assert.match(automaticBlocked.body, /MANUAL_RETRY_BLOCKED/u);
  assert.match(automaticBlocked.body, /retry_wait/u);

  const succeeded = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.exit(0)"),
  );
  await requestQueueDefinitionEnable(installation.env, succeeded.definitionId);
  const succeededJob = await requestQueueTrigger(
    installation.env,
    succeeded.definitionId,
    "web-recovery-succeeded",
    null,
  );
  await waitForJobState(installation.env, succeededJob.jobId, "succeeded");
  const invalid = await httpRequest(retryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "retry",
      interactionId: "c7f783af-2f3c-4ddf-975c-8d18402ea366",
      jobId: succeededJob.jobId,
    }),
  });
  assert.equal(invalid.statusCode, 409);
  const invalidBody = JSON.parse(invalid.body) as {
    readonly diagnostic: { readonly code: string; readonly nextAction: string };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(
    invalidBody.diagnostic.code,
    "MANUAL_RETRY_NEW_TRIGGER_REQUIRED",
  );
  assert.match(invalidBody.diagnostic.nextAction, /new Trigger/u);
  assert.equal(invalidBody.inspection.job.state, "succeeded");
  await waitForJobState(installation.env, automaticJob.jobId, "failed");
});

test("web guards unknown retry and hold release with exact acknowledgement and refreshed evidence", async (t) => {
  const installation = await createInstallation(
    "omq-web-recovery-",
    undefined,
    (configuration) => {
      Object.assign(
        configuration.supervision as {
          leaseHeartbeatMs: number;
          leaseStaleAfterMs: number;
          reconciliationWindowMs: number;
        },
        {
          leaseHeartbeatMs: 20,
          leaseStaleAfterMs: 40,
          reconciliationWindowMs: 40,
        },
      );
    },
  );
  const controller = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    stopSignal: controller.signal,
    attemptRunnerOptions: {
      afterClaim: async () => {
        throw new Error("controlled crash before supervisor launch");
      },
    },
    onReady: ready,
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await readyPromise;
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.exit(0)"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);

  const releaseJob = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-hold-release",
    null,
  );
  const unknownBeforeRelease = await waitForJobState(
    installation.env,
    releaseJob.jobId,
    "unknown",
  );
  assert.equal(unknownBeforeRelease.executionHold?.status, "active");
  const recoveryUrl = new URL("job-recovery", authorized.pageUrl);
  const omittedRelease = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "release_hold",
      interactionId: "d8f783af-2f3c-4ddf-975c-8d18402ea377",
      jobId: releaseJob.jobId,
    }),
  });
  assert.equal(omittedRelease.statusCode, 409);
  assert.match(
    omittedRelease.body,
    /DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED/u,
  );
  assert.equal(
    (await requestQueueJobInspect(installation.env, releaseJob.jobId))
      .executionHold?.status,
    "active",
  );

  const releaseBody = JSON.stringify({
    action: "release_hold",
    interactionId: "d8f783af-2f3c-4ddf-975c-8d18402ea377",
    jobId: releaseJob.jobId,
    acknowledgeDuplicateEffects: true,
  });
  const released = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: releaseBody,
  });
  assert.equal(released.statusCode, 200, released.body);
  const releasedResult = JSON.parse(released.body) as {
    readonly recovery: { readonly changed: boolean };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(releasedResult.recovery.changed, true);
  assert.equal(releasedResult.inspection.job.state, "unknown");
  assert.equal(releasedResult.inspection.attempts[0]?.state, "unknown");
  assert.equal(releasedResult.inspection.executionHold?.status, "released");
  assert.equal(
    releasedResult.inspection.executionHold?.releaseReason,
    "duplicate_effects_acknowledged",
  );
  const releasedReplay = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: releaseBody,
  });
  assert.equal(releasedReplay.statusCode, 200);
  assert.equal(
    (JSON.parse(releasedReplay.body) as { recovery: { changed: boolean } })
      .recovery.changed,
    false,
  );

  const retryJob = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-unknown-retry",
    null,
  );
  const unknownBeforeRetry = await waitForJobState(
    installation.env,
    retryJob.jobId,
    "unknown",
  );
  const omittedRetry = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "retry",
      interactionId: "faf783af-2f3c-4ddf-975c-8d18402ea399",
      jobId: retryJob.jobId,
    }),
  });
  assert.equal(omittedRetry.statusCode, 409);
  assert.match(
    omittedRetry.body,
    /DUPLICATE_EFFECTS_ACKNOWLEDGEMENT_REQUIRED/u,
  );
  const acceptedRetry = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      action: "retry",
      interactionId: "faf783af-2f3c-4ddf-975c-8d18402ea399",
      jobId: retryJob.jobId,
      acknowledgeDuplicateEffects: true,
    }),
  });
  assert.equal(acceptedRetry.statusCode, 200, acceptedRetry.body);
  const retryResult = JSON.parse(acceptedRetry.body) as {
    readonly recovery: {
      readonly changed: boolean;
      readonly manualRetry: {
        readonly duplicateEffectsAcknowledged: boolean;
      };
    };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(retryResult.recovery.changed, true);
  assert.equal(
    retryResult.recovery.manualRetry.duplicateEffectsAcknowledged,
    true,
  );
  assert.equal(retryResult.inspection.attempts[0]?.state, "unknown");
  assert.equal(retryResult.inspection.executionHold?.status, "released");
  assert.equal(
    retryResult.inspection.executionHold?.attemptId,
    unknownBeforeRetry.executionHold?.attemptId,
  );
});

test("web preserves exact Schedule overlap recovery blockers and accepts the same intent after repair", async (t) => {
  const installation = await createInstallation();
  const clock = new ControlledClock();
  const controller = new AbortController();
  let ready!: () => void;
  const daemonReady = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    clock,
    stopSignal: controller.signal,
    onReady: ready,
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    controller.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await daemonReady;
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.exit(23)"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const schedule = await requestQueueScheduleApply(installation.env, {
    definitionId: definition.definitionId,
    triggerInput: null,
    timeZone: "UTC",
    cron: "* * * * *",
    latePolicy: "fire_once",
  });
  await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  const firedJobs = async (): Promise<readonly string[]> =>
    (await requestQueueEventCatchUp(installation.env, 200)).events
      .filter(
        (event) =>
          event.scheduleId === schedule.scheduleId &&
          event.eventCode === "SCHEDULE_OCCURRENCE_FIRED" &&
          event.jobId !== undefined,
      )
      .map((event) => event.jobId as string);
  let jobs = await firedJobs();
  for (let attempt = 0; jobs.length < 1 && attempt < 100; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 20));
    jobs = await firedJobs();
  }
  const sourceJobId = jobs[0];
  assert.ok(sourceJobId !== undefined);
  await waitForJobState(installation.env, sourceJobId, "failed");

  await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      definitionId: definition.definitionId,
      baseRevision: 1,
      ...executableDefinitionDocument(
        "setTimeout(() => process.exit(23), 1500)",
      ),
    }),
  );
  clock.advance(60_000);
  jobs = await firedJobs();
  for (let attempt = 0; jobs.length < 2 && attempt < 100; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 20));
    jobs = await firedJobs();
  }
  const blockingJobId = jobs[1];
  assert.ok(blockingJobId !== undefined);
  await waitForJobState(installation.env, blockingJobId, "running");
  const interactionId = "bcf783af-2f3c-4ddf-975c-8d18402ea3bb";
  const intent = JSON.stringify({
    action: "retry",
    interactionId,
    jobId: sourceJobId,
  });
  const blocked = await httpRequest(
    new URL("job-recovery", authorized.pageUrl),
    { method: "POST", headers: authorized.headers, body: intent },
  );
  assert.equal(blocked.statusCode, 409);
  const blockedBody = JSON.parse(blocked.body) as {
    readonly diagnostic: {
      readonly code: string;
      readonly evidence: Readonly<Record<string, unknown>>;
      readonly nextAction: string;
    };
  };
  assert.equal(blockedBody.diagnostic.code, "MANUAL_RETRY_BLOCKED");
  assert.deepEqual(blockedBody.diagnostic.evidence, {
    jobId: sourceJobId,
    scheduleId: schedule.scheduleId,
    blockingJobId,
    blockingState: "running",
  });
  assert.match(blockedBody.diagnostic.nextAction, /blocking Job/u);
  await waitForJobState(installation.env, blockingJobId, "failed");
  const accepted = await httpRequest(
    new URL("job-recovery", authorized.pageUrl),
    { method: "POST", headers: authorized.headers, body: intent },
  );
  assert.equal(accepted.statusCode, 200, accepted.body);
  assert.equal(
    (JSON.parse(accepted.body) as { recovery: { changed: boolean } }).recovery
      .changed,
    true,
  );
});

test("web cancels one waiting Job by stable identity and refreshes exact selected evidence", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };

  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("setTimeout(() => {}, 2000)", {
      concurrencyKey: "web-cancel-waiting",
    }),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const blocker = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-cancel-waiting-blocker",
    null,
  );
  await waitForJobState(installation.env, blocker.jobId, "running");
  const candidate = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-cancel-waiting-candidate",
    null,
    undefined,
    undefined,
    "Cancel this waiting Job",
  );
  await waitForJobState(installation.env, candidate.jobId, "queued");

  const cancellation = await httpRequest(new URL("job-cancel", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      interactionId: "b5f783af-2f3c-4ddf-975c-8d18402ea344",
      jobId: candidate.jobId,
    }),
  });
  assert.equal(cancellation.statusCode, 200, cancellation.body);
  const body = JSON.parse(cancellation.body) as {
    readonly ok: boolean;
    readonly cancellation: {
      readonly changed: boolean;
      readonly job: { readonly jobId: string };
      readonly cancellation: {
        readonly attemptId: null;
        readonly status: string;
        readonly requestedAt: string;
        readonly resolvedAt: string;
      };
    };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(body.ok, true);
  assert.equal(body.cancellation.changed, true);
  assert.equal(body.cancellation.job.jobId, candidate.jobId);
  assert.equal(body.cancellation.cancellation.attemptId, null);
  assert.equal(body.cancellation.cancellation.status, "cancelled");
  assert.equal(
    body.cancellation.cancellation.requestedAt,
    body.cancellation.cancellation.resolvedAt,
  );
  assert.equal(body.inspection.job.jobId, candidate.jobId);
  assert.equal(body.inspection.job.state, "cancelled");
  assert.equal(body.inspection.attempts.length, 0);
  assert.equal(body.inspection.cancellation?.status, "cancelled");

  const duplicate = await httpRequest(new URL("job-cancel", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      interactionId: "b5f783af-2f3c-4ddf-975c-8d18402ea344",
      jobId: candidate.jobId,
    }),
  });
  assert.equal(duplicate.statusCode, 200);
  const duplicateBody = JSON.parse(duplicate.body) as {
    readonly cancellation: { readonly changed: boolean };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(duplicateBody.cancellation.changed, false);
  assert.equal(duplicateBody.inspection.job.state, "cancelled");
  assert.equal(
    duplicateBody.inspection.cancellation?.requestId,
    body.inspection.cancellation?.requestId,
  );

  const conflictingReplay = await httpRequest(new URL("job-cancel", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      interactionId: "b5f783af-2f3c-4ddf-975c-8d18402ea344",
      jobId: blocker.jobId,
    }),
  });
  assert.equal(conflictingReplay.statusCode, 400);
  assert.match(conflictingReplay.body, /WEB_CANCELLATION_INTENT_CONFLICT/u);
  assert.equal(
    (await requestQueueJobInspect(installation.env, blocker.jobId)).job.state,
    "running",
  );
  await waitForJobState(installation.env, blocker.jobId, "succeeded");
});

test("web requests active Cancellation and preserves confirmed terminal Queue evidence", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("setInterval(() => {}, 1000)"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-cancel-active",
    null,
    undefined,
    undefined,
    "Active Cancellation",
  );
  await waitForJobState(installation.env, job.jobId, "running");

  const accepted = await httpRequest(new URL("job-cancel", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      interactionId: "b9557e8e-bfee-409e-b47b-70f7806417de",
      jobId: job.jobId,
    }),
  });
  assert.equal(accepted.statusCode, 200, accepted.body);
  const acceptedBody = JSON.parse(accepted.body) as {
    readonly interactionId: string;
    readonly cancellation: {
      readonly changed: boolean;
      readonly cancellation: { readonly requestId: string };
    };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(
    acceptedBody.interactionId,
    "b9557e8e-bfee-409e-b47b-70f7806417de",
  );
  assert.equal(acceptedBody.cancellation.changed, true);
  assert.equal(acceptedBody.inspection.job.jobId, job.jobId);
  assert.ok(
    ["cancel_requested", "cancelled"].includes(
      acceptedBody.inspection.job.state,
    ),
  );

  const terminal = await waitForJobState(
    installation.env,
    job.jobId,
    "cancelled",
  );
  assert.equal(terminal.attempts[0]?.outcome?.code, "CANCELLATION_CONFIRMED");
  assert.equal(terminal.cancellation?.status, "cancelled");
  assert.equal(
    terminal.cancellation?.requestId,
    acceptedBody.cancellation.cancellation.requestId,
  );
  assert.ok(terminal.cancellation?.signalDeliveredAt !== null);
  assert.match(terminal.attempts[0]?.outcome?.diagnostic ?? "", /confirmed/u);
});

test("web preserves terminal-race diagnostics and selected evidence without another effect", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument('process.stdout.write("naturally complete")'),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-cancel-terminal-race",
    null,
  );
  const succeeded = await waitForJobState(
    installation.env,
    job.jobId,
    "succeeded",
  );
  const response = await httpRequest(new URL("job-cancel", pageUrl), {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      interactionId: "a2446500-5eb6-40ba-9404-334deee7d438",
      jobId: job.jobId,
    }),
  });
  assert.equal(response.statusCode, 409);
  const body = JSON.parse(response.body) as {
    readonly diagnostic: { readonly code: string; readonly message: string };
    readonly inspection: Awaited<ReturnType<typeof requestQueueJobInspect>>;
  };
  assert.equal(body.diagnostic.code, "JOB_CANCELLATION_NOT_ACTIVE");
  assert.equal(body.inspection.job.jobId, job.jobId);
  assert.equal(body.inspection.job.state, "succeeded");
  assert.equal(
    body.inspection.attempts[0]?.outcome?.code,
    succeeded.attempts[0]?.outcome?.code,
  );
  assert.equal(body.inspection.cancellation, null);
});

test("web Output observation waits before claim, follows Attempts in order, and drains large independent binary streams", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const apiHeaders = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
  };

  const rejectedQuery = await httpRequest(
    new URL("output-events?jobId=first&jobId=second", pageUrl),
    { headers: apiHeaders },
  );
  assert.equal(rejectedQuery.statusCode, 400);
  assert.match(rejectedQuery.body, /WEB_OUTPUT_QUERY_INVALID/u);

  const concurrencyKey = "web-output-preclaim";
  const blockerDefinition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("setTimeout(() => {}, 750)", {
      concurrencyKey,
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    blockerDefinition.definitionId,
  );
  const blocker = await requestQueueTrigger(
    installation.env,
    blockerDefinition.definitionId,
    "web-output-blocker",
    null,
  );
  await waitForJobState(installation.env, blocker.jobId, "running");

  const marker = join(installation.root, "web-output-first-attempt");
  const targetScript = `const fs = require("node:fs");
const { once } = require("node:events");
(async () => {
  let attempt = 2;
  try { fs.writeFileSync(${JSON.stringify(marker)}, "1", { flag: "wx" }); attempt = 1; } catch {}
  const stdout = Buffer.concat([Buffer.from([0x3c, 0x6f, 0x75, 0x74, 0x3e, 0x1b, 0xff, attempt]), Buffer.alloc(70000 + attempt, 0x40 + attempt)]);
  const stderr = Buffer.concat([Buffer.from([0x3c, 0x65, 0x72, 0x72, 0x3e, 0x00, 0xfe, attempt]), Buffer.alloc(68000 + attempt, 0x50 + attempt)]);
  if (!process.stdout.write(stdout)) await once(process.stdout, "drain");
  if (!process.stderr.write(stderr)) await once(process.stderr, "drain");
  if (attempt === 1) process.exit(17);
})();`;
  const targetDefinition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument(targetScript, {
      concurrencyKey,
      attemptOutputBytes: 300_000,
      maxAttempts: 2,
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    targetDefinition.definitionId,
  );
  const target = await requestQueueTrigger(
    installation.env,
    targetDefinition.definitionId,
    "web-output-target",
    null,
  );
  assert.equal(
    (await requestQueueJobInspect(installation.env, target.jobId)).job.state,
    "queued",
  );

  const observationPromise = httpRequest(
    new URL(`output-events?jobId=${encodeURIComponent(target.jobId)}`, pageUrl),
    { headers: apiHeaders },
  );
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(
    (await requestQueueJobInspect(installation.env, target.jobId)).attempts
      .length,
    0,
  );
  const observation = await observationPromise;
  assert.equal(observation.statusCode, 200);
  assert.match(
    String(observation.headers["content-type"] ?? ""),
    /^text\/event-stream/u,
  );
  const events = outputEvents(observation.body);
  assert.equal(events[0]?.event, "output-start");
  assert.equal(events.at(-1)?.event, "output-end");
  assert.equal(events.at(-1)?.data.state, "complete");
  const completion = events.at(-1)?.data.completion;
  assert.equal(completion?.inspection.job.state, "succeeded");
  assert.deepEqual(
    completion?.attempts.map((attempt) => attempt.attemptNumber),
    [1, 2],
  );
  assert.ok(
    completion?.attempts.every(
      (attempt) =>
        attempt.streams.stdout.cursor ===
          attempt.streams.stdout.terminalTotal &&
        attempt.streams.stderr.cursor === attempt.streams.stderr.terminalTotal,
    ),
  );
  const chunks = events.flatMap((event) =>
    event.event === "output-chunk" && event.data.output !== undefined
      ? [event.data.output]
      : [],
  );
  assert.deepEqual(
    [...new Set(chunks.map((chunk) => chunk.attemptNumber))],
    [1, 2],
  );
  assert.ok(chunks.every((chunk) => chunk.endByte - chunk.startByte <= 65_536));
  assert.ok(chunks.some((chunk) => chunk.payload.encoding === "base64"));
  assert.ok(chunks.some((chunk) => chunk.payload.encoding === "utf8"));
  for (const attempt of [1, 2]) {
    for (const stream of ["stdout", "stderr"] as const) {
      const selected = chunks.filter(
        (chunk) => chunk.attemptNumber === attempt && chunk.stream === stream,
      );
      assert.ok(selected.length >= 1);
      let cursor = 0;
      for (const chunk of selected) {
        assert.equal(chunk.startByte, cursor);
        cursor = chunk.endByte;
      }
      const bytes = Buffer.concat(
        selected.map((chunk) => outputPayloadBytes(chunk.payload)),
      );
      assert.equal(bytes.at(7), attempt);
      assert.equal(
        bytes.length,
        (stream === "stdout" ? 70_008 : 68_008) + attempt,
        JSON.stringify(
          selected.map((chunk) => ({
            range: [chunk.startByte, chunk.endByte],
            endpoint: chunk.endpoint,
            encoding: chunk.payload.encoding,
          })),
        ),
      );
    }
  }

  const terminalObservation = await httpRequest(
    new URL(`output-events?jobId=${encodeURIComponent(target.jobId)}`, pageUrl),
    { headers: apiHeaders },
  );
  const terminalChunks = outputEvents(terminalObservation.body).flatMap(
    (event) =>
      event.event === "output-chunk" && event.data.output !== undefined
        ? [event.data.output]
        : [],
  );
  assert.deepEqual(
    [...new Set(terminalChunks.map((chunk) => chunk.attemptNumber))],
    [2],
  );
  const terminalEvents = outputEvents(terminalObservation.body);
  assert.equal(terminalEvents.at(-1)?.data.state, "complete");
  assert.deepEqual(
    terminalEvents
      .at(-1)
      ?.data.completion?.attempts.map((attempt) => attempt.attemptNumber),
    [2],
  );

  const retryDefinition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument(
      'process.stdout.write("manual-retry-output"); process.exit(17)',
    ),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    retryDefinition.definitionId,
  );
  const retryJob = await requestQueueTrigger(
    installation.env,
    retryDefinition.definitionId,
    "web-output-after-terminal-retry",
    null,
  );
  await waitForJobState(installation.env, retryJob.jobId, "failed");
  const beforeRetry = outputEvents(
    (
      await httpRequest(
        new URL(
          `output-events?jobId=${encodeURIComponent(retryJob.jobId)}`,
          pageUrl,
        ),
        { headers: apiHeaders },
      )
    ).body,
  );
  assert.deepEqual(
    beforeRetry
      .at(-1)
      ?.data.completion?.attempts.map((attempt) => attempt.attemptNumber),
    [1],
  );
  await requestQueueJobRetry(
    installation.env,
    retryJob.jobId,
    "web-output-after-terminal-retry-key",
  );
  await waitForJobState(installation.env, retryJob.jobId, "failed");
  let retryInspection = await requestQueueJobInspect(
    installation.env,
    retryJob.jobId,
  );
  while (retryInspection.attempts.length < 2) {
    await new Promise((resolve) => setTimeout(resolve, 25));
    retryInspection = await requestQueueJobInspect(
      installation.env,
      retryJob.jobId,
    );
  }
  const afterRetry = outputEvents(
    (
      await httpRequest(
        new URL(
          `output-events?jobId=${encodeURIComponent(retryJob.jobId)}`,
          pageUrl,
        ),
        { headers: apiHeaders },
      )
    ).body,
  );
  assert.deepEqual(
    afterRetry
      .at(-1)
      ?.data.completion?.attempts.map((attempt) => attempt.attemptNumber),
    [2],
  );
});

test("web Output observation stops cursor progress under browser sink backpressure and drains after resume", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  let stream: PausedHttpStream | undefined;
  t.after(async () => {
    if (stream !== undefined) await stream.close();
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const apiHeaders = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
  };
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument(
      'process.stdout.write("x".repeat(2_000_000))',
      { attemptOutputBytes: 3_000_000 },
    ),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-output-backpressure",
    null,
  );
  stream = await openPausedHttpStream(
    new URL(`output-events?jobId=${encodeURIComponent(job.jobId)}`, pageUrl),
    apiHeaders,
  );
  await waitForJobState(installation.env, job.jobId, "succeeded");
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.equal(
    stream.response.complete,
    false,
    "paused browser sink accepted the complete observation",
  );
  stream.resume();
  const response = await stream.result();
  stream = undefined;
  const events = outputEvents(response.body);
  const stdout = Buffer.concat(
    events.flatMap((event) =>
      event.data.output?.stream === "stdout"
        ? [outputPayloadBytes(event.data.output.payload)]
        : [],
    ),
  );
  assert.equal(stdout.length, 2_000_000);
  assert.equal(events.at(-1)?.data.state, "complete");
  assert.equal(
    events.at(-1)?.data.completion?.attempts[0]?.streams.stdout.cursor,
    2_000_000,
  );
});

test("web Output observation drains unknown snapshots and reports explicit incompleteness", async (t) => {
  const installation = await createInstallation(
    "omq-wou-",
    undefined,
    (configuration) => {
      Object.assign(
        configuration.supervision as {
          leaseHeartbeatMs: number;
          leaseStaleAfterMs: number;
          reconciliationWindowMs: number;
        },
        {
          leaseHeartbeatMs: 20,
          leaseStaleAfterMs: 40,
          reconciliationWindowMs: 40,
        },
      );
    },
  );
  const stateRoot = join(installation.env.XDG_STATE_HOME as string, "omqueue");
  const stdout = Buffer.from([0x3c, 0x75, 0x6e, 0x6b, 0x3e, 0x1b, 0xff]);
  const stderr = Buffer.from([0x65, 0x72, 0x72, 0x00, 0xfe]);
  const daemonController = new AbortController();
  let ready!: () => void;
  const readyPromise = new Promise<void>((resolve) => (ready = resolve));
  const daemon = runForegroundDaemon({
    env: installation.env,
    stopSignal: daemonController.signal,
    attemptRunnerOptions: {
      afterClaim: async (attempt: ClaimedAttempt) => {
        await ensureOutputArtifactDirectory(stateRoot);
        await Promise.all([
          writeFile(
            outputArtifactPath(stateRoot, attempt.outputArtifacts.stdout),
            stdout,
            { mode: 0o600 },
          ),
          writeFile(
            outputArtifactPath(stateRoot, attempt.outputArtifacts.stderr),
            stderr,
            { mode: 0o600 },
          ),
        ]);
        throw new Error("controlled crash before supervisor launch");
      },
    },
    onReady: ready,
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    daemonController.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await readyPromise;
  web = startCommand(["web"], installation.env);
  const webReady = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = webReady[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.exit(0)"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-output-incomplete",
    null,
  );
  const response = await httpRequest(
    new URL(`output-events?jobId=${encodeURIComponent(job.jobId)}`, pageUrl),
    {
      headers: {
        Cookie: cookie,
        Origin: pageUrl.origin,
        "Sec-Fetch-Site": "same-origin",
      },
    },
  );
  const events = outputEvents(response.body);
  const chunks = events.flatMap((event) =>
    event.data.output === undefined ? [] : [event.data.output],
  );
  assert.deepEqual(
    Buffer.concat(
      chunks
        .filter((chunk) => chunk.stream === "stdout")
        .map((chunk) => outputPayloadBytes(chunk.payload)),
    ),
    stdout,
  );
  assert.deepEqual(
    Buffer.concat(
      chunks
        .filter((chunk) => chunk.stream === "stderr")
        .map((chunk) => outputPayloadBytes(chunk.payload)),
    ),
    stderr,
  );
  assert.equal(events.at(-1)?.data.state, "incomplete");
  assert.equal(
    events.at(-1)?.data.diagnostic?.code,
    "OUTPUT_FOLLOW_INCOMPLETE",
  );
  assert.equal(events.at(-1)?.data.completion?.inspection.job.state, "unknown");
  assert.deepEqual(
    events
      .at(-1)
      ?.data.completion?.attempts.map((attempt) => attempt.attemptNumber),
    [1],
  );
});

test("web Output observation reports daemon loss without reconnecting and releases disconnected clients", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let daemonRunning = true;
  let web: RunningCommand | undefined;
  let concurrentStreams: PausedHttpStream[] = [];
  t.after(async () => {
    await Promise.all(concurrentStreams.map(async (stream) => stream.close()));
    if (web !== undefined) await stopCommand(web);
    if (daemonRunning) await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  web = startCommand(["web"], installation.env);
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const apiHeaders = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
  };

  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("setTimeout(() => {}, 10000)"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const status = await requestQueueStatus(installation.env);
  await requestStartupRemovalPreflight(
    installation.env,
    status.daemon.ownerId,
    status.daemon.pid,
  );
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-output-daemon-loss",
    null,
  );
  await waitForJobState(installation.env, job.jobId, "queued");
  concurrentStreams = await Promise.all(
    Array.from(
      { length: 12 },
      async () =>
        await openPausedHttpStream(
          new URL(
            `output-events?jobId=${encodeURIComponent(job.jobId)}`,
            pageUrl,
          ),
          apiHeaders,
        ),
    ),
  );
  await new Promise((resolve) => setTimeout(resolve, 75));
  assert.ok(concurrentStreams.every((stream) => !stream.response.complete));
  assert.doesNotMatch(web.output.stderr, /MaxListenersExceededWarning/u);
  await Promise.all(concurrentStreams.map(async (stream) => stream.close()));
  concurrentStreams = [];
  await disconnectHttpStream(
    new URL(`output-events?jobId=${encodeURIComponent(job.jobId)}`, pageUrl),
    apiHeaders,
  );
  const stillServing = await httpRequest(
    new URL("jobs-data?limit=1", pageUrl),
    {
      headers: apiHeaders,
    },
  );
  assert.equal(stillServing.statusCode, 200);
  const observation = httpRequest(
    new URL(`output-events?jobId=${encodeURIComponent(job.jobId)}`, pageUrl),
    { headers: apiHeaders },
  );
  await new Promise((resolve) => setTimeout(resolve, 75));
  await stopCommand(daemon);
  daemonRunning = false;
  const lost = outputEvents((await observation).body);
  assert.equal(lost.at(-1)?.event, "output-end");
  assert.equal(lost.at(-1)?.data.state, "daemon_lost");
  assert.equal(lost.at(-1)?.data.diagnostic?.code, "QUEUE_DAEMON_UNAVAILABLE");

  const pageAfterLoss = await httpRequest(new URL("jobs", pageUrl), {
    headers: apiHeaders,
  });
  assert.equal(pageAfterLoss.statusCode, 200);
  assert.match(pageAfterLoss.body, /Start observation/u);
  assert.match(pageAfterLoss.body, /Stop observation/u);
  assert.match(pageAfterLoss.body, /Standard output \(stdout\)/u);
  assert.match(pageAfterLoss.body, /Standard error \(stderr\)/u);
  assert.match(pageAfterLoss.body, /does not claim cross-stream ordering/u);
});

test("Advanced Definitions browses current and historical revisions, readiness, archived identities, and portable export", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;

  const created = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      command: {
        executable: "/missing/<unsafe-definition>",
        arguments: ["--first", "<literal>"],
        workingDirectory: tmpdir(),
      },
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        required: ["subject", "recipient"],
        properties: {
          subject: { type: "string" },
          recipient: { type: "string" },
        },
      },
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
      retryPolicy: { maxAttempts: 2 },
      executionTimeoutMs: 60_000,
      concurrencyKey: "definition-browser-key",
    }),
  );
  const revised = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      definitionId: created.definitionId,
      baseRevision: 1,
      ...definitionDocument("second revision"),
    }),
  );

  assert.equal(revised.revision, 2);
  const referenceSchedule = await requestQueueScheduleApply(installation.env, {
    definitionId: created.definitionId,
    triggerInput: { incompatible: true },
    timeZone: "UTC",
    cron: "0 1 * * *",
    latePolicy: "skip",
  });
  const secondReferenceSchedule = await requestQueueScheduleApply(
    installation.env,
    {
      definitionId: created.definitionId,
      triggerInput: { subject: "compatible" },
      timeZone: "UTC",
      cron: "30 1 * * *",
      latePolicy: "skip",
    },
  );
  const referenceFirstPage = await requestQueueDefinitionScheduleReferences(
    installation.env,
    created.definitionId,
    1,
    1,
  );
  assert.equal(referenceFirstPage.references.length, 1);
  assert.equal(referenceFirstPage.hasMore, true);
  assert.ok(referenceFirstPage.nextCursor !== undefined);
  const referenceEntries = [...referenceFirstPage.references];
  let referenceCursor: string | undefined = referenceFirstPage.nextCursor;
  while (referenceCursor !== undefined) {
    const page = await requestQueueDefinitionScheduleReferences(
      installation.env,
      created.definitionId,
      1,
      1,
      referenceCursor,
    );
    assert.equal(page.references.length, 1);
    referenceEntries.push(...page.references);
    referenceCursor = page.nextCursor;
  }
  assert.deepEqual(
    [...new Set(referenceEntries.map(({ scheduleId }) => scheduleId))].sort(),
    [referenceSchedule.scheduleId, secondReferenceSchedule.scheduleId].sort(),
  );
  assert.deepEqual(
    referenceEntries
      .filter(({ scheduleId }) => scheduleId === referenceSchedule.scheduleId)
      .map((reference) => reference.finding?.evidence.path)
      .sort(),
    ["/recipient", "/subject"],
  );
  await assert.rejects(
    requestQueueDefinitionScheduleReferences(
      installation.env,
      created.definitionId,
      2,
      1,
      referenceFirstPage.nextCursor,
    ),
    (error) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "PROTOCOL_CURSOR_MISMATCH",
  );
  const staleReferencePage = await requestQueueDefinitionScheduleReferences(
    installation.env,
    created.definitionId,
    1,
    1,
  );
  assert.ok(staleReferencePage.nextCursor !== undefined);
  await requestQueueScheduleApply(installation.env, {
    scheduleId: secondReferenceSchedule.scheduleId,
    baseRevision: 1,
    definitionId: created.definitionId,
    triggerInput: { subject: "compatible", recipient: "changed" },
    timeZone: "UTC",
    cron: "30 1 * * *",
    latePolicy: "skip",
  });
  await assert.rejects(
    requestQueueDefinitionScheduleReferences(
      installation.env,
      created.definitionId,
      1,
      1,
      staleReferencePage.nextCursor,
    ),
    (error) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "PROTOCOL_CURSOR_STALE",
  );

  const longRequiredProperties = Array.from(
    { length: 160 },
    (_, index) =>
      `field-${String(index).padStart(3, "0")}-${"x".repeat(12_500)}`,
  );
  const byteBoundDefinition = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      ...definitionDocument("byte-bounded compatibility"),
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        required: longRequiredProperties,
      },
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
    }),
  );
  await requestQueueScheduleApply(installation.env, {
    definitionId: byteBoundDefinition.definitionId,
    triggerInput: {},
    timeZone: "UTC",
    cron: "0 2 * * *",
    latePolicy: "skip",
  });
  const byteBoundReferences = await requestQueueDefinitionScheduleReferences(
    installation.env,
    byteBoundDefinition.definitionId,
    1,
    200,
  );
  assert.equal(byteBoundReferences.hasMore, true);
  assert.ok(
    byteBoundReferences.references.length < longRequiredProperties.length,
  );
  assert.ok(
    Buffer.byteLength(JSON.stringify(byteBoundReferences), "utf8") <
      PROTOCOL_FRAME_BYTES,
  );

  const page = await httpRequest(new URL("definitions", authorized.pageUrl), {
    headers: authorized.headers,
  });
  assert.equal(page.statusCode, 200);
  assert.match(page.body, /Advanced/u);
  assert.match(page.body, /Job Definitions/u);
  assert.match(page.body, /Inspect a stable identity directly/u);
  assert.match(page.body, /Definition editor|Apply Definition/u);
  assert.match(page.body, /Allow future Triggers/u);
  assert.match(page.body, /Archive from discovery/u);
  assert.match(page.body, /Definition status never Cancels/u);

  const list = await httpRequest(
    new URL("definitions-data?limit=25", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(list.statusCode, 200, list.body);
  const listBody = JSON.parse(list.body) as {
    readonly page: {
      readonly definitions: ReadonlyArray<{
        readonly definitionId: string;
        readonly currentRevision: number;
        readonly status: string;
        readonly commandExecutable: string;
        readonly readiness: {
          readonly ready: boolean;
          readonly findingCount: number;
        };
      }>;
    };
  };
  const listedDefinition = listBody.page.definitions.find(
    ({ definitionId }) => definitionId === created.definitionId,
  );
  assert.ok(listedDefinition !== undefined);
  assert.equal(listedDefinition.currentRevision, 2);
  assert.equal(listedDefinition.status, "disabled");
  assert.equal(listedDefinition.commandExecutable, process.execPath);
  assert.equal(listedDefinition.readiness.ready, true);

  const current = await httpRequest(
    new URL(
      `definition-data?definitionId=${encodeURIComponent(created.definitionId)}`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(current.statusCode, 200, current.body);
  const currentBody = JSON.parse(current.body) as {
    readonly inspection: {
      readonly revision: number;
      readonly command: { readonly arguments: readonly string[] };
    };
    readonly readiness: { readonly revision: number; readonly ready: boolean };
    readonly revisions: {
      readonly revisions: readonly { readonly revision: number }[];
    };
    readonly references: {
      readonly references: ReadonlyArray<{
        readonly scheduleId: string;
        readonly compatible: boolean;
        readonly protectionActive: boolean;
      }>;
    };
    readonly export: {
      readonly revision: number;
      readonly definition: unknown;
    };
  };
  assert.equal(currentBody.inspection.revision, 2);
  assert.deepEqual(currentBody.inspection.command.arguments, [
    "second revision",
  ]);
  assert.equal(currentBody.readiness.revision, 2);
  assert.equal(currentBody.readiness.ready, true);
  assert.deepEqual(
    currentBody.revisions.revisions.map(({ revision }) => revision),
    [1, 2],
  );
  assert.deepEqual(
    currentBody.references.references
      .map(({ scheduleId }) => scheduleId)
      .sort(),
    [referenceSchedule.scheduleId, secondReferenceSchedule.scheduleId].sort(),
  );
  assert.equal(
    currentBody.references.references.every(({ compatible }) => compatible),
    true,
  );
  assert.equal(
    currentBody.references.references.every(
      ({ protectionActive }) => !protectionActive,
    ),
    true,
  );
  assert.equal(currentBody.export.revision, 2);

  const historical = await httpRequest(
    new URL(
      `definition-data?definitionId=${encodeURIComponent(created.definitionId)}&revision=1`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(historical.statusCode, 200, historical.body);
  const historicalBody = JSON.parse(historical.body) as {
    readonly inspection: {
      readonly revision: number;
      readonly command: { readonly executable: string };
    };
    readonly readiness: {
      readonly ready: boolean;
      readonly findings: ReadonlyArray<{
        readonly evidence: { readonly path: string };
        readonly nextAction: string;
      }>;
    };
    readonly references: {
      readonly references: ReadonlyArray<{
        readonly scheduleId: string;
        readonly compatible: boolean;
        readonly finding?: {
          readonly evidence: { readonly path?: string };
          readonly nextAction: string;
        };
        readonly nextAction: string;
      }>;
    };
  };
  assert.equal(historicalBody.inspection.revision, 1);
  assert.equal(
    historicalBody.inspection.command.executable,
    "/missing/<unsafe-definition>",
  );
  assert.equal(historicalBody.readiness.ready, false);
  assert.equal(
    historicalBody.readiness.findings[0]?.evidence.path,
    "/command/executable",
  );
  assert.match(
    historicalBody.readiness.findings[0]?.nextAction ?? "",
    /Create or install/u,
  );
  const incompatibleReferences = historicalBody.references.references.filter(
    ({ scheduleId }) => scheduleId === referenceSchedule.scheduleId,
  );
  assert.equal(
    incompatibleReferences.every(({ compatible }) => !compatible),
    true,
  );
  assert.deepEqual(
    incompatibleReferences
      .map((reference) => reference.finding?.evidence.path)
      .sort(),
    ["/recipient", "/subject"],
  );
  assert.equal(
    incompatibleReferences.every(({ nextAction }) =>
      /Correct the reported Trigger input path/u.test(nextAction),
    ),
    true,
  );
  assert.equal(
    historicalBody.references.references.find(
      ({ scheduleId }) => scheduleId === secondReferenceSchedule.scheduleId,
    )?.compatible,
    true,
  );

  const changedSourceDirectory = join(
    installation.root,
    "changed-readiness-source",
  );
  const changedSource = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      ...definitionDocument("changed source"),
      command: {
        executable: "/missing/changed-source-executable",
        arguments: [],
        workingDirectory: changedSourceDirectory,
      },
    }),
  );
  const readinessFirst = await httpRequest(
    new URL(
      `definition-readiness-data?definitionId=${encodeURIComponent(changedSource.definitionId)}&limit=1`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(readinessFirst.statusCode, 200, readinessFirst.body);
  const readinessFirstBody = JSON.parse(readinessFirst.body) as {
    readonly readiness: {
      readonly hasMore: boolean;
      readonly nextCursor?: string;
    };
  };
  assert.equal(readinessFirstBody.readiness.hasMore, true);
  assert.ok(readinessFirstBody.readiness.nextCursor !== undefined);
  await mkdir(changedSourceDirectory);
  const staleReadiness = new URL(
    "definition-readiness-data",
    authorized.pageUrl,
  );
  staleReadiness.searchParams.set("definitionId", changedSource.definitionId);
  staleReadiness.searchParams.set("limit", "1");
  staleReadiness.searchParams.set(
    "cursor",
    readinessFirstBody.readiness.nextCursor,
  );
  const stale = await httpRequest(staleReadiness, {
    headers: authorized.headers,
  });
  assert.equal(stale.statusCode, 400);
  assert.match(stale.body, /PROTOCOL_CURSOR_STALE/u);

  const portable = await httpRequest(
    new URL(
      `definition-export?definitionId=${encodeURIComponent(created.definitionId)}&revision=1`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(portable.statusCode, 200, portable.body);
  assert.match(
    String(portable.headers["content-disposition"] ?? ""),
    /^attachment;/u,
  );
  const portableBody = JSON.parse(portable.body) as Readonly<
    Record<string, unknown>
  >;
  assert.equal(Object.hasOwn(portableBody, "definitionId"), false);
  assert.equal(Object.hasOwn(portableBody, "baseRevision"), false);
  assert.deepEqual(
    (portableBody.command as { arguments: readonly string[] }).arguments,
    ["--first", "<literal>"],
  );

  await requestQueueDefinitionArchive(installation.env, created.definitionId);
  await requestQueueDefinitionArchive(
    installation.env,
    changedSource.definitionId,
  );
  await requestQueueDefinitionArchive(
    installation.env,
    byteBoundDefinition.definitionId,
  );
  const archivedList = await httpRequest(
    new URL("definitions-data?limit=25", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(archivedList.statusCode, 200);
  assert.deepEqual(
    (
      JSON.parse(archivedList.body) as {
        page: { definitions: readonly unknown[] };
      }
    ).page.definitions,
    [],
  );
  const archivedDirect = await httpRequest(
    new URL(
      `definition-data?definitionId=${encodeURIComponent(created.definitionId)}`,
      authorized.pageUrl,
    ),
    { headers: authorized.headers },
  );
  assert.equal(archivedDirect.statusCode, 200, archivedDirect.body);
  assert.equal(
    (JSON.parse(archivedDirect.body) as { inspection: { status: string } })
      .inspection.status,
    "archived",
  );

  await stopCommand(daemon);
  const unavailable = await httpRequest(
    new URL("definitions-data?limit=25", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(unavailable.statusCode, 503);
  assert.match(unavailable.body, /QUEUE_DAEMON_UNAVAILABLE/u);
});

test("Advanced Definition editor preserves apply convergence, immutable conflicts, readiness, compatibility, and browser interaction identity", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let daemonRunning = true;
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    if (daemonRunning) await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const applyUrl = new URL("definition-apply", authorized.pageUrl);
  const apply = async (
    interactionId: string,
    definition: Readonly<Record<string, unknown>>,
    cursor?: string,
  ): Promise<HttpResult> =>
    await httpRequest(applyUrl, {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify({
        interactionId,
        definition,
        ...(cursor === undefined ? {} : { cursor }),
      }),
    });
  const completeDocument = {
    command: {
      executable: process.execPath,
      arguments: ["-e", "process.exit(0)"],
      workingDirectory: tmpdir(),
    },
    triggerInputSchema: true,
    resourceLimits: {
      triggerInputBytes: 1024,
      attemptOutputBytes: 2048,
      resultArtifactBytes: 4096,
    },
    retryPolicy: { maxAttempts: 1 },
    executionTimeoutMs: 60_000,
    concurrencyKey: "editor-resource",
  } as const;

  const page = await httpRequest(new URL("definitions", authorized.pageUrl), {
    headers: authorized.headers,
  });
  assert.equal(page.statusCode, 200);
  assert.match(page.body, /Advanced workbench/u);
  assert.match(page.body, /Literal argument vector/u);
  assert.match(page.body, /Self-contained Trigger input schema/u);
  assert.match(page.body, /Trigger input bytes/u);
  assert.match(page.body, /Maximum automatic Attempts/u);
  assert.match(
    page.body,
    /visible|current immutable revision|stale different/u,
  );
  assert.match(page.body, /role="alert"/u);
  assert.match(page.body, /aria-describedby/u);
  assert.doesNotMatch(page.body, /<label[^>]*>\s*Shell|name="environment"/iu);

  const concurrentInteraction = "10101010-1010-4010-8010-101010101010";
  const [concurrentFirst, concurrentSecond] = await Promise.all([
    apply(concurrentInteraction, completeDocument),
    apply(concurrentInteraction, completeDocument),
  ]);
  assert.equal(concurrentFirst.statusCode, 200, concurrentFirst.body);
  assert.equal(concurrentSecond.statusCode, 200, concurrentSecond.body);
  assert.equal(
    (
      JSON.parse(concurrentFirst.body) as {
        apply: { definitionId: string };
      }
    ).apply.definitionId,
    (
      JSON.parse(concurrentSecond.body) as {
        apply: { definitionId: string };
      }
    ).apply.definitionId,
  );

  const createInteraction = "11111111-1111-4111-8111-111111111111";
  const createdResponse = await apply(createInteraction, completeDocument);
  assert.equal(createdResponse.statusCode, 200, createdResponse.body);
  const createdBody = JSON.parse(createdResponse.body) as {
    readonly apply: {
      readonly definitionId: string;
      readonly revision: number;
      readonly status: string;
      readonly created: boolean;
      readonly changed: boolean;
    };
  };
  assert.equal(createdBody.apply.status, "disabled");
  assert.equal(createdBody.apply.revision, 1);
  assert.equal(createdBody.apply.created, true);
  assert.equal(createdBody.apply.changed, true);

  const replayedCreation = await apply(createInteraction, completeDocument);
  assert.equal(replayedCreation.statusCode, 200, replayedCreation.body);
  assert.deepEqual(
    (JSON.parse(replayedCreation.body) as { apply: unknown }).apply,
    createdBody.apply,
  );

  const identityDocument = {
    definitionId: createdBody.apply.definitionId,
    baseRevision: 1,
    ...completeDocument,
  };
  const converged = await apply(
    "22222222-2222-4222-8222-222222222222",
    identityDocument,
  );
  assert.equal(converged.statusCode, 200, converged.body);
  assert.equal(
    (JSON.parse(converged.body) as { apply: { changed: boolean } }).apply
      .changed,
    false,
  );

  const revisedDocument = {
    ...identityDocument,
    command: { ...completeDocument.command, arguments: ["--revision-two"] },
  };
  const revised = await apply(
    "33333333-3333-4333-8333-333333333333",
    revisedDocument,
  );
  assert.equal(revised.statusCode, 200, revised.body);
  assert.equal(
    (JSON.parse(revised.body) as { apply: { revision: number } }).apply
      .revision,
    2,
  );

  const stale = await apply("44444444-4444-4444-8444-444444444444", {
    ...identityDocument,
    command: { ...completeDocument.command, arguments: ["--stale"] },
  });
  assert.equal(stale.statusCode, 409, stale.body);
  assert.match(stale.body, /DEFINITION_UPDATE_REJECTED/u);
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        createdBody.apply.definitionId,
      )
    ).revision,
    2,
  );

  const staged = await apply("55555555-5555-4555-8555-555555555555", {
    ...revisedDocument,
    baseRevision: 2,
    command: {
      ...completeDocument.command,
      executable: "/missing/staged-editor-executable",
    },
  });
  assert.equal(staged.statusCode, 200, staged.body);
  assert.equal(
    (JSON.parse(staged.body) as { apply: { revision: number } }).apply.revision,
    3,
  );

  const aboveCeiling = await apply("66666666-6666-4666-8666-666666666666", {
    ...completeDocument,
    resourceLimits: {
      ...completeDocument.resourceLimits,
      triggerInputBytes:
        DEFAULT_HOST_CONFIGURATION.resources.triggerInputBytes + 1,
    },
  });
  assert.equal(aboveCeiling.statusCode, 409, aboveCeiling.body);
  assert.match(aboveCeiling.body, /DEFINITION_LIMIT_EXCEEDS_HOST/u);
  assert.match(aboveCeiling.body, /\/resourceLimits\/triggerInputBytes/u);

  const protectedCreation = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      ...completeDocument,
      concurrencyKey: "protected-editor-resource",
    }),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    protectedCreation.definitionId,
  );
  const enabledUnready = await apply("77777777-7777-4777-8777-777777777777", {
    definitionId: protectedCreation.definitionId,
    baseRevision: 1,
    ...completeDocument,
    command: {
      ...completeDocument.command,
      executable: "/missing/enabled-editor-executable",
    },
    concurrencyKey: "protected-editor-resource",
  });
  assert.equal(enabledUnready.statusCode, 409, enabledUnready.body);
  assert.match(enabledUnready.body, /DEFINITION_NOT_READY/u);
  assert.match(enabledUnready.body, /\/command\/executable/u);
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        protectedCreation.definitionId,
      )
    ).revision,
    1,
  );

  for (let index = 0; index < 26; index += 1) {
    const schedule = await requestQueueScheduleApply(installation.env, {
      definitionId: protectedCreation.definitionId,
      triggerInput: {},
      timeZone: "UTC",
      cron: `${index % 60} 3 * * *`,
      latePolicy: "skip",
    });
    await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  }
  const incompatibleDocument = {
    definitionId: protectedCreation.definitionId,
    baseRevision: 1,
    ...completeDocument,
    triggerInputSchema: {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      type: "object",
      required: ["subject"],
      properties: { subject: { type: "string" } },
    },
    concurrencyKey: "protected-editor-resource",
  };
  const compatibilityInteraction = "88888888-8888-4888-8888-888888888888";
  const firstBlockers = await apply(
    compatibilityInteraction,
    incompatibleDocument,
  );
  assert.equal(firstBlockers.statusCode, 409, firstBlockers.body);
  const firstDiagnostic = (
    JSON.parse(firstBlockers.body) as {
      diagnostic: {
        code: string;
        protection: {
          findings: readonly unknown[];
          hasMore: boolean;
          nextCursor?: string;
        };
      };
    }
  ).diagnostic;
  assert.equal(firstDiagnostic.code, "SCHEDULE_INPUT_INCOMPATIBLE");
  assert.equal(firstDiagnostic.protection.findings.length, 25);
  assert.equal(firstDiagnostic.protection.hasMore, true);
  assert.ok(firstDiagnostic.protection.nextCursor !== undefined);
  const finalBlockers = await apply(
    compatibilityInteraction,
    incompatibleDocument,
    firstDiagnostic.protection.nextCursor,
  );
  assert.equal(finalBlockers.statusCode, 409, finalBlockers.body);
  const finalProtection = (
    JSON.parse(finalBlockers.body) as {
      diagnostic: {
        protection: {
          findings: readonly unknown[];
          hasMore: boolean;
          nextCursor?: string;
        };
      };
    }
  ).diagnostic.protection;
  assert.equal(finalProtection.findings.length, 1);
  assert.equal(finalProtection.hasMore, false);
  assert.equal(finalProtection.nextCursor, undefined);
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        protectedCreation.definitionId,
      )
    ).revision,
    1,
  );

  const interactionConflict = await apply(compatibilityInteraction, {
    ...incompatibleDocument,
    executionTimeoutMs: 30_000,
  });
  assert.equal(interactionConflict.statusCode, 400, interactionConflict.body);
  assert.match(
    interactionConflict.body,
    /WEB_DEFINITION_APPLY_INTENT_CONFLICT/u,
  );

  await stopCommand(daemon);
  daemonRunning = false;
  const unavailable = await apply(
    "99999999-9999-4999-8999-999999999999",
    identityDocument,
  );
  assert.equal(unavailable.statusCode, 503, unavailable.body);
  assert.match(unavailable.body, /QUEUE_DAEMON_UNAVAILABLE/u);
  assert.match(unavailable.body, /99999999-9999-4999-8999-999999999999/u);
});

test("Advanced Definition lifecycle preserves readiness, Schedule references, accepted Jobs, no-ops, authorization, and races", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const lifecycleUrl = new URL("definition-lifecycle", authorized.pageUrl);
  const lifecycle = async (
    interactionId: string,
    definitionId: string,
    action: "enable" | "disable" | "archive" | "restore",
    cursor?: string,
  ): Promise<HttpResult> =>
    await httpRequest(lifecycleUrl, {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify({
        interactionId,
        definitionId,
        action,
        ...(action === "archive"
          ? { limit: 25, ...(cursor === undefined ? {} : { cursor }) }
          : {}),
      }),
    });

  const executable = join(installation.root, "definition-lifecycle-command");
  await writeFile(executable, "#!/bin/sh\nexit 0\n", "utf8");
  await chmod(executable, 0o700);
  const readyDocument = parseDefinitionApplyPayload({
    ...definitionDocument("lifecycle"),
    command: { executable, arguments: [], workingDirectory: tmpdir() },
  });
  const definition = await requestQueueDefinitionApply(
    installation.env,
    readyDocument,
  );

  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const concurrentEnable = await lifecycle(
    "a0000000-0000-4000-8000-000000000001",
    definition.definitionId,
    "enable",
  );
  assert.equal(concurrentEnable.statusCode, 200, concurrentEnable.body);
  const concurrentEnableBody = JSON.parse(concurrentEnable.body) as {
    lifecycle: { changed: boolean; status: string };
    definition: { inspection: { status: string; definitionId: string } };
  };
  assert.equal(concurrentEnableBody.lifecycle.changed, false);
  assert.equal(concurrentEnableBody.lifecycle.status, "enabled");
  assert.equal(
    concurrentEnableBody.definition.inspection.definitionId,
    definition.definitionId,
  );

  const accepted = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "web-definition-lifecycle-accepted-job",
    {},
  );
  const disableInteraction = "a0000000-0000-4000-8000-000000000002";
  const [disabled, concurrentDisable] = await Promise.all([
    lifecycle(disableInteraction, definition.definitionId, "disable"),
    lifecycle(disableInteraction, definition.definitionId, "disable"),
  ]);
  assert.equal(disabled.statusCode, 200, disabled.body);
  assert.equal(concurrentDisable.statusCode, 200, concurrentDisable.body);
  const disabledBody = JSON.parse(disabled.body) as {
    lifecycle: { changed: boolean; status: string };
  };
  const concurrentDisableBody = JSON.parse(concurrentDisable.body) as {
    lifecycle: { changed: boolean; status: string };
  };
  assert.deepEqual(concurrentDisableBody.lifecycle, disabledBody.lifecycle);
  assert.deepEqual(disabledBody.lifecycle, {
    definitionId: definition.definitionId,
    revision: definition.revision,
    status: "disabled",
    changed: true,
  });
  const acceptedAfterDisable = await requestQueueJobInspect(
    installation.env,
    accepted.jobId,
  );
  assert.notEqual(acceptedAfterDisable.job.state, "cancelled");
  assert.equal(
    acceptedAfterDisable.job.definitionRevision,
    definition.revision,
  );

  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const replayAfterInterveningEnable = await lifecycle(
    disableInteraction,
    definition.definitionId,
    "disable",
  );
  assert.equal(
    replayAfterInterveningEnable.statusCode,
    200,
    replayAfterInterveningEnable.body,
  );
  const replayBody = JSON.parse(replayAfterInterveningEnable.body) as {
    lifecycle: { changed: boolean; status: string };
    definition: { inspection: { status: string } };
    statusChangedAfterLifecycle: {
      lifecycleStatus: string;
      refreshedStatus: string;
    };
  };
  assert.deepEqual(replayBody.lifecycle, disabledBody.lifecycle);
  assert.equal(replayBody.definition.inspection.status, "enabled");
  assert.deepEqual(replayBody.statusChangedAfterLifecycle, {
    lifecycleStatus: "disabled",
    refreshedStatus: "enabled",
  });
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        definition.definitionId,
      )
    ).status,
    "enabled",
  );

  const disabledAgain = await lifecycle(
    "a0000000-0000-4000-8000-000000000003",
    definition.definitionId,
    "disable",
  );
  assert.equal(disabledAgain.statusCode, 200, disabledAgain.body);
  const deliberateNoOp = await lifecycle(
    "a0000000-0000-4000-8000-000000000004",
    definition.definitionId,
    "disable",
  );
  assert.equal(deliberateNoOp.statusCode, 200, deliberateNoOp.body);
  assert.equal(
    (JSON.parse(deliberateNoOp.body) as { lifecycle: { changed: boolean } })
      .lifecycle.changed,
    false,
  );

  await rm(executable);
  const readinessDrift = await lifecycle(
    "a0000000-0000-4000-8000-000000000005",
    definition.definitionId,
    "enable",
  );
  assert.equal(readinessDrift.statusCode, 409, readinessDrift.body);
  const readinessBody = JSON.parse(readinessDrift.body) as {
    diagnostic: {
      code: string;
      readiness: { findings: readonly { code: string }[] };
    };
    definition: { inspection: { status: string } };
  };
  assert.equal(readinessBody.diagnostic.code, "DEFINITION_NOT_READY");
  assert.equal(
    readinessBody.diagnostic.readiness.findings.some(
      ({ code }) => code === "DEFINITION_EXECUTABLE_MISSING",
    ),
    true,
  );
  assert.equal(readinessBody.definition.inspection.status, "disabled");

  const restoredDefinition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("archive and restore"),
  );
  const archiveSuccessInteraction = "a0000000-0000-4000-8000-000000000006";
  const archived = await lifecycle(
    archiveSuccessInteraction,
    restoredDefinition.definitionId,
    "archive",
  );
  assert.equal(archived.statusCode, 200, archived.body);
  const archivedBody = JSON.parse(archived.body) as {
    lifecycle: { changed: boolean; status: string };
    definition: { inspection: { status: string } };
  };
  assert.equal(archivedBody.definition.inspection.status, "archived");
  const repeatedArchive = await lifecycle(
    archiveSuccessInteraction,
    restoredDefinition.definitionId,
    "archive",
  );
  assert.equal(repeatedArchive.statusCode, 200, repeatedArchive.body);
  assert.deepEqual(
    (JSON.parse(repeatedArchive.body) as { lifecycle: unknown }).lifecycle,
    archivedBody.lifecycle,
  );
  const archiveNoOp = await lifecycle(
    "a0000000-0000-4000-8000-000000000007",
    restoredDefinition.definitionId,
    "archive",
  );
  assert.equal(archiveNoOp.statusCode, 200, archiveNoOp.body);
  assert.equal(
    (JSON.parse(archiveNoOp.body) as { lifecycle: { changed: boolean } })
      .lifecycle.changed,
    false,
  );
  const restoreSuccessInteraction = "a0000000-0000-4000-8000-000000000008";
  const restored = await lifecycle(
    restoreSuccessInteraction,
    restoredDefinition.definitionId,
    "restore",
  );
  assert.equal(restored.statusCode, 200, restored.body);
  const restoredBody = JSON.parse(restored.body) as {
    lifecycle: { changed: boolean; status: string };
    definition: { inspection: { status: string; currentRevision: number } };
  };
  assert.equal(restoredBody.lifecycle.changed, true);
  assert.equal(restoredBody.lifecycle.status, "disabled");
  assert.equal(restoredBody.definition.inspection.status, "disabled");
  assert.equal(
    restoredBody.definition.inspection.currentRevision,
    restoredDefinition.revision,
  );
  const repeatedRestore = await lifecycle(
    restoreSuccessInteraction,
    restoredDefinition.definitionId,
    "restore",
  );
  assert.equal(repeatedRestore.statusCode, 200, repeatedRestore.body);
  assert.deepEqual(
    (JSON.parse(repeatedRestore.body) as { lifecycle: unknown }).lifecycle,
    restoredBody.lifecycle,
  );
  const restoreNoOp = await lifecycle(
    "a0000000-0000-4000-8000-000000000009",
    restoredDefinition.definitionId,
    "restore",
  );
  assert.equal(restoreNoOp.statusCode, 200, restoreNoOp.body);
  assert.equal(
    (JSON.parse(restoreNoOp.body) as { lifecycle: { changed: boolean } })
      .lifecycle.changed,
    false,
  );

  const protectedDefinition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("archive protection"),
  );
  await requestQueueDefinitionEnable(
    installation.env,
    protectedDefinition.definitionId,
  );
  for (let index = 0; index < 26; index += 1) {
    const schedule = await requestQueueScheduleApply(installation.env, {
      definitionId: protectedDefinition.definitionId,
      triggerInput: {},
      timeZone: "UTC",
      cron: `${index} 4 * * *`,
      latePolicy: "skip",
    });
    await requestQueueScheduleEnable(installation.env, schedule.scheduleId);
  }
  const archiveInteraction = "a0000000-0000-4000-8000-000000000010";
  const firstBlockers = await lifecycle(
    archiveInteraction,
    protectedDefinition.definitionId,
    "archive",
  );
  assert.equal(firstBlockers.statusCode, 409, firstBlockers.body);
  const firstBlockersBody = JSON.parse(firstBlockers.body) as {
    diagnostic: {
      code: string;
      protection: {
        findings: readonly unknown[];
        hasMore: boolean;
        nextCursor?: string;
      };
    };
    definition: { inspection: { status: string } };
  };
  assert.equal(firstBlockersBody.diagnostic.code, "DEFINITION_IN_USE");
  assert.equal(firstBlockersBody.diagnostic.protection.findings.length, 25);
  assert.equal(firstBlockersBody.diagnostic.protection.hasMore, true);
  assert.ok(firstBlockersBody.diagnostic.protection.nextCursor !== undefined);
  assert.equal(firstBlockersBody.definition.inspection.status, "enabled");
  const lastBlocker = await lifecycle(
    archiveInteraction,
    protectedDefinition.definitionId,
    "archive",
    firstBlockersBody.diagnostic.protection.nextCursor,
  );
  assert.equal(lastBlocker.statusCode, 409, lastBlocker.body);
  const lastBlockerBody = JSON.parse(lastBlocker.body) as {
    diagnostic: {
      protection: { findings: readonly unknown[]; hasMore: boolean };
    };
  };
  assert.equal(lastBlockerBody.diagnostic.protection.findings.length, 1);
  assert.equal(lastBlockerBody.diagnostic.protection.hasMore, false);
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        protectedDefinition.definitionId,
      )
    ).status,
    "enabled",
  );

  const malformed = await httpRequest(lifecycleUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      interactionId: "a0000000-0000-4000-8000-000000000011",
      definitionId: protectedDefinition.definitionId,
      action: "disable",
      operation: "definition disable",
    }),
  });
  assert.equal(malformed.statusCode, 400);
  assert.match(malformed.body, /WEB_DEFINITION_LIFECYCLE_INTENT_INVALID/u);
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        protectedDefinition.definitionId,
      )
    ).status,
    "enabled",
  );

  const unauthorized = await httpRequest(lifecycleUrl, {
    method: "POST",
    headers: {
      Origin: authorized.pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      interactionId: "a0000000-0000-4000-8000-000000000012",
      definitionId: protectedDefinition.definitionId,
      action: "disable",
    }),
  });
  assert.equal(unauthorized.statusCode, 403);
  assert.equal(
    (
      await requestQueueDefinitionInspect(
        installation.env,
        protectedDefinition.definitionId,
      )
    ).status,
    "enabled",
  );

  const conflict = await lifecycle(
    "a0000000-0000-4000-8000-000000000001",
    restoredDefinition.definitionId,
    "disable",
  );
  assert.equal(conflict.statusCode, 400, conflict.body);
  assert.match(conflict.body, /WEB_DEFINITION_LIFECYCLE_INTENT_CONFLICT/u);
});

test("Run Trigger Definition preserves exact input, Labels, validation pages, Idempotency, enabled selection, and browser authority", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  let web: RunningCommand | undefined;
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;

  const required = Array.from(
    { length: 30 },
    (_, index) => `field-${String(index).padStart(2, "0")}`,
  );
  const enabled = await requestQueueDefinitionApply(
    installation.env,
    parseDefinitionApplyPayload({
      ...definitionDocument("web Trigger Definition"),
      triggerInputSchema: {
        $schema: "https://json-schema.org/draft/2020-12/schema",
        type: "object",
        properties: {
          ...Object.fromEntries(
            required.map((name) => [name, { type: "string" }]),
          ),
          queueDefault: { type: "string", default: "not inserted" },
        },
        required,
        additionalProperties: false,
      },
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 2048,
        resultArtifactBytes: 4096,
      },
    }),
  );
  await requestQueueDefinitionEnable(installation.env, enabled.definitionId);
  const disabled = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("disabled Trigger Definition"),
  );
  await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("another disabled Trigger Definition"),
  );

  const page = await httpRequest(new URL("run", authorized.pageUrl), {
    headers: authorized.headers,
  });
  assert.equal(page.statusCode, 200, page.body);
  assert.match(page.body, /aria-current="page">Run/u);
  assert.match(page.body, /<h1 id="run-heading">Run a command<\/h1>/u);
  assert.match(page.body, /Quick Run/u);
  assert.match(page.body, /Target executable/u);
  assert.match(page.body, /Literal arguments/u);
  assert.match(page.body, /Absolute working directory/u);
  assert.match(page.body, /durable Queue data.*Do not enter Secrets/isu);
  assert.match(page.body, /<legend>When should it run\?<\/legend>/u);
  assert.match(page.body, /Once at an exact instant/u);
  assert.match(page.body, /Once after a relative delay/u);
  assert.match(page.body, /Repeatedly by cron/u);
  assert.match(page.body, /IANA time zone/u);
  assert.match(page.body, /Late policy/u);
  assert.match(page.body, /id="quick-run-preview"[^>]*role="status"/u);
  assert.match(page.body, /Finite repeated one-time batches are unavailable/u);
  assert.match(page.body, /Advanced: Trigger an existing Job Definition/u);
  assert.match(page.body, /Enabled Job Definition/u);
  assert.match(page.body, /Trigger input \(JSON\)/u);
  assert.match(page.body, /Job Label/u);
  assert.match(page.body, /without waiting for execution/u);
  assert.match(
    page.body,
    /never coerces types, inserts defaults, removes fields, or rewrites/u,
  );
  assert.match(
    page.body,
    /Trigger Idempotency, revision, validation, and Job evidence/u,
  );
  assert.match(page.body, /role="alert"/u);
  assert.match(page.body, /aria-describedby/u);
  assert.doesNotMatch(
    page.body,
    /<label[^>]*>\s*(Shell|Protocol operation|Command arguments)/iu,
  );

  const quickRunInteraction = "14400000-0000-4000-8000-000000000001";
  const quickRunRequest = {
    interactionId: quickRunInteraction,
    executable: "/usr/bin/true",
    argv: ["literal *", ""],
    cwd: installation.root,
    stdin: "durable UTF-8 input",
    label: "Quick Run Label",
  };
  const quickRun = await httpRequest(new URL("quick-run", authorized.pageUrl), {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify(quickRunRequest),
  });
  assert.equal(quickRun.statusCode, 200, quickRun.body);
  const quickRunBody = JSON.parse(quickRun.body) as {
    readonly result: {
      readonly definition: {
        readonly definitionId: string;
        readonly status: string;
        readonly resourceLimits: Record<string, number>;
        readonly retryPolicy: { readonly maxAttempts: number };
        readonly executionTimeoutMs: number | null;
      };
      readonly job: { readonly jobId: string; readonly state: string };
    };
  };
  assert.equal(quickRunBody.result.job.state, "queued");
  assert.equal(quickRunBody.result.definition.status, "enabled");
  assert.deepEqual(
    quickRunBody.result.definition.resourceLimits,
    DEFAULT_HOST_CONFIGURATION.resources,
  );
  assert.equal(quickRunBody.result.definition.retryPolicy.maxAttempts, 1);
  assert.equal(quickRunBody.result.definition.executionTimeoutMs, null);
  const replayedQuickRun = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify(quickRunRequest),
    },
  );
  assert.equal(replayedQuickRun.statusCode, 200, replayedQuickRun.body);
  assert.equal(
    (JSON.parse(replayedQuickRun.body) as typeof quickRunBody).result.job.jobId,
    quickRunBody.result.job.jobId,
  );
  const unsupportedQuickRun = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify({ ...quickRunRequest, environment: {} }),
    },
  );
  assert.equal(unsupportedQuickRun.statusCode, 400);
  assert.match(unsupportedQuickRun.body, /WEB_QUICK_RUN_INTENT_INVALID/u);
  assert.match(unsupportedQuickRun.body, /environment/u);
  const invalidUtf8QuickRun = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: Buffer.concat([
        Buffer.from(
          `{"interactionId":"14400000-0000-4000-8000-000000000002","executable":"`,
        ),
        Buffer.from([0xff]),
        Buffer.from(`","argv":[],"cwd":"/"}`),
      ]),
    },
  );
  assert.equal(invalidUtf8QuickRun.statusCode, 400);
  assert.match(invalidUtf8QuickRun.body, /not valid UTF-8 JSON/u);

  const relativeQuickRunRequest = {
    ...quickRunRequest,
    interactionId: "14500000-0000-4000-8000-000000000001",
    timing: { mode: "relative", delay: "1.25", unit: "hours" },
    timeZone: "America/Sao_Paulo",
    latePolicy: "fire_once",
    enable: true,
  };
  const preview = await httpRequest(
    new URL("quick-run-preview", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify(relativeQuickRunRequest),
    },
  );
  assert.equal(preview.statusCode, 200, preview.body);
  const previewBody = JSON.parse(preview.body) as {
    readonly relativeConversion: { readonly convertedAt: string };
  };
  assert.equal(
    new Date(previewBody.relativeConversion.convertedAt).getUTCSeconds(),
    0,
  );
  assert.ok(
    Date.parse(previewBody.relativeConversion.convertedAt) > Date.now(),
  );
  const scheduledQuickRun = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify(relativeQuickRunRequest),
    },
  );
  assert.equal(scheduledQuickRun.statusCode, 200, scheduledQuickRun.body);
  const scheduledBody = JSON.parse(scheduledQuickRun.body) as {
    readonly result: {
      readonly outcome: string;
      readonly schedule: {
        readonly scheduleId: string;
        readonly revision: number;
      };
      readonly definition: {
        readonly definitionId: string;
        readonly currentRevision: number;
      };
      readonly relativeConversion: { readonly convertedAt: string };
    };
  };
  assert.equal(scheduledBody.result.outcome, "schedule_applied_and_enabled");
  assert.equal(
    scheduledBody.result.relativeConversion.convertedAt,
    previewBody.relativeConversion.convertedAt,
  );
  assert.equal(
    scheduledBody.result.definition.definitionId,
    quickRunBody.result.definition.definitionId,
  );
  const scheduledReplay = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify(relativeQuickRunRequest),
    },
  );
  assert.equal(scheduledReplay.statusCode, 200, scheduledReplay.body);
  const replayBody = JSON.parse(scheduledReplay.body) as typeof scheduledBody;
  assert.deepEqual(replayBody.result.schedule, scheduledBody.result.schedule);

  const exactScheduled = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify({
        ...quickRunRequest,
        interactionId: "14500000-0000-4000-8000-000000000003",
        timing: { mode: "at", at: "2032-01-02T03:04:00Z" },
        timeZone: "UTC",
        latePolicy: "skip",
        enable: false,
      }),
    },
  );
  assert.equal(exactScheduled.statusCode, 200, exactScheduled.body);
  const exactBody = JSON.parse(exactScheduled.body) as typeof scheduledBody;
  assert.equal(exactBody.result.outcome, "schedule_applied");
  const exactInspection = await requestQueueScheduleInspect(
    installation.env,
    exactBody.result.schedule.scheduleId,
  );
  assert.equal(exactInspection.at, "2032-01-02T03:04:00.000Z");
  assert.equal(exactInspection.status, "disabled");
  assert.equal(
    exactInspection.definitionId,
    quickRunBody.result.definition.definitionId,
  );

  const cronScheduled = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify({
        ...quickRunRequest,
        interactionId: "14500000-0000-4000-8000-000000000004",
        timing: { mode: "cron", cron: "0 9 * * 1-5" },
        timeZone: "America/New_York",
        latePolicy: "fire_once",
        enable: true,
      }),
    },
  );
  assert.equal(cronScheduled.statusCode, 200, cronScheduled.body);
  const cronBody = JSON.parse(cronScheduled.body) as typeof scheduledBody;
  assert.equal(cronBody.result.outcome, "schedule_applied_and_enabled");
  const cronInspection = await requestQueueScheduleInspect(
    installation.env,
    cronBody.result.schedule.scheduleId,
  );
  assert.equal(cronInspection.cron, "0 9 * * 1,2,3,4,5");
  assert.equal(cronInspection.timeZone, "America/New_York");
  assert.equal(cronInspection.latePolicy, "fire_once");
  assert.equal(cronInspection.status, "enabled");

  const finiteRepeat = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify({ ...quickRunRequest, repeat: { count: 3 } }),
    },
  );
  assert.equal(finiteRepeat.statusCode, 400, finiteRepeat.body);
  assert.match(finiteRepeat.body, /WEB_QUICK_RUN_INTENT_INVALID/u);
  const unauthorizedPreview = await httpRequest(
    new URL("quick-run-preview", authorized.pageUrl),
    {
      method: "POST",
      headers: { ...authorized.headers, Origin: "http://example.test" },
      body: JSON.stringify({
        ...relativeQuickRunRequest,
        interactionId: "14500000-0000-4000-8000-000000000002",
      }),
    },
  );
  assert.equal(unauthorizedPreview.statusCode, 403);

  const scriptPath = page.body.match(/src="([^"]+\/app\.js)"/u)?.[1];
  assert.ok(scriptPath !== undefined);
  const script = await httpRequest(new URL(scriptPath, authorized.pageUrl), {
    headers: authorized.headers,
  });
  const browser = triggerBrowserFixture(script.body);
  const browserElement = (id: string): BrowserTestElement => {
    const selected = browser.elements.get(id);
    assert.ok(selected !== undefined, id);
    return selected;
  };
  browserElement("quick-run-executable").value = "/usr/bin/printf";
  browserElement("quick-run-cwd").value = installation.root;
  browserElement("quick-run-stdin").value = "durable input";
  browserElement("quick-run-label").value = "Browser Quick Run";
  const quickRunArgument = new BrowserTestElement();
  quickRunArgument.value = "literal *";
  browser.quickRunArguments.push(quickRunArgument);
  let releaseQuickRunRejection!: (
    value: Readonly<Record<string, unknown>>,
  ) => void;
  browser.setFetch(
    async () =>
      await new Promise((resolve) => (releaseQuickRunRejection = resolve)),
  );
  const rejectedQuickRun = browser.api.submitQuickRun();
  assert.equal(browserElement("quick-run-submit").disabled, true);
  assert.equal(
    browserElement("quick-run-form").attributes.get("aria-busy"),
    "true",
  );
  releaseQuickRunRejection({
    ok: false,
    diagnostic: {
      code: "WEB_QUICK_RUN_INTENT_INVALID",
      message: "Quick Run intent is invalid.",
      evidence: { path: "/argv/0" },
      nextAction: "Correct that literal argument.",
    },
  });
  await rejectedQuickRun;
  assert.equal(browserElement("quick-run-submit").disabled, false);
  assert.equal(browserElement("quick-run-error").hidden, false);
  assert.equal(browserElement("quick-run-error").dataset.tone, "danger");
  assert.equal(quickRunArgument.attributes.get("aria-invalid"), "true");
  assert.equal(browserElement("quick-run-executable").value, "/usr/bin/printf");
  const firstQuickRunIntent = browser.api.pendingQuickRunIntent();
  assert.equal(
    firstQuickRunIntent?.interactionId,
    "a4000000-0000-4000-8000-000000000001",
  );
  browser.setFetch(async () => ({
    ok: true,
    result: { job: { jobId: "job-browser-quick-run-1", state: "queued" } },
  }));
  await browser.api.submitQuickRun();
  assert.equal(browserElement("quick-run-result").dataset.tone, "success");
  assert.match(
    browserElement("quick-run-result").textContent,
    /did not wait for execution/u,
  );
  const firstQuickRunBodies = browser.requests
    .filter(({ path }) => path === "quick-run")
    .map(({ body }) => body);
  assert.equal(firstQuickRunBodies[0], firstQuickRunBodies[1]);

  browser.api.startNewQuickRun();
  assert.equal(browser.api.pendingQuickRunIntent(), undefined);
  assert.equal(browserElement("quick-run-executable").value, "/usr/bin/printf");
  browserElement("quick-run-executable").value = "/usr/bin/true";
  browser.setFetch(async () => ({
    ok: false,
    diagnostic: {
      code: "QUEUE_DAEMON_UNAVAILABLE",
      message: "Queue daemon is unavailable.",
      evidence: {},
      nextAction: "Start the Queue daemon, then retry unchanged.",
    },
  }));
  await browser.api.submitQuickRun();
  assert.equal(browserElement("quick-run-error").dataset.tone, "warning");
  const secondQuickRunIntent = browser.api.pendingQuickRunIntent();
  assert.equal(
    secondQuickRunIntent?.interactionId,
    "b4000000-0000-4000-8000-000000000002",
  );
  browser.setFetch(async () => ({
    ok: true,
    result: { job: { jobId: "job-browser-quick-run-2", state: "queued" } },
  }));
  await browser.api.submitQuickRun();
  assert.equal(
    browser.api.pendingQuickRunIntent()?.interactionId,
    secondQuickRunIntent?.interactionId,
  );

  const scheduleBrowser = triggerBrowserFixture(script.body);
  const scheduleElement = (id: string): BrowserTestElement => {
    const selected = scheduleBrowser.elements.get(id);
    assert.ok(selected !== undefined, id);
    return selected;
  };
  scheduleElement("quick-run-executable").value = "/usr/bin/true";
  scheduleElement("quick-run-cwd").value = installation.root;
  scheduleElement("quick-run-timing").value = "relative";
  scheduleElement("quick-run-delay").value = "invalid";
  scheduleElement("quick-run-delay-unit").value = "minutes";
  scheduleElement("quick-run-zone").value = "UTC";
  scheduleElement("quick-run-late-policy").value = "skip";
  scheduleElement("quick-run-enable").checked = true;
  scheduleBrowser.setFetch(async () => ({
    ok: false,
    diagnostic: {
      code: "WEB_QUICK_RUN_INTENT_INVALID",
      message: "Quick Run intent is invalid.",
      evidence: { path: "/timing/delay" },
      nextAction: "Enter a positive decimal delay.",
    },
  }));
  await scheduleBrowser.api.submitQuickRun();
  assert.equal(scheduleElement("quick-run-new").hidden, false);
  assert.match(
    scheduleElement("quick-run-error").textContent,
    /Edit as new request before previewing corrected timing/u,
  );
  scheduleElement("quick-run-delay").value = "15";
  await scheduleBrowser.api.submitQuickRun();
  const rejectedPreviewBodies = scheduleBrowser.requests
    .filter(({ path }) => path === "quick-run-preview")
    .map(({ body }) => body);
  assert.equal(rejectedPreviewBodies[0], rejectedPreviewBodies[1]);

  scheduleBrowser.api.startNewQuickRun();
  scheduleBrowser.setFetch(async () => ({
    ok: true,
    relativeConversion: { convertedAt: "2030-01-01T00:15:00.000Z" },
  }));
  await scheduleBrowser.api.submitQuickRun();
  assert.equal(scheduleElement("quick-run-preview").hidden, false);
  assert.equal(
    scheduleElement("quick-run-preview-time").textContent,
    "2030-01-01T00:15:00.000Z",
  );
  scheduleBrowser.setFetch(async () => ({
    ok: true,
    result: {
      outcome: "partial_success",
      schedule: { scheduleId: "schedule-browser-partial", revision: 1 },
      definition: { definitionId: "definition-browser-managed" },
      enableDiagnostic: {
        code: "SCHEDULE_DEFINITION_NOT_ENABLED",
        message: "Schedule requires an enabled current Definition.",
        nextAction: "Enable the Definition, then retry.",
      },
    },
  }));
  await scheduleBrowser.api.submitQuickRun();
  assert.equal(scheduleElement("quick-run-result").dataset.tone, "warning");
  assert.match(
    scheduleElement("quick-run-result").textContent,
    /durably applied but remains disabled.*SCHEDULE_DEFINITION_NOT_ENABLED/iu,
  );

  browserElement("trigger-definition").value = enabled.definitionId;
  const preservedSource = '{\n  "operator": "exact input"\n}';
  browserElement("trigger-input").value = preservedSource;
  browserElement("trigger-label").value = " Exact Label ";
  browser.setFetch(async () => ({
    ok: false,
    diagnostic: {
      code: "TRIGGER_INPUT_INVALID",
      message: "Trigger input is invalid.",
      evidence: {},
      nextAction: "Correct every path.",
      validation: {
        findings: [
          {
            code: "TRIGGER_INPUT_SCHEMA_VIOLATION",
            message: "First path is invalid.",
            evidence: { path: "/first", schemaPath: "/required" },
            nextAction: "Add first.",
          },
          {
            code: "TRIGGER_INPUT_SCHEMA_VIOLATION",
            message: "Second path is invalid.",
            evidence: { path: "/second", schemaPath: "/required" },
            nextAction: "Add second.",
          },
        ],
        hasMore: false,
      },
    },
  }));
  await browser.api.submitTrigger();
  assert.equal(browserElement("trigger-input").value, preservedSource);
  assert.equal(browserElement("trigger-label").value, " Exact Label ");
  assert.equal(
    browserElement("trigger-input").attributes.get("aria-invalid"),
    "true",
  );
  assert.match(
    browserElement("trigger-input-error").textContent,
    /\/first, \/second/u,
  );
  assert.equal(browserElement("trigger-findings").children.length, 2);
  const browserInteraction = browser.api.pendingIntent()?.interactionId;
  assert.equal(browserInteraction, "ca000000-0000-4000-8000-000000000001");
  browserElement("trigger-input").value = '{"changed":true}';
  browser.setFetch(async () => ({
    ok: false,
    diagnostic: {
      code: "IDEMPOTENCY_CONFLICT",
      message: "Trigger identity is bound.",
      evidence: {},
      nextAction: "Start a new Trigger.",
    },
  }));
  await browser.api.submitTrigger();
  assert.equal(browser.api.pendingIntent()?.interactionId, browserInteraction);
  const triggerRequests = browser.requests.filter(
    ({ path }) => path === "trigger-definition",
  );
  assert.equal(triggerRequests.length, 2);
  assert.equal(
    (
      JSON.parse(triggerRequests[1]?.body ?? "{}") as {
        interactionId?: string;
      }
    ).interactionId,
    browserInteraction,
  );
  assert.equal(browserElement("trigger-findings").children.length, 2);
  assert.match(browserElement("trigger-evidence").textContent, /\/first/u);
  assert.match(
    browserElement("trigger-evidence").textContent,
    /IDEMPOTENCY_CONFLICT/u,
  );

  browser.api.startNewTrigger();
  assert.equal(browser.api.pendingIntent(), undefined);
  assert.equal(browserElement("trigger-input").value, '{"changed":true}');
  assert.equal(browserElement("trigger-label").value, " Exact Label ");
  browser.setFetch(async () => ({
    ok: true,
    interactionId: "ca000000-0000-4000-8000-000000000001",
    job: {
      jobId: "browser-success-job",
      state: "queued",
      definitionRevision: 1,
    },
  }));
  await browser.api.submitTrigger();
  assert.match(
    browserElement("trigger-result").textContent,
    /browser-success-job.*queued.*did not wait/iu,
  );
  assert.equal(browserElement("trigger-result").dataset.tone, "success");
  assert.match(
    browserElement("trigger-evidence").textContent,
    /browser-success-job/u,
  );

  browser.setFetch(async () => ({
    ok: false,
    diagnostic: {
      code: "QUEUE_DAEMON_UNAVAILABLE",
      message: "Queue is unavailable.",
      evidence: {},
      nextAction: "Start the Queue.",
    },
  }));
  await browser.api.loadRunDefinitions();
  assert.equal(browserElement("trigger-definition-error").hidden, false);
  assert.match(
    browserElement("trigger-definition-error").textContent,
    /Queue is unavailable.*Start the Queue/u,
  );
  assert.equal(browserElement("trigger-definition").disabled, true);
  assert.match(
    browserElement("trigger-definition-evidence").textContent,
    /QUEUE_DAEMON_UNAVAILABLE/u,
  );

  browser.setFetch(async () => ({
    ok: true,
    observedAt: "2026-08-22T18:00:00.000Z",
    page: {
      definitions: [],
      hasMore: true,
      nextCursor: "next-enabled-page",
      nextAction: "Continue canonical Definition discovery.",
    },
  }));
  await browser.api.loadRunDefinitions();
  assert.equal(browserElement("trigger-definition-empty").hidden, false);
  assert.equal(browserElement("trigger-definitions-next").disabled, false);
  assert.equal(browserElement("trigger-definition-loading").hidden, true);

  const choices = await httpRequest(
    new URL("run-definitions-data?limit=25", authorized.pageUrl),
    { headers: authorized.headers },
  );
  assert.equal(choices.statusCode, 200, choices.body);
  const choiceBody = JSON.parse(choices.body) as {
    readonly page: {
      readonly definitions: readonly {
        readonly definitionId: string;
        readonly status: string;
        readonly currentRevision: number;
      }[];
    };
  };
  assert.equal(
    choiceBody.page.definitions.some(
      ({ definitionId, status }) =>
        definitionId === enabled.definitionId && status === "enabled",
    ),
    true,
  );
  assert.equal(
    choiceBody.page.definitions.some(
      ({ definitionId }) => definitionId === disabled.definitionId,
    ),
    false,
  );

  let discoveryCursor: string | undefined;
  let foundEmptyContinuablePage = false;
  for (let pageNumber = 0; pageNumber < 3; pageNumber += 1) {
    const target = new URL("run-definitions-data?limit=1", authorized.pageUrl);
    if (discoveryCursor !== undefined) {
      target.searchParams.set("cursor", discoveryCursor);
    }
    const discoveryPage = await httpRequest(target, {
      headers: authorized.headers,
    });
    assert.equal(discoveryPage.statusCode, 200, discoveryPage.body);
    const discoveryBody = JSON.parse(discoveryPage.body) as {
      readonly page: {
        readonly definitions: readonly unknown[];
        readonly hasMore: boolean;
        readonly nextCursor?: string;
      };
    };
    if (
      discoveryBody.page.definitions.length === 0 &&
      discoveryBody.page.hasMore
    ) {
      foundEmptyContinuablePage = true;
      assert.ok(discoveryBody.page.nextCursor !== undefined);
      break;
    }
    discoveryCursor = discoveryBody.page.nextCursor;
  }
  assert.equal(foundEmptyContinuablePage, true);

  const triggerUrl = new URL("trigger-definition", authorized.pageUrl);
  const trigger = async (
    interactionId: string,
    definitionId: string,
    inputDocument: string,
    label?: string,
    cursor?: string,
    headers = authorized.headers,
  ): Promise<HttpResult> =>
    await httpRequest(triggerUrl, {
      method: "POST",
      headers,
      body: JSON.stringify({
        interactionId,
        definitionId,
        inputDocument,
        ...(label === undefined ? {} : { label }),
        ...(cursor === undefined ? {} : { cursor }),
      }),
    });

  const exactInput = Object.fromEntries(
    required.map((name, index) => [name, `value-${index}`]),
  );
  const exactSource = JSON.stringify(exactInput, null, 4);
  const exactLabel = "  Exact operator Label  ";
  const interaction = "b0000000-0000-4000-8000-000000000001";
  const accepted = await trigger(
    interaction,
    enabled.definitionId,
    exactSource,
    exactLabel,
  );
  assert.equal(accepted.statusCode, 200, accepted.body);
  const acceptedBody = JSON.parse(accepted.body) as {
    readonly interactionId: string;
    readonly job: {
      readonly jobId: string;
      readonly state: string;
      readonly label: string;
      readonly definitionRevision: number;
    };
  };
  assert.equal(acceptedBody.interactionId, interaction);
  assert.equal(acceptedBody.job.state, "queued");
  assert.equal(acceptedBody.job.label, exactLabel);
  assert.equal(acceptedBody.job.definitionRevision, enabled.revision);
  const inspection = await requestQueueJobInspect(
    installation.env,
    acceptedBody.job.jobId,
  );
  assert.deepEqual(inspection.snapshot.triggerInput, exactInput);
  assert.equal(inspection.job.label, exactLabel);

  const duplicate = await trigger(
    interaction,
    enabled.definitionId,
    exactSource,
    exactLabel,
  );
  assert.equal(duplicate.statusCode, 200, duplicate.body);
  assert.equal(
    (JSON.parse(duplicate.body) as { job: { jobId: string } }).job.jobId,
    acceptedBody.job.jobId,
  );

  const changedReplay = await trigger(
    interaction,
    enabled.definitionId,
    JSON.stringify({ ...exactInput, [required[0] as string]: "changed" }),
    exactLabel,
  );
  assert.equal(changedReplay.statusCode, 409, changedReplay.body);
  assert.match(changedReplay.body, /IDEMPOTENCY_CONFLICT/u);
  const changedLabel = await trigger(
    interaction,
    enabled.definitionId,
    exactSource,
    `${exactLabel}!`,
  );
  assert.equal(changedLabel.statusCode, 409, changedLabel.body);
  assert.match(changedLabel.body, /IDEMPOTENCY_CONFLICT/u);
  const changedDefinition = await trigger(
    interaction,
    disabled.definitionId,
    exactSource,
    exactLabel,
  );
  assert.equal(changedDefinition.statusCode, 409, changedDefinition.body);
  assert.match(changedDefinition.body, /IDEMPOTENCY_CONFLICT/u);

  const validationInteraction = "b0000000-0000-4000-8000-000000000002";
  const invalidSource = '{\n  "operator": "input stays here"\n}';
  const invalid = await trigger(
    validationInteraction,
    enabled.definitionId,
    invalidSource,
    "Validation example",
  );
  assert.equal(invalid.statusCode, 409, invalid.body);
  const invalidBody = JSON.parse(invalid.body) as {
    readonly diagnostic: {
      readonly code: string;
      readonly validation: {
        readonly findings: readonly {
          readonly code: string;
          readonly evidence: {
            readonly path: string;
            readonly schemaPath: string;
          };
          readonly nextAction: string;
        }[];
        readonly hasMore: boolean;
        readonly nextCursor?: string;
        readonly nextAction: string;
      };
    };
  };
  assert.equal(invalidBody.diagnostic.code, "TRIGGER_INPUT_INVALID");
  assert.equal(invalidBody.diagnostic.validation.findings.length, 25);
  assert.equal(invalidBody.diagnostic.validation.hasMore, true);
  assert.ok(invalidBody.diagnostic.validation.nextCursor !== undefined);
  assert.equal(
    invalidBody.diagnostic.validation.findings.every(
      ({ code, evidence, nextAction }) =>
        code === "TRIGGER_INPUT_SCHEMA_VIOLATION" &&
        evidence.path.startsWith("/field-") &&
        evidence.schemaPath.length > 0 &&
        nextAction.length > 0,
    ),
    true,
  );
  const invalidContinuation = await trigger(
    validationInteraction,
    enabled.definitionId,
    invalidSource,
    "Validation example",
    invalidBody.diagnostic.validation.nextCursor,
  );
  assert.equal(invalidContinuation.statusCode, 409, invalidContinuation.body);
  const continuationValidation = (
    JSON.parse(invalidContinuation.body) as {
      diagnostic: {
        validation: {
          findings: readonly { evidence: { path: string } }[];
          hasMore: boolean;
          nextAction: string;
        };
      };
    }
  ).diagnostic.validation;
  assert.equal(continuationValidation.findings.length, 6);
  assert.equal(continuationValidation.hasMore, false);
  assert.match(continuationValidation.nextAction, /complete|No further/iu);

  const oversized = await trigger(
    "b0000000-0000-4000-8000-000000000003",
    enabled.definitionId,
    JSON.stringify({ payload: "x".repeat(1500) }),
  );
  assert.equal(oversized.statusCode, 409, oversized.body);
  assert.match(oversized.body, /TRIGGER_INPUT_TOO_LARGE/u);

  const malformedInteraction = "b0000000-0000-4000-8000-000000000004";
  const duplicateFields = await trigger(
    malformedInteraction,
    enabled.definitionId,
    '{"same":1,"same":2}',
  );
  assert.equal(duplicateFields.statusCode, 400, duplicateFields.body);
  assert.match(duplicateFields.body, /TRIGGER_INPUT_MALFORMED/u);
  assert.match(duplicateFields.body, new RegExp(malformedInteraction, "u"));
  const changedMalformedReplay = await trigger(
    malformedInteraction,
    enabled.definitionId,
    exactSource,
  );
  assert.equal(
    changedMalformedReplay.statusCode,
    409,
    changedMalformedReplay.body,
  );
  assert.match(changedMalformedReplay.body, /IDEMPOTENCY_CONFLICT/u);

  const invalidLabel = await trigger(
    "b0000000-0000-4000-8000-000000000008",
    enabled.definitionId,
    exactSource,
    "   ",
  );
  assert.equal(invalidLabel.statusCode, 400, invalidLabel.body);
  assert.match(invalidLabel.body, /TRIGGER_LABEL_INVALID/u);
  assert.match(invalidLabel.body, /\/label/u);

  await requestQueueDefinitionDisable(installation.env, enabled.definitionId);
  const disabledRace = await trigger(
    "b0000000-0000-4000-8000-000000000005",
    enabled.definitionId,
    exactSource,
  );
  assert.equal(disabledRace.statusCode, 409, disabledRace.body);
  assert.match(disabledRace.body, /DEFINITION_DISABLED/u);

  const unauthorizedInteraction = "b0000000-0000-4000-8000-000000000006";
  const unauthorized = await trigger(
    unauthorizedInteraction,
    disabled.definitionId,
    "null",
    undefined,
    undefined,
    {
      Origin: authorized.pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
  );
  assert.equal(unauthorized.statusCode, 403);
  const arbitraryForwarding = await httpRequest(triggerUrl, {
    method: "POST",
    headers: authorized.headers,
    body: JSON.stringify({
      interactionId: unauthorizedInteraction,
      definitionId: disabled.definitionId,
      inputDocument: "null",
      operation: "definition enable",
    }),
  });
  assert.equal(arbitraryForwarding.statusCode, 400);
  assert.match(arbitraryForwarding.body, /WEB_TRIGGER_INTENT_INVALID/u);

  await stopCommand(daemon);
  const unavailableSchedule = await httpRequest(
    new URL("quick-run", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body: JSON.stringify({
        ...quickRunRequest,
        interactionId: "14500000-0000-4000-8000-000000000005",
        timing: { mode: "at", at: "2032-01-02T03:04:00Z" },
        timeZone: "UTC",
        latePolicy: "skip",
        enable: true,
      }),
    },
  );
  assert.equal(unavailableSchedule.statusCode, 503, unavailableSchedule.body);
  assert.match(unavailableSchedule.body, /QUEUE_DAEMON_UNAVAILABLE/u);
  assert.doesNotMatch(unavailableSchedule.body, /partial_success/u);
});

test("Run Trigger Definition preserves its interaction while Queue Startup recovery rejects admission", async (t) => {
  const installation = await createInstallation();
  const initialDaemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(
    initialDaemon,
    /Queue daemon ready:/u,
    "initial Queue daemon",
  );
  const definition = await requestQueueDefinitionApply(
    installation.env,
    definitionDocument("recovery Trigger Definition"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  await stopCommand(initialDaemon);

  let releaseRecovery!: () => void;
  const recoveryBlocked = new Promise<void>((resolve) => {
    releaseRecovery = resolve;
  });
  const daemonController = new AbortController();
  const daemon = runForegroundDaemon({
    env: installation.env,
    stopSignal: daemonController.signal,
    recoverAttempts: async () => await recoveryBlocked,
  });
  let web: RunningCommand | undefined;
  t.after(async () => {
    releaseRecovery();
    if (web !== undefined) await stopCommand(web);
    daemonController.abort();
    await daemon.catch(() => undefined);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    try {
      const status = await requestQueueStatus(installation.env);
      if (status.queue.state === "recovering") break;
    } catch {}
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.equal(
    (await requestQueueStatus(installation.env)).queue.state,
    "recovering",
  );
  const authorized = await startAuthorizedWeb(installation.env);
  web = authorized.web;
  const interactionId = "b0000000-0000-4000-8000-000000000007";
  const body = JSON.stringify({
    interactionId,
    definitionId: definition.definitionId,
    inputDocument: "null",
  });
  const first = await httpRequest(
    new URL("trigger-definition", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body,
    },
  );
  assert.equal(first.statusCode, 503, first.body);
  assert.match(first.body, /QUEUE_RECOVERING/u);
  assert.match(first.body, new RegExp(interactionId, "u"));
  const replay = await httpRequest(
    new URL("trigger-definition", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body,
    },
  );
  assert.equal(replay.statusCode, 503, replay.body);
  assert.match(replay.body, /QUEUE_RECOVERING/u);

  releaseRecovery();
  const readyDeadline = Date.now() + 5_000;
  while (Date.now() < readyDeadline) {
    const status = await requestQueueStatus(installation.env);
    if (status.queue.state === "ready") break;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.equal(
    (await requestQueueStatus(installation.env)).queue.state,
    "ready",
  );
  const accepted = await httpRequest(
    new URL("trigger-definition", authorized.pageUrl),
    {
      method: "POST",
      headers: authorized.headers,
      body,
    },
  );
  assert.equal(accepted.statusCode, 200, accepted.body);
  assert.match(accepted.body, new RegExp(interactionId, "u"));
  assert.match(accepted.body, /"state":"queued"/u);
});

test("read-only System composes real Queue health and controlled daemon-independent Startup ownership", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    observeStartup: async (_env, queueStatus, queueDiagnostic) => {
      assert.ok(queueStatus !== null);
      assert.equal(queueDiagnostic, null);
      return {
        observedAt: "2026-08-22T12:00:00.000Z",
        adapter: {
          platform: "systemd",
          label: "omqueue.service",
          target: "omqueue.service",
          manifestPath: "/tmp/controlled/omqueue.service",
        },
        installation: {
          state: "not_installed",
          expectedSha256: "expected",
          observedSha256: null,
          diagnostic: null,
          nextAction: "Install integration or keep foreground operation.",
        },
        platformService: {
          state: "stopped",
          evidence: { loaded: false, state: "not_loaded" },
          diagnostic: null,
          nextAction: "Keep foreground operation attached.",
        },
        queue: {
          state: "available",
          queueState: queueStatus.queue.state,
          ownerId: queueStatus.daemon.ownerId,
          pid: queueStatus.daemon.pid,
          startedAt: queueStatus.daemon.startedAt,
          processStartEvidence: queueStatus.daemon.processStartEvidence,
          diagnostic: null,
          nextAction: "No Queue action.",
        },
        ownership: {
          state: "foreground",
          servicePid: null,
          queuePid: queueStatus.daemon.pid,
          diagnostic: {
            code: "STARTUP_FOREGROUND_DAEMON_RUNNING",
            message: "The foreground Queue owns this installation.",
            evidence: { queuePid: queueStatus.daemon.pid },
            nextAction: "Keep foreground operation attached.",
          },
          nextAction: "Keep foreground operation attached.",
        },
      };
    },
  });
  t.after(async () => {
    controller.abort();
    await web;
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
  };

  const page = await httpRequest(new URL("system", pageUrl), { headers });
  assert.equal(page.statusCode, 200, page.body);
  for (const copy of [
    "Queue response",
    "Host configuration",
    "storage",
    "Startup integration",
    "platform service",
    "ownership",
    "No combined red or green verdict",
  ]) {
    assert.match(page.body, new RegExp(copy, "iu"));
  }
  const systemMarkup = page.body.match(
    /<section id="system-view"[\s\S]*?<section id="definitions-view"/u,
  )?.[0];
  assert.ok(systemMarkup !== undefined);
  assert.match(systemMarkup, /id="startup-start-open"[\s\S]*Review Start/u);
  assert.match(systemMarkup, /id="startup-restart-open"[\s\S]*Review Restart/u);
  assert.match(systemMarkup, /id="startup-stop-open"[\s\S]*Review Stop/u);
  assert.match(
    systemMarkup,
    /Dangerous administration[\s\S]*Remove Startup integration/u,
  );
  assert.match(
    systemMarkup,
    /Host configuration, Jobs, Schedules, artifacts, and history remain/u,
  );
  assert.match(
    systemMarkup,
    /id="startup-remove-open"[\s\S]*Review Remove integration/u,
  );
  assert.match(systemMarkup, /<dialog id="startup-dialog"/u);

  const response = await httpRequest(new URL("system-data", pageUrl), {
    headers,
  });
  assert.equal(response.statusCode, 200, response.body);
  const projection = JSON.parse(response.body) as {
    readonly ok: boolean;
    readonly queueStatus: Awaited<ReturnType<typeof requestQueueStatus>>;
    readonly queueDiagnostic: null;
    readonly startup: StartupStatusResult;
    readonly startupDiagnostic: null;
  };
  assert.equal(projection.ok, true);
  assert.equal(projection.queueStatus.queue.state, "ready");
  assert.equal(projection.queueStatus.hostConfiguration.disk.health, "healthy");
  assert.equal(projection.queueStatus.storage.health, "healthy");
  assert.equal(projection.queueStatus.migration.health, "healthy");
  assert.equal(projection.queueDiagnostic, null);
  assert.equal(projection.startup.installation.state, "not_installed");
  assert.equal(projection.startup.platformService.state, "stopped");
  assert.equal(projection.startup.queue.state, "available");
  assert.equal(projection.startup.ownership.state, "foreground");
  assert.equal(projection.startup.queue.pid, projection.queueStatus.daemon.pid);
  assert.equal(projection.startupDiagnostic, null);
  assert.doesNotMatch(response.body, /stdout|stderr|raw manager output/iu);
});

test("System loopback boundary preserves every Startup state and one Queue snapshot per observation", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const queueStatus = await requestQueueStatus(installation.env);
  const queueUnavailable: QueueDiagnostic = {
    code: "QUEUE_DAEMON_UNAVAILABLE",
    message: "Queue unavailable for controlled System observation.",
    evidence: { source: "controlled" },
    nextAction: "Start the Queue.",
  };
  const finding = (code: string): QueueDiagnostic => ({
    code,
    message: `${code} controlled message`,
    evidence: { code },
    nextAction: `Repair ${code}.`,
  });
  const base: StartupStatusResult = {
    observedAt: "2026-08-22T12:00:00.000Z",
    adapter: {
      platform: "systemd",
      label: "omqueue.service",
      target: "omqueue.service",
      manifestPath: "/tmp/controlled/omqueue.service",
    },
    installation: {
      state: "installed",
      expectedSha256: "expected",
      observedSha256: "expected",
      diagnostic: null,
      nextAction: "No manifest action.",
    },
    platformService: {
      state: "running",
      evidence: {
        loaded: true,
        enabled: true,
        reloadNeeded: false,
        state: "running",
        pid: queueStatus.daemon.pid,
      },
      diagnostic: null,
      nextAction: "No platform action.",
    },
    queue: {
      state: "available",
      queueState: queueStatus.queue.state,
      ownerId: queueStatus.daemon.ownerId,
      pid: queueStatus.daemon.pid,
      startedAt: queueStatus.daemon.startedAt,
      processStartEvidence: queueStatus.daemon.processStartEvidence,
      diagnostic: null,
      nextAction: "No Queue action.",
    },
    ownership: {
      state: "service",
      servicePid: queueStatus.daemon.pid,
      queuePid: queueStatus.daemon.pid,
      diagnostic: null,
      nextAction: "No ownership action.",
    },
  };
  const stopped = {
    state: "stopped" as const,
    evidence: { loaded: true, enabled: false, state: "dead" },
    diagnostic: null,
    nextAction: "Start the service.",
  };
  const foreground = {
    state: "foreground" as const,
    servicePid: null,
    queuePid: queueStatus.daemon.pid,
    diagnostic: finding("STARTUP_FOREGROUND_DAEMON_RUNNING"),
    nextAction: "Keep foreground operation attached.",
  };
  const cases: readonly {
    readonly queueStatus: typeof queueStatus | null;
    readonly startup: StartupStatusResult;
  }[] = [
    {
      queueStatus,
      startup: {
        ...base,
        installation: {
          ...base.installation,
          state: "not_installed",
          observedSha256: null,
          nextAction: "Install integration.",
        },
        platformService: stopped,
        ownership: foreground,
      },
    },
    {
      queueStatus,
      startup: {
        ...base,
        platformService: stopped,
        ownership: foreground,
      },
    },
    { queueStatus, startup: base },
    {
      queueStatus,
      startup: {
        ...base,
        installation: {
          ...base.installation,
          state: "manifest_drift",
          observedSha256: "observed-drift",
          nextAction: "Converge manifest drift.",
        },
        platformService: {
          state: "running",
          evidence: {
            loaded: true,
            enabled: true,
            reloadNeeded: false,
            state: "running",
            pid: queueStatus.daemon.pid + 1,
          },
          diagnostic: null,
          nextAction: "Inspect the running service.",
        },
        ownership: {
          state: "mismatch",
          servicePid: queueStatus.daemon.pid + 1,
          queuePid: queueStatus.daemon.pid,
          diagnostic: finding("STARTUP_SERVICE_OWNER_MISMATCH"),
          nextAction: "Inspect both owners.",
        },
      },
    },
    {
      queueStatus,
      startup: {
        ...base,
        installation: {
          ...base.installation,
          state: "observation_failed",
          diagnostic: finding("STARTUP_MANIFEST_UNSAFE"),
          nextAction: "Repair manifest ownership.",
        },
      },
    },
    ...[
      "STARTUP_SERVICE_INSPECTION_TIMEOUT",
      "STARTUP_SERVICE_INSPECTION_FAILED",
    ].map(
      (
        code,
      ): {
        readonly queueStatus: typeof queueStatus;
        readonly startup: StartupStatusResult;
      } => ({
        queueStatus,
        startup: {
          ...base,
          platformService: {
            state: "observation_failed",
            evidence: null,
            diagnostic: finding(code),
            nextAction: `Repair ${code}.`,
          },
          ownership: {
            state: "unavailable",
            servicePid: null,
            queuePid: queueStatus.daemon.pid,
            diagnostic: finding("STARTUP_OWNERSHIP_UNAVAILABLE"),
            nextAction: `Repair ${code}.`,
          },
        },
      }),
    ),
    {
      queueStatus: null,
      startup: {
        ...base,
        queue: {
          state: "unavailable",
          queueState: null,
          ownerId: null,
          pid: null,
          startedAt: null,
          processStartEvidence: null,
          diagnostic: queueUnavailable,
          nextAction: queueUnavailable.nextAction,
        },
        ownership: {
          state: "unavailable",
          servicePid: queueStatus.daemon.pid,
          queuePid: null,
          diagnostic: null,
          nextAction: queueUnavailable.nextAction,
        },
      },
    },
  ];

  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  let caseIndex = 0;
  let queueReads = 0;
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    readQueueStatus: async () => {
      queueReads += 1;
      const selected = cases[caseIndex];
      assert.ok(selected !== undefined);
      if (selected.queueStatus === null) {
        throw new QueueDiagnosticError(queueUnavailable);
      }
      return selected.queueStatus;
    },
    observeStartup: async (_env, observedQueue, observedDiagnostic) => {
      const selected = cases[caseIndex];
      assert.ok(selected !== undefined);
      assert.equal(observedQueue, selected.queueStatus);
      assert.equal(
        observedDiagnostic?.code ?? null,
        selected.queueStatus === null ? queueUnavailable.code : null,
      );
      caseIndex += 1;
      return selected.startup;
    },
  });
  t.after(async () => {
    controller.abort();
    await web;
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
  };
  for (const selected of cases) {
    const response = await httpRequest(new URL("system-data", pageUrl), {
      headers,
    });
    assert.equal(response.statusCode, 200, response.body);
    const projection = JSON.parse(response.body) as {
      readonly queueStatus: typeof queueStatus | null;
      readonly queueDiagnostic: QueueDiagnostic | null;
      readonly startup: StartupStatusResult;
      readonly startupDiagnostic: null;
    };
    assert.deepEqual(projection.queueStatus, selected.queueStatus);
    assert.equal(
      projection.queueDiagnostic?.code ?? null,
      selected.queueStatus === null ? queueUnavailable.code : null,
    );
    assert.deepEqual(projection.startup, selected.startup);
    assert.equal(projection.startupDiagnostic, null);
    assert.doesNotMatch(response.body, /stdout|stderr|RAW_MANAGER_OUTPUT/u);
  }
  assert.equal(queueReads, cases.length);
});

test("System Start and Restart are lifecycle-valid, verified, interaction-stable intents", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const queueStatus = await requestQueueStatus(installation.env);
  const queueUnavailable = new QueueDiagnosticError({
    code: "QUEUE_DAEMON_UNAVAILABLE",
    message: "Controlled Queue is stopped.",
    evidence: { source: "controlled" },
    nextAction: "Start background operation.",
  });
  let lifecycle: "stopped" | "running" = "stopped";
  let startCalls = 0;
  let restartCalls = 0;
  let stopCalls = 0;
  let stopFailure: "none" | "inspection" | "resume_before" | "resume_after" =
    "none";
  let failRestart = false;
  const startupStatus = (): StartupStatusResult => {
    const running = lifecycle === "running";
    return {
      observedAt: "2026-08-22T13:00:00.000Z",
      adapter: {
        platform: "systemd",
        label: "omqueue.service",
        target: "omqueue.service",
        manifestPath: "/tmp/controlled/omqueue.service",
      },
      installation: {
        state: running ? "installed" : "not_installed",
        expectedSha256: "expected",
        observedSha256: running ? "expected" : null,
        diagnostic: null,
        nextAction: running ? "No manifest action." : "Start integration.",
      },
      platformService: {
        state: running ? "running" : "stopped",
        evidence: running
          ? {
              loaded: true,
              enabled: true,
              reloadNeeded: false,
              state: "running",
              pid: queueStatus.daemon.pid,
            }
          : { loaded: false, state: "not_loaded" },
        diagnostic: null,
        nextAction: running ? "No platform action." : "Start integration.",
      },
      queue: running
        ? {
            state: "available",
            queueState: "ready",
            ownerId: queueStatus.daemon.ownerId,
            pid: queueStatus.daemon.pid,
            startedAt: queueStatus.daemon.startedAt,
            processStartEvidence: queueStatus.daemon.processStartEvidence,
            diagnostic: null,
            nextAction: "No Queue action.",
          }
        : {
            state: "unavailable",
            queueState: null,
            ownerId: null,
            pid: null,
            startedAt: null,
            processStartEvidence: null,
            diagnostic: queueUnavailable.diagnostic,
            nextAction: queueUnavailable.diagnostic.nextAction,
          },
      ownership: running
        ? {
            state: "service",
            servicePid: queueStatus.daemon.pid,
            queuePid: queueStatus.daemon.pid,
            diagnostic: null,
            nextAction: "No ownership action.",
          }
        : {
            state: "unavailable",
            servicePid: null,
            queuePid: null,
            diagnostic: null,
            nextAction: "Start integration.",
          },
    };
  };
  const verifiedResult = (): StartupStartResult => ({
    platform: "systemd",
    label: "omqueue.service",
    target: "omqueue.service",
    manifestPath: "/tmp/controlled/omqueue.service",
    manifestChanged: lifecycle === "stopped",
    service: { state: "running", pid: queueStatus.daemon.pid },
    queue: {
      state: "ready",
      ownerId: queueStatus.daemon.ownerId,
      pid: queueStatus.daemon.pid,
      startedAt: queueStatus.daemon.startedAt,
      processStartEvidence: queueStatus.daemon.processStartEvidence,
    },
  });
  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    readQueueStatus: async () => {
      if (lifecycle === "stopped") throw queueUnavailable;
      return queueStatus;
    },
    observeStartup: async () => startupStatus(),
    startStartup: async () => {
      startCalls += 1;
      lifecycle = "running";
      return verifiedResult();
    },
    stopStartup: async () => {
      stopCalls += 1;
      if (stopFailure === "inspection") {
        throw new QueueDiagnosticError({
          code: "STARTUP_SERVICE_INSPECTION_FAILED",
          message: "Controlled pre-effect inspection failed.",
          evidence: { target: "omqueue.service" },
          nextAction: "Inspect the service, then retry Stop.",
        });
      }
      if (stopFailure === "resume_before" || stopFailure === "resume_after") {
        throw new QueueDiagnosticError({
          code: "STARTUP_STOP_ADMISSION_RESUME_FAILED",
          message: "Controlled Queue admission resumption failed.",
          evidence: {
            target: "omqueue.service",
            platformControlAttempted: stopFailure === "resume_after",
          },
          nextAction: "Verify Queue admission and Startup ownership.",
        });
      }
      lifecycle = "stopped";
      const result: StartupStopResult = {
        platform: "systemd",
        label: "omqueue.service",
        target: "omqueue.service",
        manifestPath: "/tmp/controlled/omqueue.service",
        manifestRetained: true,
        service: { state: "stopped", previousPid: queueStatus.daemon.pid },
        queue: {
          state: "stopped",
          ownerId: queueStatus.daemon.ownerId,
          pid: queueStatus.daemon.pid,
          startedAt: queueStatus.daemon.startedAt,
          processStartEvidence: queueStatus.daemon.processStartEvidence,
        },
        nextAction: "Run 'omqueue startup start' later.",
      };
      return result;
    },
    restartStartup: async () => {
      restartCalls += 1;
      if (failRestart) {
        throw new QueueDiagnosticError({
          code: "STARTUP_SERVICE_CONTROL_FAILED",
          message: "Controlled Restart failed.",
          evidence: {
            target: "omqueue.service",
            output: "private raw manager failure",
          },
          nextAction:
            "Run '/usr/bin/systemctl --user status omqueue.service --no-pager', then retry Restart.",
        });
      }
      return verifiedResult();
    },
  });
  t.after(async () => {
    controller.abort();
    await web;
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };

  const stoppedResponse = await httpRequest(new URL("system-data", pageUrl), {
    headers,
  });
  const stoppedProjection = JSON.parse(stoppedResponse.body) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly start: { readonly available: boolean };
      readonly restart: { readonly available: boolean };
    };
  };
  assert.equal(stoppedProjection.startupActions.start.available, true);
  assert.equal(stoppedProjection.startupActions.restart.available, false);
  const startBody = JSON.stringify({
    action: "start",
    interactionId: "c0000000-0000-4000-8000-000000000001",
    observationFingerprint:
      stoppedProjection.startupActions.observationFingerprint,
  });
  const started = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: startBody,
  });
  assert.equal(started.statusCode, 200, started.body);
  assert.match(started.body, /"state":"ready"/u);
  assert.equal(startCalls, 1);
  const startReplay = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: startBody,
  });
  assert.equal(startReplay.statusCode, 200, startReplay.body);
  assert.equal(startCalls, 1);

  const runningResponse = await httpRequest(new URL("system-data", pageUrl), {
    headers,
  });
  const runningProjection = JSON.parse(runningResponse.body) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly start: { readonly available: boolean };
      readonly restart: { readonly available: boolean };
      readonly stop: { readonly available: boolean };
    };
  };
  assert.equal(runningProjection.startupActions.start.available, false);
  assert.equal(runningProjection.startupActions.restart.available, true);
  assert.equal(runningProjection.startupActions.stop.available, true);
  const restartBody = JSON.stringify({
    action: "restart",
    interactionId: "c0000000-0000-4000-8000-000000000002",
    observationFingerprint:
      runningProjection.startupActions.observationFingerprint,
  });
  const restarted = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: restartBody,
  });
  assert.equal(restarted.statusCode, 200, restarted.body);
  assert.equal(restartCalls, 1);
  const restartReplay = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: restartBody,
  });
  assert.equal(restartReplay.statusCode, 200, restartReplay.body);
  assert.equal(restartCalls, 1);

  const changedIntent = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      action: "start",
      interactionId: "c0000000-0000-4000-8000-000000000002",
      observationFingerprint:
        runningProjection.startupActions.observationFingerprint,
    }),
  });
  assert.equal(changedIntent.statusCode, 409, changedIntent.body);
  assert.match(changedIntent.body, /WEB_STARTUP_INTENT_CONFLICT/u);
  assert.equal(startCalls, 1);
  assert.equal(restartCalls, 1);

  failRestart = true;
  const failedRestartBody = JSON.stringify({
    action: "restart",
    interactionId: "c0000000-0000-4000-8000-000000000005",
    observationFingerprint:
      runningProjection.startupActions.observationFingerprint,
  });
  const failedRestart = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: failedRestartBody,
  });
  assert.equal(failedRestart.statusCode, 409, failedRestart.body);
  assert.match(failedRestart.body, /STARTUP_SERVICE_CONTROL_FAILED/u);
  assert.doesNotMatch(
    failedRestart.body,
    /systemctl|private raw manager failure/u,
  );
  assert.match(
    failedRestart.body,
    /Inspect the identified platform service in an owner-local terminal/u,
  );
  assert.equal(restartCalls, 2);
  const failedReplay = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: failedRestartBody,
  });
  assert.equal(failedReplay.statusCode, 409, failedReplay.body);
  assert.deepEqual(
    JSON.parse(failedReplay.body),
    JSON.parse(failedRestart.body),
  );
  assert.equal(restartCalls, 2);

  failRestart = false;
  for (const [failure, expectedOutcome, interactionId] of [
    ["inspection", "unchanged", "c0000000-0000-4000-8000-000000000008"],
    ["resume_before", "unchanged", "c0000000-0000-4000-8000-000000000009"],
    ["resume_after", "partial", "c0000000-0000-4000-8000-000000000010"],
  ] as const) {
    stopFailure = failure;
    const failedStop = await httpRequest(new URL("startup-control", pageUrl), {
      method: "POST",
      headers,
      body: JSON.stringify({
        action: "stop",
        interactionId,
        observationFingerprint:
          runningProjection.startupActions.observationFingerprint,
      }),
    });
    assert.equal(failedStop.statusCode, 409, failedStop.body);
    assert.match(
      failedStop.body,
      new RegExp(`"platformOutcome":"${expectedOutcome}"`, "u"),
    );
  }
  assert.equal(lifecycle, "running");
  stopFailure = "none";
  const stopBody = JSON.stringify({
    action: "stop",
    interactionId: "c0000000-0000-4000-8000-000000000006",
    observationFingerprint:
      runningProjection.startupActions.observationFingerprint,
  });
  const stopped = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: stopBody,
  });
  assert.equal(stopped.statusCode, 200, stopped.body);
  assert.match(stopped.body, /"platformOutcome":"stopped"/u);
  assert.match(stopped.body, /"manifestRetained":true/u);
  assert.equal(stopCalls, 4);
  const stopReplay = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: stopBody,
  });
  assert.deepEqual(JSON.parse(stopReplay.body), JSON.parse(stopped.body));
  assert.equal(stopCalls, 4);
  const afterStop = JSON.parse(
    (await httpRequest(new URL("system-data", pageUrl), { headers })).body,
  ) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly start: { readonly available: boolean };
      readonly stop: { readonly available: boolean };
    };
  };
  assert.equal(afterStop.startupActions.start.available, true);
  assert.equal(afterStop.startupActions.stop.available, false);
  const restartedAfterStop = await httpRequest(
    new URL("startup-control", pageUrl),
    {
      method: "POST",
      headers,
      body: JSON.stringify({
        action: "start",
        interactionId: "c0000000-0000-4000-8000-000000000007",
        observationFingerprint: afterStop.startupActions.observationFingerprint,
      }),
    },
  );
  assert.equal(restartedAfterStop.statusCode, 200, restartedAfterStop.body);
  assert.equal(startCalls, 2);
});

test("System Remove integration continues bounded blockers and replays settled partial outcomes without another effect", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const queueStatus = await requestQueueStatus(installation.env);
  const observation = (): StartupStatusResult => ({
    observedAt: "2026-08-22T14:00:00.000Z",
    adapter: {
      platform: "systemd",
      label: "omqueue.service",
      target: "omqueue.service",
      manifestPath: "/tmp/controlled/omqueue.service",
    },
    installation: {
      state: "installed",
      expectedSha256: "expected",
      observedSha256: "expected",
      diagnostic: null,
      nextAction: "No manifest action.",
    },
    platformService: {
      state: "running",
      evidence: {
        loaded: true,
        enabled: true,
        state: "running",
        pid: queueStatus.daemon.pid,
      },
      diagnostic: null,
      nextAction: "No platform action.",
    },
    queue: {
      state: "available",
      queueState: "ready",
      ownerId: queueStatus.daemon.ownerId,
      pid: queueStatus.daemon.pid,
      startedAt: queueStatus.daemon.startedAt,
      processStartEvidence: queueStatus.daemon.processStartEvidence,
      diagnostic: null,
      nextAction: "No Queue action.",
    },
    ownership: {
      state: "service",
      servicePid: queueStatus.daemon.pid,
      queuePid: queueStatus.daemon.pid,
      diagnostic: null,
      nextAction: "No ownership action.",
    },
  });
  let removalCalls = 0;
  let removalMode: "blockers" | "inspection" | "partial" | "success" =
    "blockers";
  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    readQueueStatus: async () => queueStatus,
    observeStartup: async () => observation(),
    removeStartup: async (_env, limit, cursor) => {
      removalCalls += 1;
      if (removalMode === "inspection") {
        throw new QueueDiagnosticError({
          code: "STARTUP_SERVICE_INSPECTION_FAILED",
          message:
            "The systemd service could not be inspected after stop control.",
          evidence: { target: "omqueue.service" },
          nextAction:
            "Inspect the service, then retry 'omqueue startup remove'.",
        });
      }
      if (removalMode === "partial") {
        throw new QueueDiagnosticError({
          code: "STARTUP_MANIFEST_REMOVE_FAILED",
          message: "The stopped systemd manifest could not be removed.",
          evidence: { manifestPath: "/tmp/controlled/omqueue.service" },
          nextAction:
            "Resolve the manifest error, run 'omqueue startup start', then retry 'omqueue startup remove'.",
        });
      }
      if (removalMode === "success") {
        return {
          platform: "systemd",
          label: "omqueue.service",
          target: "omqueue.service",
          manifestPath: "/tmp/controlled/omqueue.service",
          manifestRemoved: true,
          service: { state: "stopped", previousPid: queueStatus.daemon.pid },
          queue: {
            state: "stopped",
            ownerId: queueStatus.daemon.ownerId,
            pid: queueStatus.daemon.pid,
            startedAt: queueStatus.daemon.startedAt,
            processStartEvidence: queueStatus.daemon.processStartEvidence,
          },
        };
      }
      const activeAttempts =
        cursor === undefined
          ? [{ attemptId: "attempt-one", jobId: "job-one" }]
          : [{ attemptId: "attempt-two", jobId: "job-two" }];
      throw new QueueDiagnosticError({
        code: "STARTUP_ACTIVE_ATTEMPTS",
        message:
          "Startup adapter removal is blocked while Attempts are active.",
        evidence: {
          activeAttemptCount: 2,
          activeAttempts: JSON.stringify(activeAttempts),
          hasMore: cursor === undefined,
          ...(cursor === undefined ? { nextCursor: "controlled-next" } : {}),
        },
        nextAction:
          cursor === undefined
            ? `Continue blocker inspection with limit ${limit}.`
            : "Wait for every active Attempt to finish or Cancel explicitly, then start a fresh removal interaction.",
      });
    },
  });
  t.after(async () => {
    controller.abort();
    await web;
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };
  const projection = JSON.parse(
    (await httpRequest(new URL("system-data", pageUrl), { headers })).body,
  ) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly remove: { readonly available: boolean };
    };
  };
  assert.equal(projection.startupActions.remove.available, true);
  const baseIntent = {
    action: "remove",
    interactionId: "c0000000-0000-4000-8000-000000000008",
    observationFingerprint: projection.startupActions.observationFingerprint,
  };
  const first = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify(baseIntent),
  });
  assert.equal(first.statusCode, 409, first.body);
  assert.match(first.body, /attempt-one|controlled-next/u);
  assert.equal(removalCalls, 1);
  const firstReplay = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify(baseIntent),
  });
  assert.deepEqual(JSON.parse(firstReplay.body), JSON.parse(first.body));
  assert.equal(removalCalls, 1);
  const continuation = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({ ...baseIntent, cursor: "controlled-next" }),
  });
  assert.equal(continuation.statusCode, 409, continuation.body);
  assert.match(continuation.body, /attempt-two/u);
  assert.equal(removalCalls, 2);
  const changedCursor = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({ ...baseIntent, cursor: "changed" }),
  });
  assert.equal(changedCursor.statusCode, 409, changedCursor.body);
  assert.match(changedCursor.body, /WEB_STARTUP_INTENT_CONFLICT/u);
  assert.equal(removalCalls, 2);

  removalMode = "partial";
  const partialIntent = {
    ...baseIntent,
    interactionId: "c0000000-0000-4000-8000-000000000009",
  };
  const partialFailure = await httpRequest(
    new URL("startup-control", pageUrl),
    { method: "POST", headers, body: JSON.stringify(partialIntent) },
  );
  assert.equal(partialFailure.statusCode, 409, partialFailure.body);
  assert.match(partialFailure.body, /"platformOutcome":"partial"/u);
  assert.match(partialFailure.body, /startup start.*startup remove/u);
  const partialReplay = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify(partialIntent),
  });
  assert.deepEqual(
    JSON.parse(partialReplay.body),
    JSON.parse(partialFailure.body),
  );
  assert.equal(removalCalls, 3);

  removalMode = "inspection";
  const inspectionIntent = {
    ...baseIntent,
    interactionId: "c0000000-0000-4000-8000-000000000012",
  };
  const inspectionFailure = await httpRequest(
    new URL("startup-control", pageUrl),
    { method: "POST", headers, body: JSON.stringify(inspectionIntent) },
  );
  assert.equal(inspectionFailure.statusCode, 409, inspectionFailure.body);
  assert.match(inspectionFailure.body, /"platformOutcome":"partial"/u);
  const inspectionReplay = await httpRequest(
    new URL("startup-control", pageUrl),
    { method: "POST", headers, body: JSON.stringify(inspectionIntent) },
  );
  assert.deepEqual(
    JSON.parse(inspectionReplay.body),
    JSON.parse(inspectionFailure.body),
  );
  assert.equal(removalCalls, 4);

  removalMode = "success";
  const successIntent = {
    ...baseIntent,
    interactionId: "c0000000-0000-4000-8000-000000000010",
  };
  const removed = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify(successIntent),
  });
  assert.equal(removed.statusCode, 200, removed.body);
  assert.match(removed.body, /"platformOutcome":"removed"/u);
  assert.match(removed.body, /"manifestRemoved":true/u);
  const removedReplay = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify(successIntent),
  });
  assert.deepEqual(JSON.parse(removedReplay.body), JSON.parse(removed.body));
  assert.equal(removalCalls, 5);
});

test("browser Remove crosses the production adapter and Queue boundaries, preserves history, and permits reinstall", async (t) => {
  const installation = await createInstallation();
  const command = {
    executable: process.execPath,
    arguments: [cliPath, "daemon", "run", "--json"],
  } as const;
  const installationUser = {
    uid: process.getuid?.() ?? 1000,
    username: installation.env.USER ?? "operator",
  };
  let daemon: RunningCommand | undefined;
  const service: SystemdStartupService = {
    platform: "systemd",
    label: "omqueue.service",
    target: "omqueue.service",
    async inspect(): Promise<PlatformServiceState> {
      const pid = daemon?.child.pid;
      return pid === undefined
        ? { loaded: true, enabled: false, state: "stopped" }
        : { loaded: true, enabled: true, state: "running", pid };
    },
    async reload(): Promise<void> {},
    async enableStart(): Promise<void> {
      daemon = startCommand(["daemon", "run"], installation.env);
      await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
    },
    async restart(): Promise<void> {
      throw new Error("restart is not used by browser Remove");
    },
    async disableStop(): Promise<void> {
      if (daemon !== undefined) await stopCommand(daemon);
      daemon = undefined;
    },
  };
  await startInstalledQueue({
    env: installation.env,
    platform: "linux",
    service,
    command,
    installationUser,
    status: requestQueueStatus,
  });
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.stdout.write('remove-preserved')"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "browser-startup-remove-preservation",
    {},
  );
  await waitForJobState(installation.env, job.jobId, "succeeded");
  const beforeRemoval = await requestQueueJobInspect(
    installation.env,
    job.jobId,
  );
  const eventsBeforeRemoval = await requestQueueEventCatchUp(
    installation.env,
    200,
  );

  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    observeStartup: async (_env, queueStatus, queueDiagnostic) =>
      await observeStartupStatus({
        env: installation.env,
        platform: "linux",
        service,
        command,
        installationUser,
        status: async () => {
          if (queueStatus !== null) return queueStatus;
          throw new QueueDiagnosticError(
            queueDiagnostic ?? {
              code: "QUEUE_DAEMON_UNAVAILABLE",
              message: "Queue daemon unavailable during controlled removal.",
              evidence: {},
              nextAction: "Reinstall and start the preserved Queue.",
            },
          );
        },
      }),
    removeStartup: async (_env, limit, cursor) =>
      await removeInstalledQueue({
        env: installation.env,
        platform: "linux",
        service,
        installationUser,
        status: requestQueueStatus,
        limit,
        ...(cursor === undefined ? {} : { cursor }),
      }),
  });
  t.after(async () => {
    controller.abort();
    await web;
    if (daemon !== undefined) await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };
  const initial = JSON.parse(
    (await httpRequest(new URL("system-data", pageUrl), { headers })).body,
  ) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly remove: { readonly available: boolean };
    };
  };
  assert.equal(initial.startupActions.remove.available, true);
  const removed = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      action: "remove",
      interactionId: "c0000000-0000-4000-8000-000000000011",
      observationFingerprint: initial.startupActions.observationFingerprint,
    }),
  });
  assert.equal(removed.statusCode, 200, removed.body);
  const removalOutcome = JSON.parse(removed.body) as {
    readonly platformOutcome: string;
    readonly result: { readonly manifestPath: string };
  };
  assert.equal(removalOutcome.platformOutcome, "removed");
  await assert.rejects(readFile(removalOutcome.result.manifestPath), {
    code: "ENOENT",
  });
  assert.equal(daemon, undefined);
  const consoleAfterRemoval = await httpRequest(new URL("system", pageUrl), {
    headers,
  });
  assert.equal(consoleAfterRemoval.statusCode, 200);

  await startInstalledQueue({
    env: installation.env,
    platform: "linux",
    service,
    command,
    installationUser,
    status: requestQueueStatus,
  });
  assert.deepEqual(
    await requestQueueJobInspect(installation.env, job.jobId),
    beforeRemoval,
  );
  assert.deepEqual(
    (await requestQueueEventCatchUp(installation.env, 200)).events,
    eventsBeforeRemoval.events,
  );
});

test("browser Stop crosses the production Queue and adapter boundaries, persists stopped state, and later Starts preserved history", async (t) => {
  const installation = await createInstallation();
  const command = {
    executable: process.execPath,
    arguments: [cliPath, "daemon", "run", "--json"],
  } as const;
  const installationUser = {
    uid: process.getuid?.() ?? 1000,
    username: installation.env.USER ?? "operator",
  };
  let daemon: RunningCommand | undefined;
  const service: SystemdStartupService = {
    platform: "systemd",
    label: "omqueue.service",
    target: "omqueue.service",
    async inspect(): Promise<PlatformServiceState> {
      const pid = daemon?.child.pid;
      return pid === undefined
        ? { loaded: true, enabled: false, state: "stopped" }
        : { loaded: true, enabled: true, state: "running", pid };
    },
    async reload(): Promise<void> {},
    async enableStart(): Promise<void> {
      daemon = startCommand(["daemon", "run"], installation.env);
      await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
    },
    async restart(): Promise<void> {
      throw new Error("restart is not used by browser Stop");
    },
    async disableStop(): Promise<void> {
      if (daemon !== undefined) await stopCommand(daemon);
      daemon = undefined;
    },
  };
  await startInstalledQueue({
    env: installation.env,
    platform: "linux",
    service,
    command,
    installationUser,
    status: requestQueueStatus,
  });
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument("process.stdout.write('stop-preserved')"),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "browser-startup-stop-preservation",
    {},
  );
  await waitForJobState(installation.env, job.jobId, "succeeded");
  const beforeStop = await requestQueueJobInspect(installation.env, job.jobId);
  const eventsBeforeStop = await requestQueueEventCatchUp(
    installation.env,
    200,
  );

  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    observeStartup: async (_env, queueStatus, queueDiagnostic) =>
      await observeStartupStatus({
        env: installation.env,
        platform: "linux",
        service,
        command,
        installationUser,
        status: async () => {
          if (queueStatus !== null) return queueStatus;
          throw new QueueDiagnosticError(
            queueDiagnostic ?? {
              code: "QUEUE_DAEMON_UNAVAILABLE",
              message: "Queue daemon unavailable after controlled Stop.",
              evidence: {},
              nextAction: "Start the retained Queue installation.",
            },
          );
        },
      }),
    stopStartup: async (_env, limit, cursor) =>
      await stopInstalledQueue({
        env: installation.env,
        platform: "linux",
        service,
        command,
        installationUser,
        status: requestQueueStatus,
        limit,
        ...(cursor === undefined ? {} : { cursor }),
      }),
  });
  t.after(async () => {
    controller.abort();
    await web;
    if (daemon !== undefined) await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };
  const initial = JSON.parse(
    (await httpRequest(new URL("system-data", pageUrl), { headers })).body,
  ) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly stop: { readonly available: boolean };
    };
  };
  assert.equal(initial.startupActions.stop.available, true);
  const stopped = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      action: "stop",
      interactionId: "c0000000-0000-4000-8000-000000000013",
      observationFingerprint: initial.startupActions.observationFingerprint,
    }),
  });
  assert.equal(stopped.statusCode, 200, stopped.body);
  assert.match(stopped.body, /"platformOutcome":"stopped"/u);
  const outcome = JSON.parse(stopped.body) as {
    readonly result: {
      readonly manifestPath: string;
      readonly manifestRetained: boolean;
    };
  };
  assert.equal(outcome.result.manifestRetained, true);
  assert.ok((await readFile(outcome.result.manifestPath)).length > 0);
  assert.equal(daemon, undefined);
  const retainedStatus = await observeStartupStatus({
    env: installation.env,
    platform: "linux",
    service,
    command,
    installationUser,
    status: async () => {
      throw new QueueDiagnosticError({
        code: "QUEUE_DAEMON_UNAVAILABLE",
        message: "Queue stopped.",
        evidence: {},
        nextAction: "Run startup start.",
      });
    },
  });
  assert.equal(retainedStatus.installation.state, "installed");
  assert.equal(retainedStatus.platformService.state, "stopped");

  await startInstalledQueue({
    env: installation.env,
    platform: "linux",
    service,
    command,
    installationUser,
    status: requestQueueStatus,
  });
  assert.deepEqual(
    await requestQueueJobInspect(installation.env, job.jobId),
    beforeStop,
  );
  assert.deepEqual(
    (await requestQueueEventCatchUp(installation.env, 200)).events,
    eventsBeforeStop.events,
  );
});

test("browser Restart crosses the production adapter boundary while the console and active Attempt supervisor survive", async (t) => {
  const installation = await createInstallation();
  const command = {
    executable: process.execPath,
    arguments: [cliPath, "daemon", "run", "--json"],
  } as const;
  const installationUser = {
    uid: process.getuid?.() ?? 1000,
    username: installation.env.USER ?? "operator",
  };
  let daemon: RunningCommand | undefined;
  let restartStopped!: () => void;
  const restartStoppedPromise = new Promise<void>((resolve) => {
    restartStopped = resolve;
  });
  let resumeRestart!: () => void;
  const restartResume = new Promise<void>((resolve) => {
    resumeRestart = resolve;
  });
  const service: SystemdStartupService = {
    platform: "systemd",
    label: "omqueue.service",
    target: "omqueue.service",
    async inspect(): Promise<PlatformServiceState> {
      const pid = daemon?.child.pid;
      return pid === undefined
        ? { loaded: true, enabled: true, state: "stopped" }
        : { loaded: true, enabled: true, state: "running", pid };
    },
    async reload(): Promise<void> {},
    async enableStart(): Promise<void> {
      daemon = startCommand(["daemon", "run"], installation.env);
      await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
    },
    async restart(): Promise<void> {
      assert.ok(daemon !== undefined);
      await stopCommand(daemon);
      daemon = undefined;
      restartStopped();
      await restartResume;
      daemon = startCommand(["daemon", "run"], installation.env);
      await waitForOutput(
        daemon,
        /Queue daemon ready:/u,
        "replacement Queue daemon",
      );
    },
    async disableStop(): Promise<void> {
      if (daemon !== undefined) await stopCommand(daemon);
      daemon = undefined;
    },
  };
  await startInstalledQueue({
    env: installation.env,
    platform: "linux",
    service,
    command,
    installationUser,
    status: requestQueueStatus,
  });
  const definition = await requestQueueDefinitionApply(
    installation.env,
    executableDefinitionDocument(
      "setTimeout(() => process.stdout.write('supervisor survived'), 1000)",
    ),
  );
  await requestQueueDefinitionEnable(installation.env, definition.definitionId);
  const job = await requestQueueTrigger(
    installation.env,
    definition.definitionId,
    "browser-startup-restart-active-attempt",
    {},
  );
  await waitForJobState(installation.env, job.jobId, "running");

  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    observeStartup: async (_env, queueStatus, queueDiagnostic) =>
      await observeStartupStatus({
        env: installation.env,
        platform: "linux",
        service,
        command,
        installationUser,
        status: async () => {
          if (queueStatus !== null) return queueStatus;
          throw new QueueDiagnosticError(
            queueDiagnostic ?? {
              code: "QUEUE_DAEMON_UNAVAILABLE",
              message: "Queue daemon unavailable during controlled restart.",
              evidence: {},
              nextAction: "Wait for verified recovery.",
            },
          );
        },
      }),
    restartStartup: async () =>
      await restartInstalledQueue({
        env: installation.env,
        platform: "linux",
        service,
        command,
        installationUser,
        status: requestQueueStatus,
      }),
  });
  t.after(async () => {
    resumeRestart();
    controller.abort();
    await web;
    if (daemon !== undefined) await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };
  const initial = JSON.parse(
    (await httpRequest(new URL("system-data", pageUrl), { headers })).body,
  ) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly restart: { readonly available: boolean };
    };
  };
  assert.equal(initial.startupActions.restart.available, true);
  const restartResponse = httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      action: "restart",
      interactionId: "c0000000-0000-4000-8000-000000000007",
      observationFingerprint: initial.startupActions.observationFingerprint,
    }),
  });
  await restartStoppedPromise;
  const availableDuringRestart = await httpRequest(new URL("system", pageUrl), {
    headers,
  });
  assert.equal(availableDuringRestart.statusCode, 200);
  assert.match(
    availableDuringRestart.body,
    /Keep background operation available/u,
  );
  resumeRestart();
  const restarted = await restartResponse;
  assert.equal(restarted.statusCode, 200, restarted.body);
  assert.match(restarted.body, /"state":"ready"/u);
  await waitForJobState(installation.env, job.jobId, "succeeded");
  assert.ok(daemon !== undefined);
});

test("Startup browser intent rejects changed ownership and unauthorized or open shapes before effects", async (t) => {
  const installation = await createInstallation();
  const daemon = startCommand(["daemon", "run"], installation.env);
  await waitForOutput(daemon, /Queue daemon ready:/u, "Queue daemon");
  const queueStatus = await requestQueueStatus(installation.env);
  let ownership: "service" | "foreground" = "service";
  let calls = 0;
  const observation = (): StartupStatusResult => ({
    observedAt: "2026-08-22T13:30:00.000Z",
    adapter: {
      platform: "systemd",
      label: "omqueue.service",
      target: "omqueue.service",
      manifestPath: "/tmp/controlled/omqueue.service",
    },
    installation: {
      state: "installed",
      expectedSha256: "expected",
      observedSha256: "expected",
      diagnostic: null,
      nextAction: "No manifest action.",
    },
    platformService: {
      state: ownership === "service" ? "running" : "stopped",
      evidence:
        ownership === "service"
          ? {
              loaded: true,
              enabled: true,
              state: "running",
              pid: queueStatus.daemon.pid,
            }
          : { loaded: false, state: "stopped" },
      diagnostic: null,
      nextAction: "Inspect service ownership.",
    },
    queue: {
      state: "available",
      queueState: "ready",
      ownerId: queueStatus.daemon.ownerId,
      pid: queueStatus.daemon.pid,
      startedAt: queueStatus.daemon.startedAt,
      processStartEvidence: queueStatus.daemon.processStartEvidence,
      diagnostic: null,
      nextAction: "No Queue action.",
    },
    ownership: {
      state: ownership,
      servicePid: ownership === "service" ? queueStatus.daemon.pid : null,
      queuePid: queueStatus.daemon.pid,
      diagnostic: null,
      nextAction:
        ownership === "service"
          ? "No ownership action."
          : "Stop the foreground daemon in its terminal and rerun 'omqueue daemon run'.",
    },
  });
  const controller = new AbortController();
  let resolveReady!: (url: string) => void;
  const ready = new Promise<string>((resolve) => (resolveReady = resolve));
  const web = runLocalWebConsole({
    env: installation.env,
    stopSignal: controller.signal,
    onReady: ({ url }) => resolveReady(url),
    readQueueStatus: async () => queueStatus,
    observeStartup: async () => observation(),
    restartStartup: async () => {
      calls += 1;
      throw new Error("must not run");
    },
  });
  t.after(async () => {
    controller.abort();
    await web;
    await stopCommand(daemon);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const authorizedUrl = await ready;
  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);
  const headers = {
    Cookie: cookie,
    Origin: pageUrl.origin,
    "Sec-Fetch-Site": "same-origin",
    "Content-Type": "application/json",
  };
  const initial = JSON.parse(
    (await httpRequest(new URL("system-data", pageUrl), { headers })).body,
  ) as {
    readonly startupActions: {
      readonly observationFingerprint: string;
      readonly restart: { readonly available: boolean };
    };
  };
  assert.equal(initial.startupActions.restart.available, true);
  ownership = "foreground";
  const body = JSON.stringify({
    action: "restart",
    interactionId: "c0000000-0000-4000-8000-000000000003",
    observationFingerprint: initial.startupActions.observationFingerprint,
  });
  const changed = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body,
  });
  assert.equal(changed.statusCode, 409, changed.body);
  assert.match(changed.body, /WEB_STARTUP_OBSERVATION_CHANGED/u);
  assert.match(changed.body, /foreground/u);
  assert.equal(calls, 0);

  const crossOrigin = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers: { ...headers, Origin: "https://attacker.invalid" },
    body,
  });
  assert.equal(crossOrigin.statusCode, 403);
  const openShape = await httpRequest(new URL("startup-control", pageUrl), {
    method: "POST",
    headers,
    body: JSON.stringify({
      action: "restart",
      interactionId: "c0000000-0000-4000-8000-000000000004",
      observationFingerprint: initial.startupActions.observationFingerprint,
      command: "/usr/bin/systemctl restart",
    }),
  });
  assert.equal(openShape.statusCode, 400, openShape.body);
  assert.match(openShape.body, /WEB_STARTUP_INTENT_INVALID/u);
  const duplicateField = await httpRequest(
    new URL("startup-control", pageUrl),
    {
      method: "POST",
      headers,
      body: `{"action":"restart","action":"start","interactionId":"c0000000-0000-4000-8000-000000000006","observationFingerprint":"${initial.startupActions.observationFingerprint}"}`,
    },
  );
  assert.equal(duplicateField.statusCode, 400, duplicateField.body);
  assert.match(duplicateField.body, /WEB_STARTUP_INTENT_INVALID/u);
  assert.equal(calls, 0);
});

test("concurrent web commands choose distinct ephemeral ports with bounded JSON startup output", async (t) => {
  const installation = await createInstallation();
  const first = startCommand(["web"], installation.env);
  const second = startCommand(["web", "--json"], installation.env);
  t.after(async () => {
    await stopCommand(first);
    await stopCommand(second);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const firstReady = await waitForOutput(
    first,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[^\s]+)\n/u,
    "first web console",
  );
  const secondReady = await waitForOutput(
    second,
    /(\{"ok":true,"operation":"web","url":"http:\/\/127\.0\.0\.1:\d+\/[^\n"]+"\})\n/u,
    "second web console",
  );
  const firstUrl = new URL(firstReady[1] as string);
  const secondBody = JSON.parse(secondReady[1] as string) as {
    readonly ok: boolean;
    readonly operation: string;
    readonly url: string;
  };
  const secondUrl = new URL(secondBody.url);

  assert.equal(secondBody.ok, true);
  assert.equal(secondBody.operation, "web");
  assert.notEqual(firstUrl.port, secondUrl.port);
  assert.notEqual(
    firstUrl.pathname.split("/")[1],
    secondUrl.pathname.split("/")[1],
  );
  assert.ok(Buffer.byteLength(second.output.stdout, "utf8") <= 256);
  assert.equal(first.output.stderr, "");
  assert.equal(second.output.stderr, "");
});

test("web security rejects independent and cross-origin requests before daemon-down status", async (t) => {
  const installation = await createInstallation();
  const web = startCommand(["web"], installation.env);
  t.after(async () => {
    await stopCommand(web);
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });
  const ready = await waitForOutput(
    web,
    /Web console: (http:\/\/127\.0\.0\.1:\d+\/[A-Za-z0-9_-]{22}\/bootstrap\/[A-Za-z0-9_-]{43})\n/u,
    "web console",
  );
  const authorizedUrl = ready[1];
  assert.ok(authorizedUrl !== undefined);
  const parsedUrl = new URL(authorizedUrl);

  const wrongHost = await httpRequest(authorizedUrl, {
    headers: { Host: `localhost:${parsedUrl.port}` },
  });
  assert.equal(wrongHost.statusCode, 403);
  assert.equal(wrongHost.headers["set-cookie"], undefined);

  const wrongOrigin = await httpRequest(authorizedUrl, {
    headers: {
      Origin: "http://example.invalid",
      "Sec-Fetch-Site": "cross-site",
    },
  });
  assert.equal(wrongOrigin.statusCode, 403);
  assert.equal(wrongOrigin.headers["set-cookie"], undefined);

  const bootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  assert.equal(bootstrap.statusCode, 303);
  const cookie = sessionCookie(bootstrap.headers);
  const pageUrl = new URL(bootstrap.headers.location as string, authorizedUrl);

  const independentBootstrap = await httpRequest(authorizedUrl, {
    headers: { "Sec-Fetch-Site": "none" },
  });
  assert.equal(independentBootstrap.statusCode, 403);
  assert.equal(independentBootstrap.headers["set-cookie"], undefined);

  const missingSession = await httpRequest(pageUrl);
  assert.equal(missingSession.statusCode, 403);
  const wrongSession = await httpRequest(pageUrl, {
    headers: { Cookie: "omqueue_session=wrong" },
  });
  assert.equal(wrongSession.statusCode, 403);
  const crossSiteSession = await httpRequest(pageUrl, {
    headers: { Cookie: cookie, "Sec-Fetch-Site": "cross-site" },
  });
  assert.equal(crossSiteSession.statusCode, 403);
  const crossOriginSession = await httpRequest(pageUrl, {
    headers: { Cookie: cookie, Origin: "http://example.invalid" },
  });
  assert.equal(crossOriginSession.statusCode, 403);

  const mutation = await httpRequest(pageUrl, {
    method: "POST",
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(mutation.statusCode, 405);
  assert.equal(mutation.headers.allow, "GET, HEAD");

  const cancellationUrl = new URL("job-cancel", pageUrl);
  const cancellationBody = JSON.stringify({
    interactionId: "b15d5520-ed70-4949-b467-09521916a82e",
    jobId: "job-with-daemon-down",
  });
  const unauthorizedCancellation = await httpRequest(cancellationUrl, {
    method: "POST",
    headers: {
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: cancellationBody,
  });
  assert.equal(unauthorizedCancellation.statusCode, 403);
  const crossOriginCancellation = await httpRequest(cancellationUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: "http://example.invalid",
      "Sec-Fetch-Site": "cross-site",
      "Content-Type": "application/json",
    },
    body: cancellationBody,
  });
  assert.equal(crossOriginCancellation.statusCode, 403);
  const malformedCancellation = await httpRequest(cancellationUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      interactionId: "b15d5520-ed70-4949-b467-09521916a82e",
      jobId: "job-with-daemon-down",
      operation: "job retry",
    }),
  });
  assert.equal(malformedCancellation.statusCode, 400);
  assert.match(malformedCancellation.body, /WEB_CANCELLATION_INTENT_INVALID/u);
  const daemonLoss = await httpRequest(cancellationUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: cancellationBody,
  });
  assert.equal(daemonLoss.statusCode, 503);
  assert.match(daemonLoss.body, /QUEUE_DAEMON_UNAVAILABLE/u);
  assert.match(daemonLoss.body, /b15d5520-ed70-4949-b467-09521916a82e/u);
  const daemonLossReplay = await httpRequest(cancellationUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: cancellationBody,
  });
  assert.equal(daemonLossReplay.statusCode, 503);
  assert.match(daemonLossReplay.body, /QUEUE_DAEMON_UNAVAILABLE/u);

  const recoveryUrl = new URL("job-recovery", pageUrl);
  const recoveryBody = JSON.stringify({
    action: "retry",
    interactionId: "c25d5520-ed70-4949-b467-09521916a82f",
    jobId: "job-with-daemon-down",
  });
  const unauthorizedRecovery = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: {
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: recoveryBody,
  });
  assert.equal(unauthorizedRecovery.statusCode, 403);
  const crossOriginRecovery = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: "http://example.invalid",
      "Sec-Fetch-Site": "cross-site",
      "Content-Type": "application/json",
    },
    body: recoveryBody,
  });
  assert.equal(crossOriginRecovery.statusCode, 403);
  const malformedRecovery = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      action: "retry",
      interactionId: "c25d5520-ed70-4949-b467-09521916a82f",
      jobId: "job-with-daemon-down",
      operation: "job retry",
    }),
  });
  assert.equal(malformedRecovery.statusCode, 400);
  assert.match(malformedRecovery.body, /WEB_RECOVERY_INTENT_INVALID/u);
  const recoveryDaemonLoss = await httpRequest(recoveryUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: recoveryBody,
  });
  assert.equal(recoveryDaemonLoss.statusCode, 503);
  assert.match(recoveryDaemonLoss.body, /QUEUE_DAEMON_UNAVAILABLE/u);
  assert.match(
    recoveryDaemonLoss.body,
    /c25d5520-ed70-4949-b467-09521916a82f/u,
  );

  const quickRunUrl = new URL("quick-run", pageUrl);
  const quickRunBody = JSON.stringify({
    interactionId: "144d5520-ed70-4949-b467-09521916a844",
    executable: "/usr/bin/true",
    argv: [],
    cwd: "/",
  });
  const unauthorizedQuickRun = await httpRequest(quickRunUrl, {
    method: "POST",
    headers: {
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: quickRunBody,
  });
  assert.equal(unauthorizedQuickRun.statusCode, 403);
  const crossOriginQuickRun = await httpRequest(quickRunUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: "http://example.invalid",
      "Sec-Fetch-Site": "cross-site",
      "Content-Type": "application/json",
    },
    body: quickRunBody,
  });
  assert.equal(crossOriginQuickRun.statusCode, 403);
  const malformedQuickRun = await httpRequest(quickRunUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ ...JSON.parse(quickRunBody), environment: {} }),
  });
  assert.equal(malformedQuickRun.statusCode, 400);
  assert.match(malformedQuickRun.body, /WEB_QUICK_RUN_INTENT_INVALID/u);
  const quickRunDaemonLoss = await httpRequest(quickRunUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: quickRunBody,
  });
  assert.equal(quickRunDaemonLoss.statusCode, 503);
  assert.match(quickRunDaemonLoss.body, /QUEUE_DAEMON_UNAVAILABLE/u);

  const definitionApplyUrl = new URL("definition-apply", pageUrl);
  const definitionApplyBody = JSON.stringify({
    interactionId: "d35d5520-ed70-4949-b467-09521916a830",
    definition: definitionDocument("daemon-down-editor"),
  });
  const unauthorizedDefinitionApply = await httpRequest(definitionApplyUrl, {
    method: "POST",
    headers: {
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: definitionApplyBody,
  });
  assert.equal(unauthorizedDefinitionApply.statusCode, 403);
  const crossOriginDefinitionApply = await httpRequest(definitionApplyUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: "http://example.invalid",
      "Sec-Fetch-Site": "cross-site",
      "Content-Type": "application/json",
    },
    body: definitionApplyBody,
  });
  assert.equal(crossOriginDefinitionApply.statusCode, 403);
  const malformedDefinitionApply = await httpRequest(definitionApplyUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      interactionId: "d35d5520-ed70-4949-b467-09521916a830",
      definition: definitionDocument("daemon-down-editor"),
      operation: "definition apply",
    }),
  });
  assert.equal(malformedDefinitionApply.statusCode, 400);
  assert.match(
    malformedDefinitionApply.body,
    /WEB_DEFINITION_APPLY_INTENT_INVALID/u,
  );
  const definitionApplyDaemonLoss = await httpRequest(definitionApplyUrl, {
    method: "POST",
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
      "Content-Type": "application/json",
    },
    body: definitionApplyBody,
  });
  assert.equal(definitionApplyDaemonLoss.statusCode, 503);
  assert.match(definitionApplyDaemonLoss.body, /QUEUE_DAEMON_UNAVAILABLE/u);
  assert.match(
    definitionApplyDaemonLoss.body,
    /d35d5520-ed70-4949-b467-09521916a830/u,
  );

  const page = await httpRequest(pageUrl, {
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
    },
  });
  assert.equal(page.statusCode, 200);
  assert.match(page.body, /Synchronizing Queue status/u);
  assert.doesNotMatch(page.body, /QUEUE_DAEMON_UNAVAILABLE|queue\.sock/u);

  const eventUrl = new URL("events", pageUrl);
  const rejectedEventOrigin = await httpRequest(eventUrl, {
    headers: {
      Cookie: cookie,
      Origin: "http://example.invalid",
      "Sec-Fetch-Site": "cross-site",
    },
  });
  assert.equal(rejectedEventOrigin.statusCode, 403);
  const stream = await openDashboardStream(pageUrl, cookie);
  const unavailable = await stream.next(
    (projection) => projection.phase === "unavailable",
    "authorized daemon-down projection",
  );
  assert.equal(
    unavailable.synchronization.diagnostic?.code,
    "QUEUE_DAEMON_UNAVAILABLE",
  );
  await stream.close();

  const sharedTab = await httpRequest(pageUrl, {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(sharedTab.statusCode, 200);
  assert.match(sharedTab.body, /Synchronizing Queue status/u);

  const sameSessionBootstrap = await httpRequest(authorizedUrl, {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(sameSessionBootstrap.statusCode, 303);
  assert.equal(sameSessionBootstrap.headers["set-cookie"], undefined);

  const jobsRoute = await httpRequest(new URL("jobs", pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(jobsRoute.statusCode, 200);
  assert.match(jobsRoute.body, /aria-current="page">Jobs/u);

  const definitionsRoute = await httpRequest(new URL("definitions", pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(definitionsRoute.statusCode, 200);
  assert.match(
    definitionsRoute.body,
    /Advanced Job Definitions|Job Definitions/u,
  );

  const runRoute = await httpRequest(new URL("run", pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(runRoute.statusCode, 200);
  assert.match(runRoute.body, /<h1 id="run-heading">Run a command<\/h1>/u);
  assert.match(runRoute.body, /Advanced: Trigger an existing Job Definition/u);

  const schedulesRoute = await httpRequest(new URL("schedules", pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(schedulesRoute.statusCode, 200);
  assert.match(schedulesRoute.body, /See what runs later/u);

  const systemRoute = await httpRequest(new URL("system", pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(systemRoute.statusCode, 200);
  assert.match(systemRoute.body, /Keep background operation available/u);
  assert.match(
    systemRoute.body,
    /Queue response, Host configuration, storage/u,
  );
  assert.match(systemRoute.body, /Complete System identities/u);
  const systemMarkup = systemRoute.body.match(
    /<section id="system-view"[\s\S]*?<section id="definitions-view"/u,
  )?.[0];
  assert.ok(systemMarkup !== undefined);
  assert.match(systemMarkup, /id="startup-start-open"/u);
  assert.match(systemMarkup, /id="startup-restart-open"/u);
  assert.match(systemMarkup, /id="startup-remove-open"/u);
  assert.match(
    systemMarkup,
    /This is not Stop, Restart, Job Cancellation, or durable Queue deletion/u,
  );
  const rejectedRoute = await httpRequest(new URL("output", pageUrl), {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(rejectedRoute.statusCode, 404);

  for (const response of [
    wrongHost,
    wrongOrigin,
    independentBootstrap,
    missingSession,
    wrongSession,
    crossSiteSession,
    crossOriginSession,
    mutation,
    unauthorizedCancellation,
    crossOriginCancellation,
    malformedCancellation,
    daemonLoss,
    daemonLossReplay,
    unauthorizedRecovery,
    crossOriginRecovery,
    malformedRecovery,
    recoveryDaemonLoss,
    unauthorizedQuickRun,
    crossOriginQuickRun,
    malformedQuickRun,
    quickRunDaemonLoss,
    unauthorizedDefinitionApply,
    crossOriginDefinitionApply,
    malformedDefinitionApply,
    definitionApplyDaemonLoss,
    page,
    rejectedEventOrigin,
  ]) {
    assert.match(
      String(response.headers["content-security-policy"] ?? ""),
      /default-src 'none'.*connect-src 'self'.*script-src 'self'.*style-src 'self'/u,
    );
    assert.equal(response.headers["access-control-allow-origin"], undefined);
  }
});
