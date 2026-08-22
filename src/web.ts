import { randomBytes, timingSafeEqual } from "node:crypto";
import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from "node:http";
import type { AddressInfo } from "node:net";
import {
  isQueueDiagnosticError,
  QueueDiagnosticError,
  type QueueDiagnostic,
} from "./diagnostic.js";
import {
  openQueueEventWatch,
  requestQueueEventCatchUp,
  requestQueueStatus,
  type QueueEventWatchConnection,
  type QueueStatus,
} from "./protocol.js";

const LOOPBACK_HOST = "127.0.0.1";
const SESSION_COOKIE = "omqueue_session";
const CAPABILITY_BYTES = 32;
const CONSOLE_ID_BYTES = 16;
const WATCH_RECONNECT_MS = 500;

const CONTENT_SECURITY_POLICY = [
  "default-src 'none'",
  "base-uri 'none'",
  "connect-src 'self'",
  "font-src 'none'",
  "form-action 'none'",
  "frame-ancestors 'none'",
  "img-src 'none'",
  "media-src 'none'",
  "object-src 'none'",
  "script-src 'self'",
  "style-src 'self'",
].join("; ");

const STYLESHEET = `:root {
  color-scheme: dark;
  font-family: Inter, ui-sans-serif, system-ui, -apple-system, sans-serif;
  line-height: 1.5;
  background: #0b1020;
  color: #e8edf7;
}
* { box-sizing: border-box; }
body { margin: 0; min-width: 0; overflow-wrap: anywhere; background: #0b1020; }
a { color: inherit; }
.shell-header { border-bottom: 1px solid #2b3750; background: #10182a; }
.shell-header__inner,
.page { width: min(72rem, calc(100% - 2rem)); margin-inline: auto; }
.shell-header__inner {
  display: flex;
  align-items: center;
  justify-content: space-between;
  min-height: 4.5rem;
  gap: 2rem;
}
.brand { margin: 0; font-size: 1.125rem; font-weight: 750; letter-spacing: 0.01em; }
.brand span { color: #aab7cc; font-weight: 500; }
.primary-nav { display: flex; gap: 0.25rem; }
.primary-nav a {
  display: inline-block;
  padding: 0.55rem 0.8rem;
  border-radius: 0.45rem;
  color: #dce6f7;
  font-weight: 650;
  text-decoration: none;
}
.primary-nav a[aria-current="page"] { background: #24324b; }
.page { padding-block: 2.5rem 4rem; }
.page-heading { margin-bottom: 1.5rem; }
.eyebrow {
  margin: 0 0 0.35rem;
  color: #aab7cc;
  font-size: 0.78rem;
  font-weight: 750;
  letter-spacing: 0.11em;
  text-transform: uppercase;
}
h1, h2, h3 { line-height: 1.2; }
h1 { margin: 0; font-size: clamp(1.8rem, 5vw, 2.6rem); }
h2 { margin: 0 0 1rem; font-size: 1.15rem; }
h3 { margin: 0 0 0.8rem; font-size: 1rem; }
p { max-width: 68ch; }
.status-panel,
.panel,
.evidence {
  border: 1px solid #33415d;
  border-radius: 0.8rem;
  background: #151f34;
}
.status-panel {
  padding: clamp(1.25rem, 4vw, 2rem);
  border-left-width: 0.45rem;
}
.status-panel[data-state="current"] { border-left-color: #47c990; }
.status-panel[data-state="recovering"],
.status-panel[data-state="degraded"],
.status-panel[data-state="stale"],
.status-panel[data-state="loading"] { border-left-color: #f4bd50; }
.status-panel[data-state="partial"],
.status-panel[data-state="unavailable"] { border-left-color: #ff7b72; }
.status-label {
  display: inline-flex;
  align-items: center;
  gap: 0.45rem;
  margin: 0 0 0.8rem;
  font-size: 0.82rem;
  font-weight: 800;
  letter-spacing: 0.06em;
  text-transform: uppercase;
}
.status-label::before { content: "✓"; }
.status-panel[data-state="recovering"] .status-label::before,
.status-panel[data-state="loading"] .status-label::before { content: "↻"; }
.status-panel[data-state="degraded"] .status-label::before,
.status-panel[data-state="stale"] .status-label::before { content: "!"; }
.status-panel[data-state="partial"] .status-label::before,
.status-panel[data-state="unavailable"] .status-label::before { content: "×"; }
.status-panel h2 { margin-bottom: 0.6rem; font-size: clamp(1.35rem, 4vw, 1.75rem); }
.summary { margin-block: 0.5rem; color: #d4deed; }
.freshness { margin-block: 0.75rem 0; color: #aab7cc; font-size: 0.9rem; }
.next-action { margin: 1.2rem 0 0; padding-top: 1rem; border-top: 1px solid #33415d; font-weight: 650; }
.section-heading { margin: 2rem 0 0.8rem; }
.section-heading p { margin: 0.35rem 0 0; color: #aab7cc; }
.grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 1rem;
  margin-top: 1rem;
}
.panel { min-width: 0; padding: 1.25rem; border-top-width: 0.3rem; }
.panel[data-tone="success"] { border-top-color: #47c990; }
.panel[data-tone="warning"] { border-top-color: #f4bd50; }
.panel[data-tone="danger"] { border-top-color: #ff7b72; }
.metric { margin: 0; font-size: 1.35rem; font-weight: 750; }
.metric-detail { margin: 0.35rem 0 0; color: #c5d0e1; }
.dimension-action { margin: 0.8rem 0 0; font-size: 0.9rem; font-weight: 650; }
.dimension-freshness { margin: 0.65rem 0 0; color: #aab7cc; font-size: 0.82rem; }
.state-word { font-weight: 750; }
.state-word::before { content: "● "; }
.state-word[data-tone="success"] { color: #72dda9; }
.state-word[data-tone="warning"] { color: #ffd479; }
.state-word[data-tone="danger"] { color: #ffaaa4; }
.empty-state,
.loading-state,
.notice { border: 1px dashed #53627d; border-radius: 0.6rem; padding: 0.8rem; }
.loading-state[aria-busy="true"]::before { content: "… "; }
.notice[data-tone="success"]::before { content: "✓ "; }
.notice[data-tone="warning"]::before { content: "! "; }
.notice[data-tone="danger"]::before { content: "× "; }
.evidence { margin-top: 1.5rem; overflow: hidden; }
.evidence summary { padding: 1rem 1.25rem; cursor: pointer; font-weight: 750; }
.evidence[open] summary { border-bottom: 1px solid #33415d; }
.evidence__body { padding: 0 1.25rem 1.25rem; }
.technical-evidence {
  max-width: 100%;
  margin: 1rem 0 0;
  padding: 1rem;
  overflow-x: auto;
  border: 1px solid #2b3750;
  border-radius: 0.5rem;
  background: #090e1a;
  color: #dce6f7;
  font: 0.82rem/1.55 ui-monospace, SFMono-Regular, Consolas, monospace;
}
[hidden] { display: none !important; }
:focus-visible { outline: 3px solid #8cc8ff; outline-offset: 3px; }
@media (max-width: 42rem) {
  .shell-header__inner { align-items: flex-start; flex-direction: column; gap: 0.75rem; padding-block: 1rem; }
  .primary-nav { width: 100%; }
  .primary-nav a { width: 100%; text-align: center; }
  .page { padding-block: 1.5rem 3rem; }
  .grid { grid-template-columns: 1fr; }
}
@media (prefers-reduced-motion: reduce) {
  *, *::before, *::after { scroll-behavior: auto !important; transition-duration: 0.01ms !important; }
}
`;

const BROWSER_SCRIPT = `(() => {
  "use strict";
  const byId = (id) => document.getElementById(id);
  const statusPanel = byId("queue-status");
  const cards = byId("health-dimensions");
  const empty = byId("empty-state");
  const evidence = byId("technical-evidence");

  function setText(id, value) { byId(id).textContent = value; }
  function timeText(value) { return value || "No observation available"; }
  function setTime(id, value) {
    const element = byId(id);
    element.textContent = timeText(value);
    if (value) element.setAttribute("datetime", value);
    else element.removeAttribute("datetime");
  }
  function tone(health) {
    if (health === "healthy") return "success";
    if (health === "recovering" || health === "degraded") return "warning";
    return "danger";
  }
  function diagnosticAction(dimension, fallback) {
    return dimension && dimension.diagnostic ? dimension.diagnostic.nextAction : fallback;
  }
  function totalDepth(byState) {
    const values = Object.values(byState);
    return values.every((value) => value !== null)
      ? values.reduce((sum, value) => sum + value, 0)
      : null;
  }
  function card(heading, value, detail, dimension, fallback) {
    const section = document.createElement("section");
    section.className = "panel";
    section.dataset.tone = tone(dimension.health);
    const title = document.createElement("h3");
    title.textContent = heading;
    const metric = document.createElement("p");
    metric.className = "metric state-word";
    metric.dataset.tone = tone(dimension.health);
    metric.textContent = value;
    const description = document.createElement("p");
    description.className = "metric-detail";
    description.textContent = detail;
    const action = document.createElement("p");
    action.className = "dimension-action";
    action.textContent = "Next: " + diagnosticAction(dimension, fallback);
    const freshness = document.createElement("p");
    freshness.className = "dimension-freshness";
    freshness.append("Observed ");
    const time = document.createElement("time");
    time.dateTime = dimension.observedAt;
    time.textContent = dimension.observedAt;
    freshness.append(time);
    section.append(title, metric, description, action, freshness);
    return section;
  }
  function mainCopy(projection) {
    if (projection.phase === "loading") return {
      state: "loading", label: "Loading", heading: "Synchronizing Queue status",
      summary: "The console is reading supported Queue state and establishing acknowledged event progress.",
      next: "Wait for initial synchronization to complete."
    };
    if (projection.phase === "stale") return {
      state: "stale", label: "Stale", heading: "Refreshing Queue evidence",
      summary: "Previously observed dimensions remain visible, but the console will not present them as current until complete resynchronization finishes.",
      next: projection.synchronization.diagnostic
        ? projection.synchronization.diagnostic.nextAction
        : "Keep this console open while it reconnects and resynchronizes."
    };
    if (projection.phase === "unavailable") return {
      state: "unavailable", label: "Unavailable", heading: "Queue is unavailable",
      summary: "This console is running, but the local Queue protocol did not respond.",
      next: projection.synchronization.diagnostic
        ? projection.synchronization.diagnostic.nextAction
        : "Retry, then inspect 'omqueue status' if this persists."
    };
    const status = projection.status;
    const copies = {
      healthy: ["current", "Current", "Queue is ready", "OMQueue is reachable and every reported health dimension is current."],
      recovering: ["recovering", "Recovering", "Queue is recovering", "OMQueue is reachable while Startup recovery reconciles prior Attempts."],
      degraded: ["degraded", "Needs attention", "Queue needs attention", "OMQueue is reachable, but one or more reported dimensions need attention."],
      partial: ["partial", "Partial status", "Some Queue evidence is unavailable", "Known dimensions remain visible; unavailable dimensions are identified independently."]
    };
    const selected = copies[status.overall.health];
    const dimensions = [status.recovery, status.scheduler, status.storage, status.migration,
      status.hostConfiguration.disk, status.durableRecords, status.queueDepth,
      status.deadLetters, status.capacity];
    const problem = dimensions.find((dimension) => dimension.diagnostic);
    return {
      state: selected[0], label: selected[1], heading: selected[2], summary: selected[3],
      next: problem ? problem.diagnostic.nextAction : "No action is needed. Keep this Dashboard open for live updates."
    };
  }
  function render(projection) {
    const copy = mainCopy(projection);
    statusPanel.dataset.state = copy.state;
    setText("status-label", copy.label);
    setText("status-heading", copy.heading);
    setText("status-summary", copy.summary);
    setText("status-next", copy.next);
    setTime("status-observed-at", projection.status
      ? projection.status.overall.observedAt
      : projection.synchronization.observedAt);
    cards.replaceChildren();
    const status = projection.status;
    if (status) {
      const recoveryValue = status.recovery.health === "unavailable"
        ? "Unavailable" : status.recovery.phase === "complete" ? "Complete" : "Reconciling Attempts";
      const recoveryDetail = status.recovery.health === "unavailable"
        ? "Recovery evidence could not be observed."
        : status.recovery.retryAfterMs === null
          ? "No recovery wait is active."
          : "Retry after " + status.recovery.retryAfterMs + " ms.";
      cards.append(card("Recovery", recoveryValue, recoveryDetail,
        status.recovery, "No recovery action is needed."));
      const depth = totalDepth(status.queueDepth.byState);
      const activeValues = [status.queueDepth.byState.queued, status.queueDepth.byState.running,
        status.queueDepth.byState.retry_wait, status.queueDepth.byState.cancel_requested];
      const activeDepth = activeValues.every((value) => value !== null)
        ? activeValues.reduce((sum, value) => sum + value, 0)
        : null;
      cards.append(card("Work waiting or running", activeDepth === null ? "Unavailable" : activeDepth + " active or waiting",
        status.queueDepth.health === "unavailable" ? "Queue depth could not be observed." :
          status.queueDepth.byState.queued + " queued · " + status.queueDepth.byState.running + " running · " + status.queueDepth.byState.retry_wait + " waiting to Retry",
        status.queueDepth, activeDepth === 0 ? "No active work needs review." : "Inspect current Job state with 'omqueue job list'."));
      const deadLetterDetail = status.deadLetters.count === null
        ? "Dead Letter evidence could not be observed."
        : status.deadLetters.count === 0
          ? "No failed Jobs require an explicit recovery decision."
          : "Failed Jobs have no automatic progress remaining.";
      const deadLetterAction = status.deadLetters.count === null
        ? "Inspect the technical evidence for the exact recovery action."
        : status.deadLetters.count === 0
          ? "No recovery decision is needed."
          : "Run 'omqueue job list --state failed' to choose a recovery decision.";
      cards.append(card("Dead Letters", status.deadLetters.count === null ? "Unavailable" : String(status.deadLetters.count),
        deadLetterDetail, status.deadLetters, deadLetterAction));
      const capacity = status.capacity.used === null || status.capacity.available === null
        ? "Unavailable" : status.capacity.used + " used · " + status.capacity.available + " available";
      cards.append(card("Execution capacity", capacity,
        status.capacity.configured + " execution slots configured; active Attempts and Execution holds consume them.",
        status.capacity, "No capacity action is needed."));
      const depthValues = Object.values(status.queueDepth.byState);
      empty.hidden = !(depthValues.every((value) => value !== null) && totalDepth(status.queueDepth.byState) === 0);
    } else {
      empty.hidden = true;
      const notice = document.createElement("p");
      notice.className = projection.phase === "loading" ? "loading-state" : "notice";
      notice.dataset.tone = projection.phase === "loading" ? "warning" : "danger";
      if (projection.phase === "loading") notice.setAttribute("aria-busy", "true");
      notice.textContent = projection.phase === "loading"
        ? "Waiting for the first complete supported-state synchronization."
        : "No current Queue dimensions are available. Exact diagnostics remain below.";
      cards.append(notice);
    }
    evidence.textContent = JSON.stringify(projection, null, 2);
  }
  const events = new EventSource("events");
  events.addEventListener("dashboard", (event) => {
    try { render(JSON.parse(event.data)); }
    catch { setText("status-next", "Reload this Dashboard; live evidence could not be decoded."); }
  });
  events.onerror = () => {
    statusPanel.dataset.state = "stale";
    setText("status-label", "Stale");
    setText("status-heading", "Live connection interrupted");
    setText("status-summary", "Displayed dimensions are no longer presented as current while the browser reconnects.");
    setText("status-next", "Keep this page open for bounded automatic reconnection, or reload if it persists.");
    try {
      const previous = JSON.parse(evidence.textContent);
      previous.phase = "stale";
      previous.browserTransport = {
        state: "reconnecting",
        observedAt: new Date().toISOString(),
        nextAction: "Keep this page open for bounded automatic reconnection, or reload if it persists."
      };
      evidence.textContent = JSON.stringify(previous, null, 2);
    } catch {}
  };
})();
`;

interface WebAuthority {
  bootstrap: string | undefined;
  session: string | undefined;
}

export interface LocalWebConsoleReady {
  readonly url: string;
}

export interface LocalWebConsoleOptions {
  readonly env: NodeJS.ProcessEnv;
  readonly onReady?: (ready: LocalWebConsoleReady) => void;
  readonly stopSignal?: AbortSignal;
}

type ProjectionPhase = "loading" | "current" | "stale" | "unavailable";
type SynchronizationReason =
  | "initial"
  | "event"
  | "status_refresh"
  | "disconnect"
  | "cursor_expired"
  | "cursor_discontinuity"
  | "source_changed";

interface DashboardProjection {
  readonly phase: ProjectionPhase;
  readonly status: QueueStatus | null;
  readonly synchronization: {
    readonly reason: SynchronizationReason;
    readonly observedAt: string;
    readonly startedAt: string;
    readonly completedAt?: string;
    readonly confirmedCursor?: string;
    readonly pendingCursor?: string;
    readonly sourceOwnerId?: string;
    readonly replayedThroughSequence?: number;
    readonly catchUpLimit?: number;
    readonly catchUpPages?: number;
    readonly availableFromSequence?: number;
    readonly availableThroughSequence?: number;
    readonly resynchronizedFor?: SynchronizationReason;
    readonly resynchronizationStartedAt?: string;
    readonly resynchronizationCompletedAt?: string;
    readonly previousSourceOwnerId?: string;
    readonly diagnostic?: QueueDiagnostic;
    readonly discontinuity?: QueueDiagnostic;
  };
}

type ProjectionSubscriber = (projection: DashboardProjection) => Promise<void>;

function capability(): string {
  return randomBytes(CAPABILITY_BYTES).toString("base64url");
}

function sameSecret(actual: string, expected: string): boolean {
  const actualBytes = Buffer.from(actual, "utf8");
  const expectedBytes = Buffer.from(expected, "utf8");
  return (
    actualBytes.length === expectedBytes.length &&
    timingSafeEqual(actualBytes, expectedBytes)
  );
}

function hasSessionCookie(
  header: string | undefined,
  expected: string,
): boolean {
  if (header === undefined) return false;
  const values = header
    .split(";")
    .map((entry) => entry.trim())
    .filter((entry) => entry.startsWith(`${SESSION_COOKIE}=`))
    .map((entry) => entry.slice(SESSION_COOKIE.length + 1));
  return values.length === 1 && sameSecret(values[0] as string, expected);
}

function securityHeaders(): Readonly<Record<string, string>> {
  return {
    "Cache-Control": "no-store",
    "Content-Security-Policy": CONTENT_SECURITY_POLICY,
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Permissions-Policy":
      "camera=(), display-capture=(), geolocation=(), microphone=(), payment=(), usb=()",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
  };
}

function send(
  request: IncomingMessage,
  response: ServerResponse,
  statusCode: number,
  body: string,
  contentType: string,
  headers: Readonly<Record<string, string>> = {},
): void {
  const bytes = Buffer.from(body, "utf8");
  response.writeHead(statusCode, {
    ...securityHeaders(),
    ...headers,
    "Content-Length": String(bytes.length),
    "Content-Type": contentType,
  });
  response.end(request.method === "HEAD" ? undefined : bytes);
}

function sendEmpty(
  response: ServerResponse,
  statusCode: number,
  headers: Readonly<Record<string, string>> = {},
): void {
  response.writeHead(statusCode, {
    ...securityHeaders(),
    ...headers,
    "Content-Length": "0",
  });
  response.end();
}

function genericUnavailableDiagnostic(): QueueDiagnostic {
  return {
    code: "OMQUEUE_INTERNAL_ERROR",
    message: "OMQueue status is unavailable.",
    evidence: {},
    nextAction:
      "Retry this page, then inspect 'omqueue status' if it persists.",
  };
}

function asDiagnostic(error: unknown): QueueDiagnostic {
  return isQueueDiagnosticError(error)
    ? error.diagnostic
    : genericUnavailableDiagnostic();
}

function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const aborted = (): void => {
      clearTimeout(timer);
      resolve();
    };
    const elapsed = (): void => {
      signal.removeEventListener("abort", aborted);
      resolve();
    };
    const timer = setTimeout(elapsed, milliseconds);
    timer.unref();
    signal.addEventListener("abort", aborted, { once: true });
  });
}

class DashboardObserver {
  readonly #env: NodeJS.ProcessEnv;
  readonly #abortController = new AbortController();
  readonly #subscribers = new Set<ProjectionSubscriber>();
  #resumeForSubscriber: (() => void) | undefined;
  #watch: QueueEventWatchConnection | undefined;
  #running: Promise<void> | undefined;
  #projection: DashboardProjection;

  constructor(env: NodeJS.ProcessEnv) {
    this.#env = env;
    const observedAt = new Date().toISOString();
    this.#projection = {
      phase: "loading",
      status: null,
      synchronization: {
        reason: "initial",
        observedAt,
        startedAt: observedAt,
      },
    };
  }

  subscribe(subscriber: ProjectionSubscriber): () => void {
    let delivery = Promise.resolve();
    const serializedSubscriber: ProjectionSubscriber = (projection) => {
      delivery = delivery.then(() => subscriber(projection));
      return delivery;
    };
    this.#subscribers.add(serializedSubscriber);
    this.#resumeForSubscriber?.();
    this.#resumeForSubscriber = undefined;
    void serializedSubscriber(this.#projection).catch(() => {
      this.#subscribers.delete(serializedSubscriber);
    });
    this.#running ??= this.#run();
    return () => this.#subscribers.delete(serializedSubscriber);
  }

  async stop(): Promise<void> {
    this.#abortController.abort();
    this.#resumeForSubscriber?.();
    this.#resumeForSubscriber = undefined;
    await this.#watch?.close().catch(() => undefined);
    await this.#running?.catch(() => undefined);
  }

  async #waitForSubscriber(): Promise<boolean> {
    if (this.#subscribers.size > 0) return true;
    if (this.#abortController.signal.aborted) return false;
    await new Promise<void>((resolve) => {
      this.#resumeForSubscriber = resolve;
      if (this.#subscribers.size > 0 || this.#abortController.signal.aborted) {
        this.#resumeForSubscriber = undefined;
        resolve();
      }
    });
    return !this.#abortController.signal.aborted;
  }

  async #publish(projection: DashboardProjection): Promise<void> {
    while (await this.#waitForSubscriber()) {
      this.#projection = projection;
      const subscribers = [...this.#subscribers];
      const results = await Promise.allSettled(
        subscribers.map((subscriber) => subscriber(projection)),
      );
      let accepted = false;
      results.forEach((result, index) => {
        if (result.status === "rejected") {
          this.#subscribers.delete(subscribers[index] as ProjectionSubscriber);
        } else {
          accepted = true;
        }
      });
      if (accepted) return;
    }
  }

  async #run(): Promise<void> {
    const signal = this.#abortController.signal;
    let cursor: string | undefined;
    let cursorKind: "catch_up" | "watch" | undefined;
    let status: QueueStatus | null = null;
    let sourceOwnerId: string | undefined;
    let reason: SynchronizationReason = "initial";
    let startedAt = this.#projection.synchronization.startedAt;
    let replayedThroughSequence: number | undefined;
    let discontinuity: QueueDiagnostic | undefined;
    let catchUpPages = 0;
    let availableFromSequence: number | undefined;
    let availableThroughSequence: number | undefined;
    let resynchronizedFor: SynchronizationReason | undefined;
    let resynchronizationStartedAt: string | undefined;
    let resynchronizationCompletedAt: string | undefined;
    let previousSourceOwnerId: string | undefined;

    const synchronizationBounds = (): Readonly<Record<string, unknown>> => ({
      catchUpLimit: 200,
      catchUpPages,
      ...(availableFromSequence === undefined ? {} : { availableFromSequence }),
      ...(availableThroughSequence === undefined
        ? {}
        : { availableThroughSequence }),
      ...(resynchronizedFor === undefined ? {} : { resynchronizedFor }),
      ...(resynchronizationStartedAt === undefined
        ? {}
        : { resynchronizationStartedAt }),
      ...(resynchronizationCompletedAt === undefined
        ? {}
        : { resynchronizationCompletedAt }),
      ...(previousSourceOwnerId === undefined ? {} : { previousSourceOwnerId }),
      ...(discontinuity === undefined ? {} : { discontinuity }),
    });

    while (!signal.aborted) {
      try {
        if (cursorKind !== "watch") {
          let hasMore: boolean;
          catchUpPages = 0;
          do {
            const page = await requestQueueEventCatchUp(this.#env, 200, cursor);
            catchUpPages += 1;
            availableFromSequence = page.availableFromSequence;
            availableThroughSequence = page.availableThroughSequence;
            cursor = page.nextCursor;
            cursorKind = "catch_up";
            hasMore = page.hasMore;
            const lastEvent = page.events.at(-1);
            if (lastEvent !== undefined) {
              replayedThroughSequence = lastEvent.sequence;
            }
          } while (hasMore && !signal.aborted);
          if (signal.aborted) break;
          this.#watch = await openQueueEventWatch(this.#env, cursor);
        } else {
          this.#watch = await openQueueEventWatch(this.#env, cursor);
          for (;;) {
            const replayFrame = await this.#watch.nextFrame();
            if (replayFrame.type === "heartbeat") {
              cursor = replayFrame.confirmedCursor;
              cursorKind = "watch";
              break;
            }
            replayedThroughSequence = replayFrame.event.sequence;
            await this.#publish({
              phase: "stale",
              status,
              synchronization: {
                reason,
                observedAt: new Date().toISOString(),
                startedAt,
                ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
                pendingCursor: replayFrame.cursor,
                ...(sourceOwnerId === undefined ? {} : { sourceOwnerId }),
                replayedThroughSequence,
                ...synchronizationBounds(),
              },
            });
            const replayStatus = await requestQueueStatus(this.#env);
            await this.#publish({
              phase: "stale",
              status: replayStatus,
              synchronization: {
                reason,
                observedAt: new Date().toISOString(),
                startedAt,
                ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
                pendingCursor: replayFrame.cursor,
                sourceOwnerId: replayStatus.daemon.ownerId,
                replayedThroughSequence,
                ...synchronizationBounds(),
              },
            });
            await this.#watch.acknowledge(replayFrame.cursor);
            cursor = replayFrame.cursor;
            cursorKind = "watch";
            status = replayStatus;
          }
        }

        const refreshed = await requestQueueStatus(this.#env);
        if (
          sourceOwnerId !== undefined &&
          refreshed.daemon.ownerId !== sourceOwnerId
        ) {
          reason = "source_changed";
          previousSourceOwnerId = sourceOwnerId;
          startedAt = new Date().toISOString();
        }
        status = refreshed;
        sourceOwnerId = refreshed.daemon.ownerId;
        const synchronizedAt = new Date().toISOString();
        resynchronizedFor = reason;
        resynchronizationStartedAt = startedAt;
        resynchronizationCompletedAt = synchronizedAt;
        await this.#publish({
          phase: "current",
          status,
          synchronization: {
            reason,
            observedAt: synchronizedAt,
            startedAt,
            completedAt: synchronizedAt,
            confirmedCursor: cursor,
            sourceOwnerId,
            ...(replayedThroughSequence === undefined
              ? {}
              : { replayedThroughSequence }),
            ...synchronizationBounds(),
          },
        });
        reason = "event";
        startedAt = synchronizedAt;

        while (!signal.aborted) {
          const frame = await this.#watch.nextFrame();
          if (frame.type === "heartbeat") {
            cursor = frame.confirmedCursor;
            cursorKind = "watch";
            const refreshStartedAt = new Date().toISOString();
            status = await requestQueueStatus(this.#env);
            sourceOwnerId = status.daemon.ownerId;
            const refreshCompletedAt = new Date().toISOString();
            await this.#publish({
              phase: "current",
              status,
              synchronization: {
                reason: "status_refresh",
                observedAt: refreshCompletedAt,
                startedAt: refreshStartedAt,
                completedAt: refreshCompletedAt,
                confirmedCursor: cursor,
                sourceOwnerId,
                ...(replayedThroughSequence === undefined
                  ? {}
                  : { replayedThroughSequence }),
                ...synchronizationBounds(),
              },
            });
            continue;
          }

          const eventStartedAt = new Date().toISOString();
          await this.#publish({
            phase: "stale",
            status,
            synchronization: {
              reason: "event",
              observedAt: eventStartedAt,
              startedAt: eventStartedAt,
              ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
              sourceOwnerId,
              replayedThroughSequence: frame.event.sequence,
              ...synchronizationBounds(),
            },
          });
          const eventStatus = await requestQueueStatus(this.#env);
          await this.#publish({
            phase: "stale",
            status: eventStatus,
            synchronization: {
              reason: "event",
              observedAt: new Date().toISOString(),
              startedAt: eventStartedAt,
              ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
              pendingCursor: frame.cursor,
              sourceOwnerId: eventStatus.daemon.ownerId,
              replayedThroughSequence: frame.event.sequence,
              ...synchronizationBounds(),
            },
          });
          await this.#watch.acknowledge(frame.cursor);
          cursor = frame.cursor;
          cursorKind = "watch";
          status = eventStatus;
          sourceOwnerId = eventStatus.daemon.ownerId;
          const completedAt = new Date().toISOString();
          await this.#publish({
            phase: "current",
            status,
            synchronization: {
              reason: "event",
              observedAt: completedAt,
              startedAt: eventStartedAt,
              completedAt,
              confirmedCursor: cursor,
              sourceOwnerId,
              replayedThroughSequence: frame.event.sequence,
              ...synchronizationBounds(),
            },
          });
        }
      } catch (error) {
        if (signal.aborted) break;
        const diagnostic = asDiagnostic(error);
        const observedAt = new Date().toISOString();
        if (
          diagnostic.code === "EVENT_CURSOR_EXPIRED" ||
          diagnostic.code === "PROTOCOL_CURSOR_STALE" ||
          diagnostic.code === "PROTOCOL_CURSOR_INVALID"
        ) {
          cursor = undefined;
          cursorKind = undefined;
          reason =
            diagnostic.code === "EVENT_CURSOR_EXPIRED"
              ? "cursor_expired"
              : "cursor_discontinuity";
          discontinuity = diagnostic;
        } else {
          reason = "disconnect";
        }
        startedAt = observedAt;
        await this.#publish({
          phase: status === null ? "unavailable" : "stale",
          status,
          synchronization: {
            reason,
            observedAt,
            startedAt,
            ...(cursor === undefined ? {} : { confirmedCursor: cursor }),
            ...(sourceOwnerId === undefined ? {} : { sourceOwnerId }),
            ...(replayedThroughSequence === undefined
              ? {}
              : { replayedThroughSequence }),
            diagnostic,
            ...synchronizationBounds(),
          },
        });
      } finally {
        await this.#watch?.close().catch(() => undefined);
        this.#watch = undefined;
      }
      await delay(WATCH_RECONNECT_MS, signal);
    }
  }
}

function pageDocument(basePath: string): string {
  return `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Dashboard — OMQueue</title>
    <link rel="stylesheet" href="${basePath}/style.css">
    <script src="${basePath}/app.js" defer></script>
  </head>
  <body>
    <header class="shell-header">
      <div class="shell-header__inner">
        <p class="brand">OMQueue <span>Operator console</span></p>
        <nav class="primary-nav" aria-label="Primary navigation">
          <a href="${basePath}/" aria-current="page">Dashboard</a>
        </nav>
      </div>
    </header>
    <main class="page" id="main-content">
      <header class="page-heading">
        <p class="eyebrow">Dashboard</p>
        <h1>Queue overview</h1>
      </header>
      <section id="queue-status" class="status-panel" data-state="loading" aria-labelledby="status-heading" aria-live="polite">
        <p id="status-label" class="status-label">Loading</p>
        <h2 id="status-heading">Synchronizing Queue status</h2>
        <p id="status-summary" class="summary">The console is reading supported Queue state and establishing acknowledged event progress.</p>
        <p class="freshness">Observed <time id="status-observed-at">No observation available</time></p>
        <p class="next-action"><strong>Next:</strong> <span id="status-next">Wait for initial synchronization to complete.</span></p>
      </section>
      <header class="section-heading">
        <h2>What needs attention</h2>
        <p>Recovery, work depth, Dead Letters, and execution capacity stay independent when one observation fails.</p>
      </header>
      <div id="health-dimensions" class="grid" aria-label="Current Queue health dimensions">
        <p class="loading-state" aria-busy="true">Waiting for the first complete supported-state synchronization.</p>
      </div>
      <p id="empty-state" class="empty-state" hidden><strong>No Jobs recorded yet.</strong> Queue status is current; there is nothing to review.</p>
      <details class="evidence">
        <summary>Technical evidence, freshness, and resynchronization</summary>
        <div class="evidence__body">
          <p>Complete Queue identities, exact timestamps, diagnostic codes, event cursor evidence, and next actions are preserved below for inspection and copying.</p>
          <pre id="technical-evidence" class="technical-evidence" tabindex="0" aria-label="Complete Queue Dashboard evidence"><code>{
  "phase": "loading",
  "status": null
}</code></pre>
        </div>
      </details>
    </main>
  </body>
</html>
`;
}

function requestTarget(
  request: IncomingMessage,
  origin: string,
): URL | undefined {
  const target = request.url;
  if (
    target === undefined ||
    !target.startsWith("/") ||
    target.startsWith("//")
  ) {
    return undefined;
  }
  try {
    const parsed = new URL(target, origin);
    return parsed.origin === origin ? parsed : undefined;
  } catch {
    return undefined;
  }
}

function requestBoundaryAccepted(
  request: IncomingMessage,
  expectedHost: string,
  origin: string,
): boolean {
  if (request.headers.host !== expectedHost) return false;
  const requestOrigin = request.headers.origin;
  if (requestOrigin !== undefined && requestOrigin !== origin) return false;
  const fetchSite = request.headers["sec-fetch-site"];
  return (
    fetchSite === undefined ||
    fetchSite === "none" ||
    fetchSite === "same-origin"
  );
}

function writeWithBackpressure(
  response: ServerResponse,
  content: string,
): Promise<void> {
  if (response.write(content)) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    const cleanup = (): void => {
      response.off("drain", drained);
      response.off("close", closed);
      response.off("error", failed);
    };
    const drained = (): void => {
      cleanup();
      resolve();
    };
    const closed = (): void => {
      cleanup();
      reject(new Error("Dashboard event stream closed during backpressure."));
    };
    const failed = (error: Error): void => {
      cleanup();
      reject(error);
    };
    response.once("drain", drained);
    response.once("close", closed);
    response.once("error", failed);
  });
}

function createRequestHandler(
  expectedHost: string,
  origin: string,
  basePath: string,
  authority: WebAuthority,
  observer: DashboardObserver,
): (request: IncomingMessage, response: ServerResponse) => Promise<void> {
  const rootPath = `${basePath}/`;
  const bootstrapPrefix = `${basePath}/bootstrap/`;
  const stylesheetPath = `${basePath}/style.css`;
  const scriptPath = `${basePath}/app.js`;
  const eventPath = `${basePath}/events`;

  return async (request, response) => {
    if (!requestBoundaryAccepted(request, expectedHost, origin)) {
      send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
      return;
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      send(
        request,
        response,
        405,
        "Method not allowed.\n",
        "text/plain; charset=utf-8",
        { Allow: "GET, HEAD" },
      );
      return;
    }

    const target = requestTarget(request, origin);
    if (target === undefined) {
      send(
        request,
        response,
        400,
        "Bad request.\n",
        "text/plain; charset=utf-8",
      );
      return;
    }

    const sessionAuthorized =
      authority.session !== undefined &&
      hasSessionCookie(request.headers.cookie, authority.session);

    if (!sessionAuthorized) {
      const suppliedBootstrap = target.pathname.startsWith(bootstrapPrefix)
        ? target.pathname.slice(bootstrapPrefix.length)
        : undefined;
      const bootstrapMatches =
        request.method === "GET" &&
        target.search === "" &&
        suppliedBootstrap !== undefined &&
        authority.bootstrap !== undefined &&
        sameSecret(suppliedBootstrap, authority.bootstrap);
      if (authority.session === undefined && bootstrapMatches) {
        authority.session = capability();
        authority.bootstrap = undefined;
        sendEmpty(response, 303, {
          Location: rootPath,
          "Set-Cookie": `${SESSION_COOKIE}=${authority.session}; HttpOnly; SameSite=Strict; Path=${rootPath}`,
        });
        return;
      }
      send(request, response, 403, "Forbidden.\n", "text/plain; charset=utf-8");
      return;
    }

    if (target.search !== "") {
      send(request, response, 404, "Not found.\n", "text/plain; charset=utf-8");
      return;
    }
    if (target.pathname.startsWith(bootstrapPrefix)) {
      sendEmpty(response, 303, { Location: rootPath });
      return;
    }
    if (target.pathname === stylesheetPath) {
      send(request, response, 200, STYLESHEET, "text/css; charset=utf-8");
      return;
    }
    if (target.pathname === scriptPath) {
      send(
        request,
        response,
        200,
        BROWSER_SCRIPT,
        "text/javascript; charset=utf-8",
      );
      return;
    }
    if (target.pathname === eventPath) {
      if (request.method === "HEAD") {
        send(request, response, 200, "", "text/event-stream; charset=utf-8");
        return;
      }
      response.writeHead(200, {
        ...securityHeaders(),
        Connection: "keep-alive",
        "Content-Type": "text/event-stream; charset=utf-8",
      });
      await writeWithBackpressure(response, "retry: 500\n\n");
      const unsubscribe = observer.subscribe(async (projection) => {
        await writeWithBackpressure(
          response,
          `event: dashboard\ndata: ${JSON.stringify(projection)}\n\n`,
        );
      });
      response.once("close", unsubscribe);
      return;
    }
    if (target.pathname !== rootPath) {
      send(request, response, 404, "Not found.\n", "text/plain; charset=utf-8");
      return;
    }

    send(
      request,
      response,
      200,
      pageDocument(basePath),
      "text/html; charset=utf-8",
    );
  };
}

async function listen(server: Server): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const fail = (error: Error): void => {
      server.off("listening", ready);
      reject(error);
    };
    const ready = (): void => {
      server.off("error", fail);
      resolve();
    };
    server.once("error", fail);
    server.once("listening", ready);
    server.listen({ host: LOOPBACK_HOST, port: 0, exclusive: true });
  });
}

async function waitForTermination(
  server: Server,
  stopSignal?: AbortSignal,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const cleanUp = (): void => {
      process.off("SIGINT", stop);
      process.off("SIGTERM", stop);
      stopSignal?.removeEventListener("abort", stop);
      server.off("error", fail);
    };
    const stop = (): void => {
      cleanUp();
      resolve();
    };
    const fail = (error: Error): void => {
      cleanUp();
      reject(error);
    };
    process.once("SIGINT", stop);
    process.once("SIGTERM", stop);
    stopSignal?.addEventListener("abort", stop, { once: true });
    server.once("error", fail);
    if (stopSignal?.aborted) stop();
  });
}

async function closeServer(server: Server): Promise<void> {
  server.closeAllConnections();
  if (!server.listening) return;
  await new Promise<void>((resolve, reject) => {
    server.close((error) => (error === undefined ? resolve() : reject(error)));
  });
}

function listenDiagnostic(error: unknown): QueueDiagnosticError {
  const errorCode =
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    typeof error.code === "string"
      ? error.code
      : "UNKNOWN";
  return new QueueDiagnosticError(
    {
      code: "WEB_CONSOLE_LISTEN_FAILED",
      message: "OMQueue web console could not open its loopback listener.",
      evidence: { host: LOOPBACK_HOST, errorCode },
      nextAction:
        "Verify local networking is available, then retry 'omqueue web'.",
    },
    error instanceof Error ? { cause: error } : undefined,
  );
}

export async function runLocalWebConsole(
  options: LocalWebConsoleOptions,
): Promise<void> {
  const consoleId = randomBytes(CONSOLE_ID_BYTES).toString("base64url");
  const basePath = `/${consoleId}`;
  const authority: WebAuthority = {
    bootstrap: capability(),
    session: undefined,
  };
  const observer = new DashboardObserver(options.env);
  let server: Server | undefined;
  try {
    server = createServer({ maxHeaderSize: 16 * 1024 });
    server.maxHeadersCount = 32;
    server.headersTimeout = 5_000;
    server.requestTimeout = 10_000;
    server.keepAliveTimeout = 1_000;
    await listen(server);
    const address = server.address() as AddressInfo;
    const expectedHost = `${LOOPBACK_HOST}:${address.port}`;
    const origin = `http://${expectedHost}`;
    const handleRequest = createRequestHandler(
      expectedHost,
      origin,
      basePath,
      authority,
      observer,
    );
    server.on("request", (request, response) => {
      void handleRequest(request, response).catch(() => {
        if (response.headersSent) {
          response.destroy();
          return;
        }
        send(
          request,
          response,
          500,
          "Internal error.\n",
          "text/plain; charset=utf-8",
        );
      });
    });
    const bootstrap = authority.bootstrap as string;
    options.onReady?.({ url: `${origin}${basePath}/bootstrap/${bootstrap}` });
    await waitForTermination(server, options.stopSignal);
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    throw listenDiagnostic(error);
  } finally {
    authority.bootstrap = undefined;
    authority.session = undefined;
    if (server !== undefined) await closeServer(server);
    await observer.stop();
  }
}
