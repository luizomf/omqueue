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
import { requestQueueStatus, type QueueStatus } from "./protocol.js";

const LOOPBACK_HOST = "127.0.0.1";
const SESSION_COOKIE = "omqueue_session";
const CAPABILITY_BYTES = 32;
const CONSOLE_ID_BYTES = 16;

const CONTENT_SECURITY_POLICY = [
  "default-src 'none'",
  "base-uri 'none'",
  "connect-src 'none'",
  "font-src 'none'",
  "form-action 'none'",
  "frame-ancestors 'none'",
  "img-src 'none'",
  "media-src 'none'",
  "object-src 'none'",
  "script-src 'none'",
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
.shell-header {
  border-bottom: 1px solid #2b3750;
  background: #10182a;
}
.shell-header__inner,
.page {
  width: min(72rem, calc(100% - 2rem));
  margin-inline: auto;
}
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
h1, h2 { line-height: 1.2; }
h1 { margin: 0; font-size: clamp(1.8rem, 5vw, 2.6rem); }
h2 { margin: 0 0 1rem; font-size: 1.15rem; }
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
.status-panel[data-state="stale"] { border-left-color: #f4bd50; }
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
.status-panel[data-state="recovering"] .status-label::before { content: "↻"; }
.status-panel[data-state="degraded"] .status-label::before,
.status-panel[data-state="stale"] .status-label::before { content: "!"; }
.status-panel[data-state="partial"] .status-label::before,
.status-panel[data-state="unavailable"] .status-label::before { content: "×"; }
.status-panel h2 { margin-bottom: 0.6rem; font-size: clamp(1.35rem, 4vw, 1.75rem); }
.summary { margin-block: 0.5rem; color: #d4deed; }
.freshness { margin-block: 0.75rem 0; color: #aab7cc; font-size: 0.9rem; }
.next-action {
  margin: 1.2rem 0 0;
  padding-top: 1rem;
  border-top: 1px solid #33415d;
  font-weight: 650;
}
.grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 1rem;
  margin-top: 1.5rem;
}
.panel { min-width: 0; padding: 1.25rem; }
.metric { margin: 0; font-size: 1.35rem; font-weight: 750; }
.metric-detail { margin: 0.35rem 0 0; color: #aab7cc; }
.state-word { font-weight: 750; }
.state-word::before { content: "● "; }
.state-word[data-tone="success"] { color: #72dda9; }
.state-word[data-tone="warning"] { color: #ffd479; }
.state-word[data-tone="danger"] { color: #ffaaa4; }
.empty-state,
.loading-state,
.notice {
  border: 1px dashed #53627d;
  border-radius: 0.6rem;
  padding: 0.8rem;
}
.loading-state[aria-busy="true"]::before { content: "… "; }
.notice[data-tone="success"]::before { content: "✓ "; }
.notice[data-tone="warning"]::before { content: "! "; }
.notice[data-tone="danger"]::before { content: "× "; }
.evidence { margin-top: 1.5rem; overflow: hidden; }
.evidence summary {
  padding: 1rem 1.25rem;
  cursor: pointer;
  font-weight: 750;
}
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

function escapeHtml(value: string): string {
  return value.replace(/[&<>"']/gu, (character) => {
    if (character === "&") return "&amp;";
    if (character === "<") return "&lt;";
    if (character === ">") return "&gt;";
    if (character === '"') return "&quot;";
    return "&#39;";
  });
}

type ConsoleState =
  "current" | "recovering" | "degraded" | "partial" | "unavailable";

type ConsoleTone = "success" | "warning" | "danger";

interface StatusPresentation {
  readonly state: ConsoleState;
  readonly label: string;
  readonly heading: string;
  readonly summary: string;
  readonly observedAt: string;
  readonly nextAction: string;
  readonly evidence: unknown;
  readonly cards: readonly {
    readonly heading: string;
    readonly value: string;
    readonly detail: string;
    readonly tone: ConsoleTone;
  }[];
  readonly empty: boolean;
}

function statusTone(health: string): ConsoleTone {
  if (health === "healthy") return "success";
  if (health === "recovering" || health === "degraded") return "warning";
  return "danger";
}

function firstStatusNextAction(status: QueueStatus): string | undefined {
  return [
    status.recovery,
    status.scheduler,
    status.storage,
    status.migration,
    status.hostConfiguration.disk,
    status.durableRecords,
    status.queueDepth,
    status.deadLetters,
    status.capacity,
  ].find((dimension) => dimension.diagnostic !== null)?.diagnostic?.nextAction;
}

function reachablePresentation(status: QueueStatus): StatusPresentation {
  const copy = {
    healthy: {
      state: "current",
      label: "Current",
      heading: "Queue is ready",
      summary: "OMQueue is reachable and its reported systems are healthy.",
      nextAction:
        "No action is needed. Refresh this Dashboard when you want updated status.",
    },
    recovering: {
      state: "recovering",
      label: "Recovering",
      heading: "Queue is recovering",
      summary:
        "OMQueue is reachable, but Startup recovery is still reconciling prior Attempts.",
      nextAction:
        firstStatusNextAction(status) ?? "Wait, then refresh this Dashboard.",
    },
    degraded: {
      state: "degraded",
      label: "Needs attention",
      heading: "Queue needs attention",
      summary:
        "OMQueue is reachable, but at least one reported system is degraded.",
      nextAction:
        firstStatusNextAction(status) ??
        "Inspect the technical evidence, then refresh this Dashboard.",
    },
    partial: {
      state: "partial",
      label: "Partial status",
      heading: "Some Queue status is unavailable",
      summary:
        "OMQueue is reachable, but it could not report every status dimension.",
      nextAction:
        firstStatusNextAction(status) ??
        "Inspect the technical evidence, then refresh this Dashboard.",
    },
  } as const;
  const presentation = copy[status.overall.health];
  const depthValues = Object.values(status.queueDepth.byState);
  const totalJobs = depthValues.every((value) => value !== null)
    ? depthValues.reduce<number>((total, value) => total + (value ?? 0), 0)
    : null;
  const capacity =
    status.capacity.used === null || status.capacity.available === null
      ? "Unavailable"
      : `${status.capacity.used} used · ${status.capacity.available} available`;
  return {
    ...presentation,
    observedAt: status.overall.observedAt,
    evidence: status,
    cards: [
      {
        heading: "Queue connection",
        value: status.queue.state === "ready" ? "Reachable" : "Recovering",
        detail:
          status.queue.state === "ready"
            ? "Production Queue protocol responded."
            : "Read-only status remains available.",
        tone: statusTone(status.recovery.health),
      },
      {
        heading: "Scheduler",
        value: status.scheduler.health,
        detail:
          status.scheduler.heartbeatAt === null
            ? "No current heartbeat is available."
            : `Heartbeat ${status.scheduler.heartbeatAt}`,
        tone: statusTone(status.scheduler.health),
      },
      {
        heading: "Capacity",
        value: capacity,
        detail: `${status.capacity.configured} configured execution slots.`,
        tone: statusTone(status.capacity.health),
      },
    ],
    empty: totalJobs === 0,
  };
}

function unavailablePresentation(
  diagnostic: QueueDiagnostic,
): StatusPresentation {
  return {
    state: "unavailable",
    label: "Unavailable",
    heading: "Queue is unavailable",
    summary:
      "This console is running, but the local Queue protocol did not respond.",
    observedAt: new Date().toISOString(),
    nextAction: diagnostic.nextAction,
    evidence: diagnostic,
    cards: [
      {
        heading: "Queue connection",
        value: "Unavailable",
        detail: "No current Queue status was received.",
        tone: "danger",
      },
    ],
    empty: false,
  };
}

function pageDocument(
  basePath: string,
  presentation: StatusPresentation,
): string {
  const cards = presentation.cards
    .map(
      (card) => `        <section class="panel">
          <h2>${escapeHtml(card.heading)}</h2>
          <p class="metric state-word" data-tone="${card.tone}">${escapeHtml(card.value)}</p>
          <p class="metric-detail">${escapeHtml(card.detail)}</p>
        </section>`,
    )
    .join("\n");
  const evidence = escapeHtml(JSON.stringify(presentation.evidence, null, 2));
  return `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Dashboard — OMQueue</title>
    <link rel="stylesheet" href="${basePath}/style.css">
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
      <section class="status-panel" data-state="${presentation.state}" aria-labelledby="queue-status-heading">
        <p class="status-label">${escapeHtml(presentation.label)}</p>
        <h2 id="queue-status-heading">${escapeHtml(presentation.heading)}</h2>
        <p class="summary">${escapeHtml(presentation.summary)}</p>
        <p class="freshness">Observed <time datetime="${escapeHtml(presentation.observedAt)}">${escapeHtml(presentation.observedAt)}</time></p>
        <p class="next-action"><strong>Next:</strong> ${escapeHtml(presentation.nextAction)}</p>
      </section>
      <div class="grid" aria-label="Current Queue systems">
${cards}
      </div>
${presentation.empty ? '      <p class="empty-state"><strong>No Jobs recorded yet.</strong> Queue status is current; there is nothing to review.</p>\n' : ""}      <details class="evidence">
        <summary>Technical evidence and diagnostics</summary>
        <div class="evidence__body">
          <p>Complete Queue identities, exact timestamps, diagnostic codes, evidence, and next actions are preserved below for inspection and copying.</p>
          <pre class="technical-evidence" tabindex="0" aria-label="Complete Queue status evidence"><code>${evidence}</code></pre>
        </div>
      </details>
    </main>
  </body>
</html>
`;
}

function reachablePage(basePath: string, status: QueueStatus): string {
  return pageDocument(basePath, reachablePresentation(status));
}

function unavailablePage(
  basePath: string,
  diagnostic: QueueDiagnostic,
): string {
  return pageDocument(basePath, unavailablePresentation(diagnostic));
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

function createRequestHandler(
  env: NodeJS.ProcessEnv,
  expectedHost: string,
  origin: string,
  basePath: string,
  authority: WebAuthority,
): (request: IncomingMessage, response: ServerResponse) => Promise<void> {
  const rootPath = `${basePath}/`;
  const bootstrapPrefix = `${basePath}/bootstrap/`;
  const stylesheetPath = `${basePath}/style.css`;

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
    if (target.pathname !== rootPath) {
      send(request, response, 404, "Not found.\n", "text/plain; charset=utf-8");
      return;
    }

    try {
      const status = await requestQueueStatus(env);
      send(
        request,
        response,
        200,
        reachablePage(basePath, status),
        "text/html; charset=utf-8",
      );
    } catch (error) {
      const diagnostic = isQueueDiagnosticError(error)
        ? error.diagnostic
        : genericUnavailableDiagnostic();
      send(
        request,
        response,
        503,
        unavailablePage(basePath, diagnostic),
        "text/html; charset=utf-8",
      );
    }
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
      options.env,
      expectedHost,
      origin,
      basePath,
      authority,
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
    options.onReady?.({
      url: `${origin}${basePath}/bootstrap/${bootstrap}`,
    });
    await waitForTermination(server, options.stopSignal);
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    throw listenDiagnostic(error);
  } finally {
    authority.bootstrap = undefined;
    authority.session = undefined;
    if (server !== undefined) await closeServer(server);
  }
}
