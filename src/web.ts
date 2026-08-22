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
  color-scheme: light dark;
  font-family: ui-sans-serif, system-ui, sans-serif;
  line-height: 1.5;
}
body {
  margin: 0;
  background: #111827;
  color: #e5e7eb;
}
main {
  box-sizing: border-box;
  width: min(44rem, calc(100% - 2rem));
  margin: 4rem auto;
  padding: 2rem;
  border: 1px solid #374151;
  border-radius: 0.75rem;
  background: #1f2937;
}
h1 { margin-top: 0; }
.state {
  display: inline-block;
  padding: 0.25rem 0.75rem;
  border-radius: 999px;
  background: #064e3b;
  color: #d1fae5;
  font-weight: 700;
}
.state.unavailable {
  background: #7f1d1d;
  color: #fee2e2;
}
dl {
  display: grid;
  grid-template-columns: minmax(9rem, auto) 1fr;
  gap: 0.5rem 1rem;
}
dt { color: #9ca3af; }
dd { margin: 0; overflow-wrap: anywhere; }
code { font-family: ui-monospace, monospace; }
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

function pageDocument(
  basePath: string,
  stateClass: "reachable" | "unavailable",
  state: string,
  rows: readonly (readonly [string, string])[],
): string {
  const details = rows
    .map(
      ([term, description]) =>
        `      <dt>${escapeHtml(term)}</dt><dd>${escapeHtml(description)}</dd>`,
    )
    .join("\n");
  return `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>OMQueue status</title>
    <link rel="stylesheet" href="${basePath}/style.css">
  </head>
  <body>
    <main>
      <h1>OMQueue status</h1>
      <p class="state${stateClass === "unavailable" ? " unavailable" : ""}">${escapeHtml(state)}</p>
      <dl>
${details}
      </dl>
    </main>
  </body>
</html>
`;
}

function reachablePage(basePath: string, status: QueueStatus): string {
  return pageDocument(basePath, "reachable", "Queue reachable", [
    ["Overall health", status.overall.health],
    ["Queue state", status.queue.state],
    ["Protocol major", String(status.protocol.major)],
    ["Daemon version", status.daemon.version],
    ["Scheduler", status.scheduler.health],
    [
      "Capacity",
      status.capacity.used === null || status.capacity.available === null
        ? "unavailable"
        : `${status.capacity.used} used, ${status.capacity.available} available`,
    ],
    ["Observed at", status.overall.observedAt],
  ]);
}

function unavailablePage(
  basePath: string,
  diagnostic: QueueDiagnostic,
): string {
  return pageDocument(basePath, "unavailable", "Queue unavailable", [
    ["Queue protocol", "unavailable"],
    ["Code", diagnostic.code],
    ["Next action", diagnostic.nextAction],
  ]);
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
