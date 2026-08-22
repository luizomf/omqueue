import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { request, type IncomingHttpHeaders } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { runForegroundDaemon } from "../src/daemon.js";
import { DEFAULT_HOST_CONFIGURATION } from "../src/host-config.js";

const cliPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "bin.js",
);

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
  await writeFile(document, JSON.stringify(DEFAULT_HOST_CONFIGURATION), "utf8");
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

async function httpRequest(
  url: URL | string,
  options: {
    readonly method?: string;
    readonly headers?: Readonly<Record<string, string>>;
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
    outbound.end();
  });
}

async function waitForPage(
  pageUrl: URL,
  cookie: string,
  pattern: RegExp,
  description: string,
): Promise<HttpResult> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    const response = await httpRequest(pageUrl, {
      headers: { Cookie: cookie, Origin: pageUrl.origin },
    });
    if (pattern.test(response.body)) return response;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`${description} did not appear`);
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
  t.after(async () => {
    if (web !== undefined) await stopCommand(web);
    await stopCommand(daemon);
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
  assert.match(page.body, /Queue is ready/u);
  assert.match(page.body, /<details class="evidence">/u);
  assert.match(page.body, /Technical evidence and diagnostics/u);
  assert.match(
    page.body,
    /tabindex="0" aria-label="Complete Queue status evidence"/u,
  );
  assert.match(page.body, /No Jobs recorded yet/u);
  assert.match(page.body, /&lt;unsafe&amp;\\&quot;/u);
  assert.doesNotMatch(page.body, /<unsafe/u);
  assert.doesNotMatch(
    page.body,
    />\s*(Run|Jobs|Schedules|System|Advanced Definitions)\s*</u,
  );
  assert.equal(page.body.includes(bootstrapToken), false);
  assert.doesNotMatch(page.body, /<script|<form/iu);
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

  const sharedTab = await httpRequest(pageUrl, {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(sharedTab.statusCode, 200);
  assert.match(sharedTab.body, /Queue is ready/u);

  await stopCommand(web);
  web = undefined;
  await assert.rejects(httpRequest(pageUrl));
});

test("Dashboard presents recovering, degraded, partial, and unavailable real Queue evidence without optimistic state", async (t) => {
  const installation = await createInstallation();
  const web = startCommand(["web"], installation.env);
  const daemonController = new AbortController();
  let releaseRecovery!: () => void;
  const recoveryBlocked = new Promise<void>((resolve) => {
    releaseRecovery = resolve;
  });
  let daemon: Promise<void> | undefined;
  t.after(async () => {
    releaseRecovery();
    daemonController.abort();
    await daemon?.catch(() => undefined);
    await stopCommand(web);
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

  const unavailable = await httpRequest(pageUrl, {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(unavailable.statusCode, 503);
  assert.match(unavailable.body, /Queue is unavailable/u);
  assert.match(unavailable.body, /This console is running/u);
  assert.match(unavailable.body, /QUEUE_DAEMON_UNAVAILABLE/u);
  assert.match(unavailable.body, /<time datetime="[^"]+">[^<]+<\/time>/u);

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
  const recovering = await waitForPage(
    pageUrl,
    cookie,
    /Queue is recovering/u,
    "recovering Queue presentation",
  );
  assert.equal(recovering.statusCode, 200);
  assert.match(recovering.body, /Startup recovery is still reconciling/u);
  assert.match(recovering.body, /QUEUE_RECOVERING/u);
  assert.match(recovering.body, /data-state="recovering"/u);

  releaseRecovery();
  await daemonReadyPromise;
  const current = await waitForPage(
    pageUrl,
    cookie,
    /Queue is ready/u,
    "current Queue presentation",
  );
  assert.match(current.body, /data-state="current"/u);

  const changed = structuredClone(DEFAULT_HOST_CONFIGURATION);
  (changed.dispatcher as { capacity: number }).capacity = 3;
  await writeFile(installation.configFile, JSON.stringify(changed), "utf8");
  const degraded = await waitForPage(
    pageUrl,
    cookie,
    /Queue needs attention/u,
    "degraded Queue presentation",
  );
  assert.match(degraded.body, /HOST_CONFIGURATION_DRIFT/u);
  assert.match(degraded.body, /data-state="degraded"/u);
  assert.match(
    degraded.body,
    /<strong>Next:<\/strong> Stop the foreground daemon/u,
  );

  await chmod(installation.databasePath, 0o644);
  const partial = await waitForPage(
    pageUrl,
    cookie,
    /Some Queue status is unavailable/u,
    "partial Queue presentation",
  );
  assert.match(partial.body, /QUEUE_STORAGE_STATUS_UNAVAILABLE/u);
  assert.match(partial.body, /data-state="partial"/u);
  assert.match(partial.body, /Complete Queue identities, exact timestamps/u);
  await chmod(installation.databasePath, 0o600);
});

test("concurrent web commands choose distinct ephemeral ports with bounded JSON startup output", async (t) => {
  const installation = await createInstallation();
  const first = startCommand(["web"], installation.env);
  const second = startCommand(["web", "--json"], installation.env);
  t.after(async () => {
    await stopCommand(first);
    await stopCommand(second);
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

  const unavailable = await httpRequest(pageUrl, {
    headers: {
      Cookie: cookie,
      Origin: pageUrl.origin,
      "Sec-Fetch-Site": "same-origin",
    },
  });
  assert.equal(unavailable.statusCode, 503);
  assert.match(unavailable.body, /Queue is unavailable/u);
  assert.match(unavailable.body, /QUEUE_DAEMON_UNAVAILABLE/u);
  assert.match(unavailable.body, /omqueue daemon run/u);
  assert.match(unavailable.body, /queue\.sock/u);
  assert.doesNotMatch(unavailable.body, /<form|<script/iu);

  const sharedTab = await httpRequest(pageUrl, {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(sharedTab.statusCode, 503);
  assert.match(sharedTab.body, /Queue is unavailable/u);

  const sameSessionBootstrap = await httpRequest(authorizedUrl, {
    headers: { Cookie: cookie, Origin: pageUrl.origin },
  });
  assert.equal(sameSessionBootstrap.statusCode, 303);
  assert.equal(sameSessionBootstrap.headers["set-cookie"], undefined);

  for (const route of [
    "jobs",
    "schedules",
    "definitions",
    "run",
    "output",
    "startup",
  ]) {
    const rejectedRoute = await httpRequest(new URL(route, pageUrl), {
      headers: { Cookie: cookie, Origin: pageUrl.origin },
    });
    assert.equal(rejectedRoute.statusCode, 404, route);
  }

  for (const response of [
    wrongHost,
    wrongOrigin,
    independentBootstrap,
    missingSession,
    wrongSession,
    crossSiteSession,
    crossOriginSession,
    mutation,
    unavailable,
  ]) {
    assert.match(
      String(response.headers["content-security-policy"] ?? ""),
      /default-src 'none'.*script-src 'none'.*style-src 'self'/u,
    );
    assert.equal(response.headers["access-control-allow-origin"], undefined);
  }
});
