import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  writeFile,
} from "node:fs/promises";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath, pathToFileURL } from "node:url";
import { test } from "node:test";
import { runCli, type CliContext } from "../src/cli.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  parseHostConfiguration,
} from "../src/host-config.js";
import {
  CURRENT_QUEUE_SCHEMA_VERSION,
  OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
  PRE_MIGRATION_BACKUP_NAME,
  QUEUE_DATABASE_NAME,
  QUEUE_SCHEMA_MIGRATIONS,
  runQueueMigrationGate,
} from "../src/sqlite-state.js";

const compiledSourceRoot = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
);
const cliPath = join(compiledSourceRoot, "bin.js");
const migrationModuleUrl = pathToFileURL(
  join(compiledSourceRoot, "sqlite-state.js"),
).href;

const VERSION_1_SCHEMA = `
  CREATE TABLE omqueue_schema_migrations (
    version INTEGER PRIMARY KEY CHECK (version > 0)
  ) STRICT;
  INSERT INTO omqueue_schema_migrations (version) VALUES (1);
  CREATE TABLE migration_fixture_data (
    id INTEGER PRIMARY KEY,
    payload TEXT NOT NULL
  ) STRICT;
  INSERT INTO migration_fixture_data (id, payload)
    VALUES (1, 'baseline-data');
  PRAGMA user_version = 1;
`;

interface CommandResult {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

interface Installation {
  readonly root: string;
  readonly env: NodeJS.ProcessEnv;
  readonly stateRoot: string;
  readonly databasePath: string;
  readonly backupPath: string;
  readonly socketPath: string;
  readonly ownershipPath: string;
}

interface RunningDaemon {
  readonly child: ChildProcessWithoutNullStreams;
  readonly output: { stdout: string; stderr: string };
}

interface KilledProcessResult {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly stderr: string;
}

async function runCommand(
  args: readonly string[],
  env: NodeJS.ProcessEnv,
): Promise<CommandResult> {
  return new Promise((resolveResult, reject) => {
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
    child.once("close", (code) => resolveResult({ code, stdout, stderr }));
  });
}

async function runKilledNode(script: string): Promise<KilledProcessResult> {
  return new Promise((resolveResult, reject) => {
    const child = spawn(
      process.execPath,
      ["--input-type=module", "--eval", script],
      { stdio: ["ignore", "ignore", "pipe"] },
    );
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => (stderr += chunk));
    child.once("error", reject);
    child.once("close", (code, signal) =>
      resolveResult({ code, signal, stderr }),
    );
  });
}

async function createInstallation(): Promise<Installation> {
  const root = await mkdtemp(join(tmpdir(), "omq-mig-"));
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
  const stateRoot = join(stateHome, "omqueue");
  return {
    root,
    env,
    stateRoot,
    databasePath: join(stateRoot, QUEUE_DATABASE_NAME),
    backupPath: join(stateRoot, PRE_MIGRATION_BACKUP_NAME),
    socketPath: join(runtimeHome, "omqueue", "queue.sock"),
    ownershipPath: join(stateRoot, "run", "daemon.lock"),
  };
}

function startDaemon(installation: Installation): RunningDaemon {
  const child = spawn(process.execPath, [cliPath, "daemon", "run", "--json"], {
    env: installation.env,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const output = { stdout: "", stderr: "" };
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => (output.stdout += chunk));
  child.stderr.on("data", (chunk: string) => (output.stderr += chunk));
  return { child, output };
}

async function waitForSocket(
  installation: Installation,
  daemon: RunningDaemon,
): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    try {
      if (
        (await lstat(installation.socketPath)).isSocket() &&
        daemon.output.stdout.includes('"operation":"daemon run"')
      ) {
        return;
      }
    } catch {
      // Startup has not made the protocol socket available yet.
    }
    if (daemon.child.exitCode !== null || daemon.child.signalCode !== null) {
      throw new Error(
        `daemon exited before opening its socket: ${daemon.output.stderr}`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(
    `daemon did not open ${installation.socketPath}: ${daemon.output.stderr}`,
  );
}

async function stopDaemon(daemon: RunningDaemon): Promise<void> {
  if (daemon.child.exitCode !== null || daemon.child.signalCode !== null)
    return;
  daemon.child.kill("SIGTERM");
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      daemon.child.kill("SIGKILL");
      reject(new Error("daemon did not stop after SIGTERM"));
    }, 5_000);
    daemon.child.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function assertSocketUnavailable(path: string): Promise<void> {
  await assert.rejects(lstat(path), { code: "ENOENT" });
  const connectionError = await new Promise<NodeJS.ErrnoException>(
    (resolve, reject) => {
      const socket = connect(path);
      socket.once("connect", () => {
        socket.destroy();
        reject(new Error(`unexpectedly connected to ${path}`));
      });
      socket.once("error", (error: NodeJS.ErrnoException) => resolve(error));
    },
  );
  assert.equal(connectionError.code, "ENOENT");
}

function inspectDatabase(path: string): {
  readonly version: number;
  readonly integrity: string;
  readonly fixtureRows: readonly {
    readonly id: number;
    readonly payload: string;
  }[];
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const version = database.prepare("PRAGMA user_version").get() as {
      readonly user_version: number;
    };
    const integrity = database.prepare("PRAGMA integrity_check").get() as {
      readonly integrity_check: string;
    };
    const fixtureExists = database
      .prepare(
        "SELECT count(*) AS count FROM sqlite_schema WHERE type = 'table' AND name = 'migration_fixture_data'",
      )
      .get() as { readonly count: number };
    const fixtureRows =
      fixtureExists.count === 0
        ? []
        : (
            database
              .prepare(
                "SELECT id, payload FROM migration_fixture_data ORDER BY id",
              )
              .all() as { readonly id: number; readonly payload: string }[]
          ).map(({ id, payload }) => ({ id, payload }));
    return {
      version: version.user_version,
      integrity: integrity.integrity_check,
      fixtureRows,
    };
  } finally {
    database.close();
  }
}

async function createVersion1Database(
  path: string,
  keepWalWriterOpen = false,
): Promise<DatabaseSync | undefined> {
  const database = new DatabaseSync(path);
  database.exec("PRAGMA journal_mode = WAL");
  database.exec(VERSION_1_SCHEMA);
  if (keepWalWriterOpen) {
    database.exec("PRAGMA wal_checkpoint(TRUNCATE)");
    database.exec("PRAGMA wal_autocheckpoint = 0");
    database.exec(
      "INSERT INTO migration_fixture_data (id, payload) VALUES (2, 'committed-wal-data')",
    );
  }
  await chmod(path, 0o600);
  if (keepWalWriterOpen) return database;
  database.close();
  return undefined;
}

async function createVersion2Database(path: string): Promise<void> {
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE TABLE omqueue_schema_migrations (
        version INTEGER PRIMARY KEY CHECK (version > 0),
        predecessor_version INTEGER
      ) STRICT;
      CREATE UNIQUE INDEX omqueue_schema_migrations_predecessor
        ON omqueue_schema_migrations (predecessor_version)
        WHERE predecessor_version IS NOT NULL;
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (1, NULL), (2, 1);
      PRAGMA user_version = 2;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

function tableExists(database: DatabaseSync, tableName: string): boolean {
  const row = database
    .prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?")
    .get(tableName) as { readonly "1"?: unknown } | undefined;
  return row !== undefined;
}

function inspectDefinitionTables(path: string): {
  readonly definitions: boolean;
  readonly definitionRevisions: boolean;
  readonly queueEvents: boolean;
  readonly migrationVersions: readonly number[];
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const migrationRows = database
      .prepare("SELECT version FROM omqueue_schema_migrations ORDER BY version")
      .all() as unknown as ReadonlyArray<{ readonly version: number }>;
    return {
      definitions: tableExists(database, "definitions"),
      definitionRevisions: tableExists(database, "definition_revisions"),
      queueEvents: tableExists(database, "queue_events"),
      migrationVersions: migrationRows.map((row) => row.version),
    };
  } finally {
    database.close();
  }
}

function createRollbackJournalVersion1Database(path: string): void {
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      PRAGMA journal_mode = DELETE;
      ${VERSION_1_SCHEMA}
      CREATE TABLE crash_pressure (payload BLOB NOT NULL) STRICT;
      INSERT INTO crash_pressure (payload) VALUES (zeroblob(8388608));
    `);
  } finally {
    database.close();
  }
}

function createFutureDatabase(path: string, version: number): void {
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE TABLE future_data (value TEXT NOT NULL) STRICT;
      INSERT INTO future_data (value) VALUES ('must-not-mutate');
      PRAGMA user_version = ${version};
    `);
  } finally {
    database.close();
  }
}

test("fresh initialization and repeated attached startup are idempotent", async (t) => {
  const installation = await createInstallation();
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });
  assert.deepEqual(
    QUEUE_SCHEMA_MIGRATIONS.map(({ fromVersion, toVersion }) => ({
      fromVersion,
      toVersion,
    })),
    [
      {
        fromVersion: 0,
        toVersion: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
      },
      {
        fromVersion: 1,
        toVersion: 2,
      },
      {
        fromVersion: 2,
        toVersion: CURRENT_QUEUE_SCHEMA_VERSION,
      },
    ],
  );
  await assert.rejects(lstat(installation.databasePath), { code: "ENOENT" });

  const first = startDaemon(installation);
  await waitForSocket(installation, first);
  const firstStatus = await runCommand(["status", "--json"], installation.env);
  assert.equal(firstStatus.code, 0, firstStatus.stderr);
  await stopDaemon(first);

  const databaseStat = await lstat(installation.databasePath);
  assert.equal(databaseStat.mode & 0o7777, 0o600);
  assert.equal(databaseStat.uid, process.getuid?.());
  assert.deepEqual(inspectDatabase(installation.databasePath), {
    version: CURRENT_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: [],
  });
  await assert.rejects(lstat(installation.backupPath), { code: "ENOENT" });

  const database = new DatabaseSync(installation.databasePath);
  database.exec(`
    CREATE TABLE restart_evidence (value TEXT NOT NULL) STRICT;
    INSERT INTO restart_evidence (value) VALUES ('preserved');
  `);
  database.close();

  const second = startDaemon(installation);
  await waitForSocket(installation, second);
  await stopDaemon(second);

  assert.equal(
    inspectDatabase(installation.databasePath).version,
    CURRENT_QUEUE_SCHEMA_VERSION,
  );
  const repeated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  assert.equal(
    (
      repeated.prepare("SELECT value FROM restart_evidence").get() as {
        readonly value: string;
      }
    ).value,
    "preserved",
  );
  repeated.close();
  await assert.rejects(lstat(installation.backupPath), { code: "ENOENT" });
});

test("the supported older schema upgrades with one newest private consistent backup", async (t) => {
  const installation = await createInstallation();
  let walWriter = await createVersion1Database(installation.databasePath, true);
  await writeFile(installation.backupPath, "stale-backup", { mode: 0o600 });
  await chmod(installation.backupPath, 0o600);
  t.after(async () => {
    walWriter?.close();
    await rm(installation.root, { recursive: true, force: true });
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  walWriter?.close();
  walWriter = undefined;
  const status = await runCommand(["status", "--json"], installation.env);
  assert.equal(status.code, 0, status.stderr);
  await stopDaemon(daemon);

  const expectedData = [
    { id: 1, payload: "baseline-data" },
    { id: 2, payload: "committed-wal-data" },
  ];
  assert.deepEqual(inspectDatabase(installation.databasePath), {
    version: CURRENT_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: expectedData,
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: expectedData,
  });
  const backupStat = await lstat(installation.backupPath);
  assert.equal(backupStat.mode & 0o7777, 0o600);
  assert.equal(backupStat.uid, process.getuid?.());
  assert.deepEqual(
    (await readdir(installation.stateRoot)).filter((name) =>
      name.includes("pre-migration"),
    ),
    [PRE_MIGRATION_BACKUP_NAME],
  );

  const backupBeforeRepeat = await readFile(installation.backupPath);
  const backupStatBeforeRepeat = await lstat(installation.backupPath);
  const repeatedDaemon = startDaemon(installation);
  await waitForSocket(installation, repeatedDaemon);
  await stopDaemon(repeatedDaemon);
  const backupStatAfterRepeat = await lstat(installation.backupPath);
  assert.deepEqual(await readFile(installation.backupPath), backupBeforeRepeat);
  assert.equal(backupStatAfterRepeat.ino, backupStatBeforeRepeat.ino);
  assert.equal(backupStatAfterRepeat.mtimeMs, backupStatBeforeRepeat.mtimeMs);
});

test("schema version 2 databases upgrade to immutable Definition state schema", async (t) => {
  const installation = await createInstallation();
  await createVersion2Database(installation.databasePath);
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  await stopDaemon(daemon);

  assert.deepEqual(inspectDatabase(installation.databasePath), {
    version: CURRENT_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: [],
  });
  assert.deepEqual(inspectDefinitionTables(installation.databasePath), {
    definitions: true,
    definitionRevisions: true,
    queueEvents: true,
    migrationVersions: [1, 2, 3],
  });
});

test("a failed version 2 Definition migration rolls back its schema and history row", async (t) => {
  const installation = await createInstallation();
  await createVersion2Database(installation.databasePath);
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 3) {
          throw new Error("deterministic Definition migration failure");
        }
      },
    }),
    (error: unknown) => {
      assert.equal(
        isQueueDiagnosticError(error) ? error.diagnostic.code : undefined,
        "QUEUE_DATABASE_MIGRATION_FAILED",
      );
      return true;
    },
  );

  assert.deepEqual(inspectDatabase(installation.databasePath), {
    version: 2,
    integrity: "ok",
    fixtureRows: [],
  });
  assert.deepEqual(inspectDefinitionTables(installation.databasePath), {
    definitions: false,
    definitionRevisions: false,
    queueEvents: false,
    migrationVersions: [1, 2],
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: 2,
    integrity: "ok",
    fixtureRows: [],
  });
});

test("a failed migration rolls back, keeps prior data usable, and never opens the socket", async (t) => {
  const installation = await createInstallation();
  await createVersion1Database(installation.databasePath);
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });
  let stdout = "";
  let stderr = "";
  const context: CliContext = {
    env: installation.env,
    io: {
      stdout: {
        write: (chunk) => {
          stdout += chunk;
        },
      },
      stderr: {
        write: (chunk) => {
          stderr += chunk;
        },
      },
    },
    readDocument: readFile,
    validate: parseHostConfiguration,
    apply: applyHostConfiguration,
    runDaemon: (options) =>
      runForegroundDaemon({
        ...options,
        migrationGate: (stateRoot) =>
          runQueueMigrationGate(stateRoot, {
            afterStep: () => {
              throw new Error("deterministic post-step failure");
            },
          }),
      }),
  };

  const code = await runCli(["daemon", "run", "--json"], context);

  assert.equal(code, 2);
  assert.equal(stdout, "");
  const response = JSON.parse(stderr) as {
    readonly ok: boolean;
    readonly error: {
      readonly code: string;
      readonly evidence: {
        readonly fromSchemaVersion: number;
        readonly targetSchemaVersion: number;
        readonly rollbackSucceeded: boolean;
      };
      readonly nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.error.code, "QUEUE_DATABASE_MIGRATION_FAILED");
  assert.deepEqual(
    {
      fromSchemaVersion: response.error.evidence.fromSchemaVersion,
      targetSchemaVersion: response.error.evidence.targetSchemaVersion,
      rollbackSucceeded: response.error.evidence.rollbackSucceeded,
    },
    {
      fromSchemaVersion: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
      targetSchemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
      rollbackSucceeded: true,
    },
  );
  assert.ok(response.error.nextAction.length > 0);
  await assertSocketUnavailable(installation.socketPath);
  await assert.rejects(lstat(installation.ownershipPath), { code: "ENOENT" });

  assert.deepEqual(inspectDatabase(installation.databasePath), {
    version: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: [{ id: 1, payload: "baseline-data" }],
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: [{ id: 1, payload: "baseline-data" }],
  });
  const usable = new DatabaseSync(installation.databasePath);
  usable.exec(
    "INSERT INTO migration_fixture_data (id, payload) VALUES (2, 'usable-after-rollback')",
  );
  usable.close();
  assert.deepEqual(inspectDatabase(installation.databasePath).fixtureRows, [
    { id: 1, payload: "baseline-data" },
    { id: 2, payload: "usable-after-rollback" },
  ]);
});

test("startup recovers a hot journal left by an interrupted migration", async (t) => {
  const installation = await createInstallation();
  createRollbackJournalVersion1Database(installation.databasePath);
  await chmod(installation.databasePath, 0o600);
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });

  const interrupted = await runKilledNode(`
    import { DatabaseSync } from "node:sqlite";
    const database = new DatabaseSync(${JSON.stringify(installation.databasePath)});
    database.exec(\`
      PRAGMA journal_mode = DELETE;
      PRAGMA cache_size = 10;
      PRAGMA cache_spill = ON;
      BEGIN IMMEDIATE;
      ALTER TABLE omqueue_schema_migrations
        ADD COLUMN predecessor_version INTEGER;
      CREATE UNIQUE INDEX omqueue_schema_migrations_predecessor
        ON omqueue_schema_migrations (predecessor_version)
        WHERE predecessor_version IS NOT NULL;
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (2, 1);
      PRAGMA user_version = 2;
      UPDATE crash_pressure
        SET payload = randomblob(8388608);
    \`);
    process.kill(process.pid, "SIGKILL");
  `);
  assert.equal(interrupted.signal, "SIGKILL", interrupted.stderr);
  assert.equal(
    (await lstat(`${installation.databasePath}-journal`)).isFile(),
    true,
  );

  assert.throws(() => {
    const database = new DatabaseSync(installation.databasePath, {
      readOnly: true,
    });
    try {
      database.prepare("PRAGMA user_version").get();
    } finally {
      database.close();
    }
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  await stopDaemon(daemon);

  assert.deepEqual(inspectDatabase(installation.databasePath), {
    version: CURRENT_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: [{ id: 1, payload: "baseline-data" }],
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: [{ id: 1, payload: "baseline-data" }],
  });
  await assert.rejects(lstat(`${installation.databasePath}-journal`), {
    code: "ENOENT",
  });
});

test("startup removes private partial backups left by an interrupted backup", async (t) => {
  const installation = await createInstallation();
  await createVersion1Database(installation.databasePath);
  const database = new DatabaseSync(installation.databasePath);
  database.exec(`
    CREATE TABLE backup_pressure (payload BLOB NOT NULL) STRICT;
    INSERT INTO backup_pressure (payload) VALUES (zeroblob(8388608));
  `);
  database.close();
  await chmod(installation.databasePath, 0o600);
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });

  const interrupted = await runKilledNode(`
    import { runQueueMigrationGate } from ${JSON.stringify(migrationModuleUrl)};
    await runQueueMigrationGate(${JSON.stringify(installation.stateRoot)}, {
      backupProgress: () => process.kill(process.pid, "SIGKILL"),
    });
  `);
  assert.equal(interrupted.signal, "SIGKILL", interrupted.stderr);
  const interruptedNames = (await readdir(installation.stateRoot)).filter(
    (name) => name.startsWith(`.${PRE_MIGRATION_BACKUP_NAME}.`),
  );
  assert.ok(interruptedNames.length > 0);

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  await stopDaemon(daemon);

  assert.deepEqual(
    (await readdir(installation.stateRoot)).filter((name) =>
      name.includes("pre-migration"),
    ),
    [PRE_MIGRATION_BACKUP_NAME],
  );
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
    integrity: "ok",
    fixtureRows: [{ id: 1, payload: "baseline-data" }],
  });
});

test("a newer schema is refused without database or backup mutation and without a socket", async (t) => {
  const installation = await createInstallation();
  const futureVersion = CURRENT_QUEUE_SCHEMA_VERSION + 1;
  createFutureDatabase(installation.databasePath, futureVersion);
  await chmod(installation.databasePath, 0o600);
  await writeFile(installation.backupPath, "retained-newest-backup\n", {
    mode: 0o600,
  });
  await chmod(installation.backupPath, 0o600);
  t.after(async () => {
    await rm(installation.root, { recursive: true, force: true });
  });
  const databaseBefore = await readFile(installation.databasePath);
  const databaseStatBefore = await lstat(installation.databasePath);
  const backupBefore = await readFile(installation.backupPath);
  const backupStatBefore = await lstat(installation.backupPath);

  const result = await runCommand(
    ["daemon", "run", "--json"],
    installation.env,
  );

  assert.equal(result.code, 2);
  const response = JSON.parse(result.stderr) as {
    readonly ok: boolean;
    readonly error: {
      readonly code: string;
      readonly evidence: {
        readonly databasePath: string;
        readonly observedSchemaVersion: number;
        readonly supportedSchemaVersion: number;
      };
      readonly nextAction: string;
    };
  };
  assert.equal(response.ok, false);
  assert.equal(response.error.code, "QUEUE_DATABASE_SCHEMA_NEWER");
  assert.deepEqual(response.error.evidence, {
    databasePath: installation.databasePath,
    observedSchemaVersion: futureVersion,
    supportedSchemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
  });
  assert.equal(
    response.error.nextAction,
    `Upgrade OMQueue to a daemon that supports Queue database schema ${futureVersion}, then rerun 'omqueue daemon run'.`,
  );
  await assertSocketUnavailable(installation.socketPath);
  await assert.rejects(lstat(installation.ownershipPath), { code: "ENOENT" });

  const databaseStatAfter = await lstat(installation.databasePath);
  const backupStatAfter = await lstat(installation.backupPath);
  assert.deepEqual(await readFile(installation.databasePath), databaseBefore);
  assert.equal(databaseStatAfter.ino, databaseStatBefore.ino);
  assert.equal(databaseStatAfter.mtimeMs, databaseStatBefore.mtimeMs);
  assert.deepEqual(await readFile(installation.backupPath), backupBefore);
  assert.equal(backupStatAfter.ino, backupStatBefore.ino);
  assert.equal(backupStatAfter.mtimeMs, backupStatBefore.mtimeMs);
  assert.deepEqual(
    (await readdir(installation.stateRoot)).filter((name) =>
      name.includes("pre-migration"),
    ),
    [PRE_MIGRATION_BACKUP_NAME],
  );
});
