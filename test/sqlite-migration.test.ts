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
import { settleAttemptTemporaryDirectories } from "./attempt-temporary-directories.js";
import { runCli, type CliContext } from "../src/cli.js";
import { runForegroundDaemon } from "../src/daemon.js";
import { openQueueState } from "../src/definition-store.js";
import { requestQueueJobInspect } from "../src/protocol.js";
import { isQueueDiagnosticError } from "../src/diagnostic.js";
import { parseDefinitionApplyPayload } from "../src/definition.js";
import {
  applyHostConfiguration,
  DEFAULT_HOST_CONFIGURATION,
  parseHostConfiguration,
} from "../src/host-config.js";
import { hashScheduleApplyPayload } from "../src/schedule.js";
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

async function createVersion3Database(path: string): Promise<void> {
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
        VALUES (1, NULL), (2, 1), (3, 2);
      CREATE TABLE definitions (
        definition_id TEXT PRIMARY KEY,
        current_revision INTEGER NOT NULL CHECK (current_revision > 0),
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      ) STRICT;
      CREATE TABLE definition_revisions (
        definition_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK (revision > 0),
        created_at TEXT NOT NULL,
        command_executable TEXT NOT NULL,
        command_arguments_json TEXT NOT NULL,
        command_working_directory TEXT NOT NULL,
        trigger_input_schema_json TEXT NOT NULL,
        trigger_input_byte_limit INTEGER NOT NULL CHECK (trigger_input_byte_limit > 0),
        attempt_output_byte_limit INTEGER NOT NULL CHECK (attempt_output_byte_limit > 0),
        result_artifact_byte_limit INTEGER NOT NULL CHECK (result_artifact_byte_limit > 0),
        retry_policy_json TEXT NOT NULL,
        execution_timeout_ms INTEGER CHECK (execution_timeout_ms IS NULL OR execution_timeout_ms > 0),
        concurrency_key TEXT CHECK (concurrency_key IS NULL OR length(concurrency_key) > 0),
        definition_snapshot_hash TEXT NOT NULL,
        PRIMARY KEY (definition_id, revision),
        FOREIGN KEY (definition_id) REFERENCES definitions(definition_id)
          ON DELETE RESTRICT
          ON UPDATE CASCADE
      ) STRICT;
      CREATE INDEX definition_revisions_by_definition
        ON definition_revisions (definition_id, revision);
      CREATE TABLE queue_events (
        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
        created_at TEXT NOT NULL,
        event_code TEXT NOT NULL,
        definition_id TEXT,
        definition_revision INTEGER,
        details_json TEXT NOT NULL,
        CHECK ((definition_id IS NULL) = (definition_revision IS NULL)),
        FOREIGN KEY (definition_id, definition_revision)
          REFERENCES definition_revisions(definition_id, revision)
          ON DELETE RESTRICT
          ON UPDATE CASCADE
      ) STRICT;
      INSERT INTO definitions (
        definition_id, current_revision, created_at, updated_at
      ) VALUES (
        'version-3-definition', 1,
        '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z'
      );
      INSERT INTO definition_revisions (
        definition_id, revision, created_at,
        command_executable, command_arguments_json,
        command_working_directory, trigger_input_schema_json,
        trigger_input_byte_limit, attempt_output_byte_limit,
        result_artifact_byte_limit, retry_policy_json,
        execution_timeout_ms, concurrency_key, definition_snapshot_hash
      ) VALUES (
        'version-3-definition', 1, '2026-01-01T00:00:00.000Z',
        '/bin/sh', '[]', '/tmp', 'true',
        1024, 2048, 4096, '{"maxAttempts":1}',
        NULL, NULL, 'version-3-snapshot'
      );
      PRAGMA user_version = 3;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

async function createVersion4Database(path: string): Promise<void> {
  await createVersion3Database(path);
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      ALTER TABLE definitions
        ADD COLUMN status TEXT NOT NULL DEFAULT 'disabled'
          CHECK (status IN ('disabled', 'enabled'));
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (4, 3);
      INSERT INTO queue_events (
        created_at, event_code, definition_id, definition_revision, details_json
      ) VALUES (
        '2026-01-01T00:00:01.000Z', 'DEFINITION_APPLIED',
        'version-3-definition', 1, '{"fixture":true}'
      );
      PRAGMA user_version = 4;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

async function createVersion5Database(path: string): Promise<void> {
  await createVersion4Database(path);
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE TABLE jobs (
        job_id TEXT PRIMARY KEY,
        definition_id TEXT NOT NULL,
        definition_revision INTEGER NOT NULL CHECK (definition_revision > 0),
        state TEXT NOT NULL CHECK (state IN (
          'queued', 'running', 'retry_wait', 'succeeded', 'failed',
          'cancel_requested', 'cancelled', 'unknown'
        )),
        created_at TEXT NOT NULL,
        queued_at TEXT NOT NULL,
        trigger_input_json TEXT NOT NULL,
        definition_snapshot_json TEXT NOT NULL,
        UNIQUE (job_id, definition_id),
        FOREIGN KEY (definition_id, definition_revision)
          REFERENCES definition_revisions(definition_id, revision)
          ON DELETE RESTRICT
          ON UPDATE CASCADE
      ) STRICT;
      CREATE INDEX jobs_fifo_queued
        ON jobs (state, queued_at, job_id);
      CREATE INDEX jobs_by_definition_revision
        ON jobs (definition_id, definition_revision, job_id);
      CREATE TABLE trigger_idempotency_bindings (
        idempotency_key TEXT PRIMARY KEY
          CHECK (length(CAST(idempotency_key AS BLOB)) > 0),
        definition_id TEXT NOT NULL,
        job_id TEXT NOT NULL UNIQUE,
        created_at TEXT NOT NULL,
        FOREIGN KEY (job_id, definition_id)
          REFERENCES jobs(job_id, definition_id)
          ON DELETE RESTRICT
          ON UPDATE RESTRICT
      ) STRICT;
      CREATE TRIGGER jobs_snapshot_immutable
        BEFORE UPDATE OF
          job_id,
          definition_id,
          definition_revision,
          created_at,
          queued_at,
          trigger_input_json,
          definition_snapshot_json
        ON jobs
        BEGIN
          SELECT RAISE(ABORT, 'Job snapshot is immutable');
        END;
      CREATE TRIGGER trigger_idempotency_binding_immutable
        BEFORE UPDATE ON trigger_idempotency_bindings
        BEGIN
          SELECT RAISE(ABORT, 'Trigger Idempotency binding is immutable');
        END;
      ALTER TABLE queue_events
        ADD COLUMN job_id TEXT REFERENCES jobs(job_id)
          ON DELETE RESTRICT
          ON UPDATE CASCADE;
      CREATE INDEX queue_events_by_job
        ON queue_events (job_id, event_id)
        WHERE job_id IS NOT NULL;
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (5, 4);
      UPDATE definitions SET status = 'enabled'
        WHERE definition_id = 'version-3-definition';
      INSERT INTO jobs (
        job_id, definition_id, definition_revision, state, created_at,
        queued_at, trigger_input_json, definition_snapshot_json
      ) VALUES (
        'version-5-job', 'version-3-definition', 1, 'retry_wait',
        '2026-01-01T00:00:02.000Z', '2026-01-01T00:00:02.000Z',
        '{"fixture":true}',
        '{"command":{"arguments":[],"executable":"/bin/sh","workingDirectory":"/tmp"},"resourceLimits":{"attemptOutputBytes":2048,"resultArtifactBytes":4096,"triggerInputBytes":1024},"retryPolicy":{"maxAttempts":1},"triggerInputSchema":true}'
      );
      INSERT INTO trigger_idempotency_bindings (
        idempotency_key, definition_id, job_id, created_at
      ) VALUES (
        'version-5-trigger', 'version-3-definition', 'version-5-job',
        '2026-01-01T00:00:02.000Z'
      );
      INSERT INTO queue_events (
        created_at, event_code, definition_id, definition_revision,
        details_json, job_id
      ) VALUES (
        '2026-01-01T00:00:02.000Z', 'JOB_QUEUED',
        'version-3-definition', 1, '{"fixture":true}', 'version-5-job'
      );
      PRAGMA user_version = 5;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

async function createVersion6Database(path: string): Promise<void> {
  await createVersion5Database(path);
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      ALTER TABLE definitions
        ADD COLUMN archived_at TEXT
          CHECK (archived_at IS NULL OR status = 'disabled');
      CREATE INDEX definitions_normal_discovery
        ON definitions (definition_id)
        WHERE archived_at IS NULL;
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (6, 5);
      PRAGMA user_version = 6;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

async function createVersion7Database(path: string): Promise<void> {
  await createVersion6Database(path);
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE INDEX queue_events_by_retention
        ON queue_events (created_at, event_id);
      CREATE TRIGGER queue_events_immutable
        BEFORE UPDATE ON queue_events
        BEGIN
          SELECT RAISE(ABORT, 'Queue event is immutable');
        END;
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (7, 6);
      PRAGMA user_version = 7;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

async function createVersion8Database(path: string): Promise<void> {
  await createVersion7Database(path);
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE TABLE attempts (
        attempt_id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL,
        attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
        ownership_fence TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('running', 'succeeded', 'failed')),
        claimed_at TEXT NOT NULL,
        finished_at TEXT,
        outcome_code TEXT CHECK (outcome_code IN (
          'COMMAND_SUCCEEDED',
          'COMMAND_EXITED_NONZERO',
          'COMMAND_TERMINATED_BY_SIGNAL',
          'COMMAND_START_FAILED'
        )),
        exit_code INTEGER CHECK (exit_code IS NULL OR exit_code >= 0),
        exit_signal TEXT CHECK (exit_signal IS NULL OR length(exit_signal) > 0),
        diagnostic TEXT,
        UNIQUE (job_id, attempt_number),
        FOREIGN KEY (job_id) REFERENCES jobs(job_id)
          ON DELETE RESTRICT
          ON UPDATE CASCADE,
        CHECK (
          (state = 'running' AND
            finished_at IS NULL AND outcome_code IS NULL AND
            exit_code IS NULL AND exit_signal IS NULL AND diagnostic IS NULL) OR
          (state IN ('succeeded', 'failed') AND
            finished_at IS NOT NULL AND outcome_code IS NOT NULL AND
            diagnostic IS NOT NULL)
        ),
        CHECK (
          state = 'running' OR
          (state = 'succeeded' AND outcome_code = 'COMMAND_SUCCEEDED') OR
          (state = 'failed' AND outcome_code != 'COMMAND_SUCCEEDED')
        ),
        CHECK (
          outcome_code IS NULL OR
          (outcome_code = 'COMMAND_SUCCEEDED' AND
            exit_code = 0 AND exit_signal IS NULL) OR
          (outcome_code = 'COMMAND_EXITED_NONZERO' AND
            exit_code IS NOT NULL AND exit_code > 0 AND exit_signal IS NULL) OR
          (outcome_code = 'COMMAND_TERMINATED_BY_SIGNAL' AND
            exit_code IS NULL AND exit_signal IS NOT NULL) OR
          (outcome_code = 'COMMAND_START_FAILED' AND
            exit_code IS NULL AND exit_signal IS NULL)
        )
      ) STRICT;
      CREATE INDEX attempts_by_job_attempt_number
        ON attempts (job_id, attempt_number);
      CREATE TRIGGER attempts_identity_immutable
        BEFORE UPDATE OF attempt_id, job_id, attempt_number, ownership_fence, claimed_at
        ON attempts
        BEGIN
          SELECT RAISE(ABORT, 'Attempt identity is immutable');
        END;
      CREATE TRIGGER attempts_terminal_outcome_immutable
        BEFORE UPDATE OF state, finished_at, outcome_code, exit_code, exit_signal, diagnostic
        ON attempts
        WHEN OLD.state != 'running'
        BEGIN
          SELECT RAISE(ABORT, 'Attempt outcome is immutable');
        END;
      UPDATE jobs SET state = 'succeeded' WHERE job_id = 'version-5-job';
      INSERT INTO attempts (
        attempt_id, job_id, attempt_number, ownership_fence, state,
        claimed_at, finished_at, outcome_code, exit_code, diagnostic
      ) VALUES (
        'version-8-attempt', 'version-5-job', 1, 'version-8-fence',
        'succeeded', '2026-01-01T00:00:03.000Z',
        '2026-01-01T00:00:04.000Z', 'COMMAND_SUCCEEDED', 0,
        'Command exited successfully.'
      );
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (8, 7);
      PRAGMA user_version = 8;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

async function createVersion9Database(path: string): Promise<void> {
  await createVersion8Database(path);
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE TABLE attempts_with_output (
        attempt_id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL,
        attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
        ownership_fence TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('running', 'succeeded', 'failed')),
        claimed_at TEXT NOT NULL,
        finished_at TEXT,
        outcome_code TEXT CHECK (outcome_code IN (
          'COMMAND_SUCCEEDED', 'COMMAND_EXITED_NONZERO',
          'COMMAND_TERMINATED_BY_SIGNAL', 'COMMAND_START_FAILED'
        )),
        exit_code INTEGER CHECK (exit_code IS NULL OR exit_code >= 0),
        exit_signal TEXT CHECK (exit_signal IS NULL OR length(exit_signal) > 0),
        diagnostic TEXT,
        output_capture INTEGER NOT NULL CHECK (output_capture IN (0, 1)),
        stdout_artifact_id TEXT NOT NULL CHECK (length(stdout_artifact_id) > 0),
        stderr_artifact_id TEXT NOT NULL CHECK (length(stderr_artifact_id) > 0),
        stdout_bytes INTEGER CHECK (stdout_bytes IS NULL OR stdout_bytes >= 0),
        stderr_bytes INTEGER CHECK (stderr_bytes IS NULL OR stderr_bytes >= 0),
        UNIQUE (job_id, attempt_number),
        UNIQUE (stdout_artifact_id),
        UNIQUE (stderr_artifact_id),
        FOREIGN KEY (job_id) REFERENCES jobs(job_id)
          ON DELETE RESTRICT ON UPDATE CASCADE,
        CHECK (stdout_artifact_id != stderr_artifact_id),
        CHECK (
          (state = 'running' AND finished_at IS NULL AND outcome_code IS NULL AND
            exit_code IS NULL AND exit_signal IS NULL AND diagnostic IS NULL AND
            stdout_bytes IS NULL AND stderr_bytes IS NULL) OR
          (state IN ('succeeded', 'failed') AND finished_at IS NOT NULL AND
            outcome_code IS NOT NULL AND diagnostic IS NOT NULL AND
            stdout_bytes IS NOT NULL AND stderr_bytes IS NOT NULL)
        ),
        CHECK (
          state = 'running' OR
          (state = 'succeeded' AND outcome_code = 'COMMAND_SUCCEEDED') OR
          (state = 'failed' AND outcome_code != 'COMMAND_SUCCEEDED')
        ),
        CHECK (
          outcome_code IS NULL OR
          (outcome_code = 'COMMAND_SUCCEEDED' AND exit_code = 0 AND exit_signal IS NULL) OR
          (outcome_code = 'COMMAND_EXITED_NONZERO' AND exit_code > 0 AND exit_signal IS NULL) OR
          (outcome_code = 'COMMAND_TERMINATED_BY_SIGNAL' AND exit_code IS NULL AND exit_signal IS NOT NULL) OR
          (outcome_code = 'COMMAND_START_FAILED' AND exit_code IS NULL AND exit_signal IS NULL)
        )
      ) STRICT;
      INSERT INTO attempts_with_output (
        attempt_id, job_id, attempt_number, ownership_fence, state,
        claimed_at, finished_at, outcome_code, exit_code, exit_signal,
        diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
        stdout_bytes, stderr_bytes
      )
      SELECT
        attempt_id, job_id, attempt_number, ownership_fence, state,
        claimed_at, finished_at, outcome_code, exit_code, exit_signal,
        diagnostic, 0, 'version-9-stdout', 'version-9-stderr',
        CASE WHEN state = 'running' THEN NULL ELSE 0 END,
        CASE WHEN state = 'running' THEN NULL ELSE 0 END
      FROM attempts;
      DROP TABLE attempts;
      ALTER TABLE attempts_with_output RENAME TO attempts;
      CREATE INDEX attempts_by_job_attempt_number ON attempts (job_id, attempt_number);
      CREATE INDEX attempts_by_stdout_artifact ON attempts (stdout_artifact_id);
      CREATE INDEX attempts_by_stderr_artifact ON attempts (stderr_artifact_id);
      CREATE TRIGGER attempts_output_artifacts_unique
        BEFORE INSERT ON attempts
        WHEN EXISTS (
          SELECT 1 FROM attempts
           WHERE stdout_artifact_id IN (NEW.stdout_artifact_id, NEW.stderr_artifact_id)
              OR stderr_artifact_id IN (NEW.stdout_artifact_id, NEW.stderr_artifact_id)
        )
        BEGIN
          SELECT RAISE(ABORT, 'Output artifact identity is already associated');
        END;
      CREATE TRIGGER attempts_identity_immutable
        BEFORE UPDATE OF attempt_id, job_id, attempt_number, ownership_fence,
          claimed_at, output_capture, stdout_artifact_id, stderr_artifact_id
        ON attempts
        BEGIN
          SELECT RAISE(ABORT, 'Attempt identity is immutable');
        END;
      CREATE TRIGGER attempts_terminal_outcome_immutable
        BEFORE UPDATE OF state, finished_at, outcome_code, exit_code,
          exit_signal, diagnostic, stdout_bytes, stderr_bytes
        ON attempts WHEN OLD.state != 'running'
        BEGIN
          SELECT RAISE(ABORT, 'Attempt outcome is immutable');
        END;
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (9, 8);
      PRAGMA user_version = 9;
    `);
    await chmod(path, 0o600);
  } finally {
    database.close();
  }
}

async function createVersion10Database(path: string): Promise<void> {
  await createVersion9Database(path);
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE TABLE attempts_with_result (
        attempt_id TEXT PRIMARY KEY,
        job_id TEXT NOT NULL,
        attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
        ownership_fence TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('running', 'succeeded', 'failed')),
        claimed_at TEXT NOT NULL,
        finished_at TEXT,
        outcome_code TEXT CHECK (outcome_code IN (
          'COMMAND_SUCCEEDED', 'COMMAND_EXITED_NONZERO',
          'COMMAND_TERMINATED_BY_SIGNAL', 'COMMAND_START_FAILED',
          'RESULT_PUBLICATION_INVALID'
        )),
        exit_code INTEGER CHECK (exit_code IS NULL OR exit_code >= 0),
        exit_signal TEXT CHECK (exit_signal IS NULL OR length(exit_signal) > 0),
        diagnostic TEXT,
        output_capture INTEGER NOT NULL CHECK (output_capture IN (0, 1)),
        stdout_artifact_id TEXT NOT NULL CHECK (length(stdout_artifact_id) > 0),
        stderr_artifact_id TEXT NOT NULL CHECK (length(stderr_artifact_id) > 0),
        stdout_bytes INTEGER CHECK (stdout_bytes IS NULL OR stdout_bytes >= 0),
        stderr_bytes INTEGER CHECK (stderr_bytes IS NULL OR stderr_bytes >= 0),
        result_capture INTEGER NOT NULL CHECK (result_capture IN (0, 1)),
        result_artifact_id TEXT CHECK (
          result_artifact_id IS NULL OR length(result_artifact_id) > 0
        ),
        result_present INTEGER CHECK (result_present IN (0, 1)),
        result_bytes INTEGER CHECK (result_bytes IS NULL OR result_bytes >= 0),
        result_sha256 TEXT CHECK (
          result_sha256 IS NULL OR
          (length(result_sha256) = 64 AND result_sha256 NOT GLOB '*[^0-9a-f]*')
        ),
        UNIQUE (job_id, attempt_number),
        UNIQUE (stdout_artifact_id),
        UNIQUE (stderr_artifact_id),
        UNIQUE (result_artifact_id),
        FOREIGN KEY (job_id) REFERENCES jobs(job_id)
          ON DELETE RESTRICT ON UPDATE CASCADE,
        CHECK (stdout_artifact_id != stderr_artifact_id),
        CHECK (
          (result_capture = 0 AND result_artifact_id IS NULL) OR
          (result_capture = 1 AND result_artifact_id IS NOT NULL AND
            result_artifact_id != stdout_artifact_id AND
            result_artifact_id != stderr_artifact_id)
        ),
        CHECK (
          (state = 'running' AND finished_at IS NULL AND outcome_code IS NULL AND
            exit_code IS NULL AND exit_signal IS NULL AND diagnostic IS NULL AND
            stdout_bytes IS NULL AND stderr_bytes IS NULL AND
            result_present IS NULL AND result_bytes IS NULL AND result_sha256 IS NULL) OR
          (state IN ('succeeded', 'failed') AND finished_at IS NOT NULL AND
            outcome_code IS NOT NULL AND diagnostic IS NOT NULL AND
            stdout_bytes IS NOT NULL AND stderr_bytes IS NOT NULL AND
            result_present IS NOT NULL)
        ),
        CHECK (
          result_present IS NULL OR
          (result_present = 0 AND result_bytes IS NULL AND result_sha256 IS NULL) OR
          (result_present = 1 AND result_capture = 1 AND
            result_bytes IS NOT NULL AND result_sha256 IS NOT NULL)
        ),
        CHECK (
          outcome_code IS NULL OR outcome_code != 'RESULT_PUBLICATION_INVALID' OR
          result_present = 0
        ),
        CHECK (
          state = 'running' OR
          (state = 'succeeded' AND outcome_code = 'COMMAND_SUCCEEDED') OR
          (state = 'failed' AND outcome_code != 'COMMAND_SUCCEEDED')
        ),
        CHECK (
          outcome_code IS NULL OR
          (outcome_code = 'COMMAND_SUCCEEDED' AND exit_code = 0 AND exit_signal IS NULL) OR
          (outcome_code = 'COMMAND_EXITED_NONZERO' AND exit_code > 0 AND exit_signal IS NULL) OR
          (outcome_code = 'COMMAND_TERMINATED_BY_SIGNAL' AND exit_code IS NULL AND exit_signal IS NOT NULL) OR
          (outcome_code = 'COMMAND_START_FAILED' AND exit_code IS NULL AND exit_signal IS NULL) OR
          (outcome_code = 'RESULT_PUBLICATION_INVALID' AND
            (exit_code IS NULL OR exit_signal IS NULL))
        )
      ) STRICT;
      INSERT INTO attempts_with_result (
        attempt_id, job_id, attempt_number, ownership_fence, state,
        claimed_at, finished_at, outcome_code, exit_code, exit_signal,
        diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
        stdout_bytes, stderr_bytes, result_capture, result_artifact_id,
        result_present, result_bytes, result_sha256
      )
      SELECT
        attempt_id, job_id, attempt_number, ownership_fence, state,
        claimed_at, finished_at, outcome_code, exit_code, exit_signal,
        diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
        stdout_bytes, stderr_bytes, 0, NULL,
        CASE WHEN state = 'running' THEN NULL ELSE 0 END, NULL, NULL
      FROM attempts;
      DROP TABLE attempts;
      ALTER TABLE attempts_with_result RENAME TO attempts;
      CREATE INDEX attempts_by_job_attempt_number ON attempts (job_id, attempt_number);
      CREATE INDEX attempts_by_stdout_artifact ON attempts (stdout_artifact_id);
      CREATE INDEX attempts_by_stderr_artifact ON attempts (stderr_artifact_id);
      CREATE INDEX attempts_by_result_artifact ON attempts (result_artifact_id)
        WHERE result_artifact_id IS NOT NULL;
      CREATE TRIGGER attempts_artifacts_unique
        BEFORE INSERT ON attempts
        WHEN EXISTS (
          SELECT 1 FROM attempts
           WHERE stdout_artifact_id IN (
                   NEW.stdout_artifact_id, NEW.stderr_artifact_id, NEW.result_artifact_id
                 )
              OR stderr_artifact_id IN (
                   NEW.stdout_artifact_id, NEW.stderr_artifact_id, NEW.result_artifact_id
                 )
              OR result_artifact_id IN (
                   NEW.stdout_artifact_id, NEW.stderr_artifact_id, NEW.result_artifact_id
                 )
        )
        BEGIN
          SELECT RAISE(ABORT, 'Artifact identity is already associated');
        END;
      CREATE TRIGGER attempts_identity_immutable
        BEFORE UPDATE OF attempt_id, job_id, attempt_number, ownership_fence,
          claimed_at, output_capture, stdout_artifact_id, stderr_artifact_id,
          result_capture, result_artifact_id
        ON attempts
        BEGIN
          SELECT RAISE(ABORT, 'Attempt identity is immutable');
        END;
      CREATE TRIGGER attempts_terminal_outcome_immutable
        BEFORE UPDATE OF state, finished_at, outcome_code, exit_code,
          exit_signal, diagnostic, stdout_bytes, stderr_bytes,
          result_present, result_bytes, result_sha256
        ON attempts WHEN OLD.state != 'running'
        BEGIN
          SELECT RAISE(ABORT, 'Attempt outcome is immutable');
        END;
      INSERT INTO omqueue_schema_migrations (version, predecessor_version)
        VALUES (10, 9);
      PRAGMA user_version = 10;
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

function removeVersion27TerminationEvidenceSchema(
  database: DatabaseSync,
): void {
  database.exec(`
    ALTER TABLE attempt_unknown_outcomes DROP COLUMN termination_evidence;
    DELETE FROM omqueue_schema_migrations WHERE version = 27;
    PRAGMA user_version = 26;
  `);
}

function removeVersion26JobLabelSchema(database: DatabaseSync): void {
  removeVersion27TerminationEvidenceSchema(database);
  database.exec(`
    DROP TRIGGER jobs_label_immutable;
    ALTER TABLE jobs DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 26;
    PRAGMA user_version = 25;
  `);
}

function removeVersion25ScheduleLabelSchema(database: DatabaseSync): void {
  removeVersion26JobLabelSchema(database);
  database.exec(`
    ALTER TABLE schedule_revisions DROP COLUMN label;
    DELETE FROM omqueue_schema_migrations WHERE version = 25;
    PRAGMA user_version = 24;
  `);
}

function removeVersion24ScheduleOverlapSchema(database: DatabaseSync): void {
  removeVersion25ScheduleLabelSchema(database);
  database.exec(`
    PRAGMA foreign_keys = OFF;
    BEGIN IMMEDIATE;
    DROP TRIGGER schedule_occurrences_overlap_blocker_valid;
    DROP TRIGGER schedule_occurrences_coalescing_valid;
    DROP TRIGGER schedule_occurrences_local_minute_valid;
    DROP TRIGGER schedule_occurrences_immutable;
    DROP TRIGGER jobs_schedule_origin_valid;
    DROP TRIGGER queue_events_occurrence_reference_valid;
    DROP TRIGGER schedules_completion_valid;
    CREATE TABLE schedule_occurrences_v23 (
      occurrence_id TEXT PRIMARY KEY,
      schedule_id TEXT NOT NULL,
      schedule_revision INTEGER NOT NULL CHECK (schedule_revision > 0),
      scheduled_at TEXT NOT NULL,
      accounted_at TEXT NOT NULL,
      time_zone TEXT NOT NULL CHECK (length(time_zone) > 0),
      status TEXT NOT NULL CHECK (status IN ('fired', 'missed')),
      miss_reason TEXT CHECK (
        miss_reason IS NULL OR miss_reason IN (
          'definition_disabled',
          'late_policy_skip',
          'trigger_input_invalid',
          'trigger_input_too_large'
        )
      ),
      lateness_ms INTEGER NOT NULL CHECK (lateness_ms >= 0),
      job_id TEXT UNIQUE,
      local_minute TEXT NOT NULL,
      coalesced_by_fire_once INTEGER NOT NULL DEFAULT 0
        CHECK (coalesced_by_fire_once IN (0, 1)),
      UNIQUE (schedule_id, scheduled_at),
      FOREIGN KEY (schedule_id, schedule_revision)
        REFERENCES schedule_revisions(schedule_id, revision)
        ON DELETE RESTRICT ON UPDATE CASCADE,
      FOREIGN KEY (job_id) REFERENCES jobs(job_id)
        ON DELETE RESTRICT ON UPDATE CASCADE
        DEFERRABLE INITIALLY DEFERRED,
      CHECK (
        (status = 'fired' AND miss_reason IS NULL AND job_id IS NOT NULL) OR
        (status = 'missed' AND miss_reason IS NOT NULL AND job_id IS NULL)
      )
    ) STRICT;
    INSERT INTO schedule_occurrences_v23 (
      occurrence_id, schedule_id, schedule_revision, scheduled_at,
      accounted_at, time_zone, status, miss_reason, lateness_ms, job_id,
      local_minute, coalesced_by_fire_once
    )
    SELECT
      occurrence_id, schedule_id, schedule_revision, scheduled_at,
      accounted_at, time_zone, status, miss_reason, lateness_ms, job_id,
      local_minute, coalesced_by_fire_once
    FROM schedule_occurrences;
    DROP TABLE schedule_occurrences;
    ALTER TABLE schedule_occurrences_v23 RENAME TO schedule_occurrences;
    CREATE INDEX schedule_occurrences_by_schedule
      ON schedule_occurrences (schedule_id, scheduled_at, occurrence_id);
    CREATE UNIQUE INDEX schedule_occurrences_by_local_minute
      ON schedule_occurrences (schedule_id, local_minute, time_zone);
    CREATE TRIGGER jobs_schedule_origin_valid
      BEFORE INSERT ON jobs
      WHEN
        (NEW.schedule_id IS NULL) != (NEW.schedule_revision IS NULL) OR
        (NEW.schedule_id IS NULL) != (NEW.occurrence_id IS NULL) OR
        (NEW.schedule_id IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM schedule_occurrences AS o
           WHERE o.occurrence_id = NEW.occurrence_id
             AND o.schedule_id = NEW.schedule_id
             AND o.schedule_revision = NEW.schedule_revision
             AND o.job_id = NEW.job_id
             AND o.status = 'fired'
        ))
      BEGIN
        SELECT RAISE(ABORT, 'Job Schedule origin is invalid');
      END;
    CREATE TRIGGER queue_events_occurrence_reference_valid
      BEFORE INSERT ON queue_events
      WHEN NEW.occurrence_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM schedule_occurrences AS o
         WHERE o.occurrence_id = NEW.occurrence_id
           AND o.schedule_id = NEW.schedule_id
           AND o.schedule_revision = NEW.schedule_revision
           AND (NEW.job_id IS NULL OR o.job_id = NEW.job_id)
      )
      BEGIN
        SELECT RAISE(ABORT, 'Queue event Occurrence reference is invalid');
      END;
    CREATE TRIGGER schedules_completion_valid
      BEFORE UPDATE OF status, completed_at, completion_occurrence_id
      ON schedules
      WHEN
        (NEW.completed_at IS NULL) != (NEW.completion_occurrence_id IS NULL) OR
        (NEW.completed_at IS NOT NULL AND NEW.status != 'disabled') OR
        (NEW.completion_occurrence_id IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM schedule_occurrences AS o
           WHERE o.occurrence_id = NEW.completion_occurrence_id
             AND o.schedule_id = NEW.schedule_id
        ))
      BEGIN
        SELECT RAISE(ABORT, 'Schedule completion reference is invalid');
      END;
    CREATE TRIGGER schedule_occurrences_local_minute_valid
      BEFORE INSERT ON schedule_occurrences
      WHEN
        length(NEW.local_minute) != 16 OR
        NEW.local_minute NOT GLOB
          '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]'
      BEGIN
        SELECT RAISE(ABORT, 'Schedule Occurrence local minute is invalid');
      END;
    CREATE TRIGGER schedule_occurrences_coalescing_valid
      BEFORE INSERT ON schedule_occurrences
      WHEN NEW.coalesced_by_fire_once = 1 AND (
        NEW.status != 'missed' OR NEW.miss_reason != 'late_policy_skip'
      )
      BEGIN
        SELECT RAISE(ABORT, 'Schedule Occurrence coalescing evidence is invalid');
      END;
    CREATE TRIGGER schedule_occurrences_immutable
      BEFORE UPDATE ON schedule_occurrences
      BEGIN
        SELECT RAISE(ABORT, 'Schedule Occurrence is immutable');
      END;
    DELETE FROM omqueue_schema_migrations WHERE version = 24;
    PRAGMA user_version = 23;
    COMMIT;
    PRAGMA foreign_keys = ON;
  `);
}

function removeVersion23ScheduleFrontierSchema(database: DatabaseSync): void {
  removeVersion24ScheduleOverlapSchema(database);
  database.exec(`
    ALTER TABLE schedules DROP COLUMN accounting_frontier_at;
    DROP TRIGGER schedule_occurrences_coalescing_valid;
    ALTER TABLE schedule_occurrences DROP COLUMN coalesced_by_fire_once;
    DELETE FROM omqueue_schema_migrations WHERE version = 23;
    PRAGMA user_version = 22;
  `);
}

function removeVersion22ManualRetrySchema(database: DatabaseSync): void {
  removeVersion23ScheduleFrontierSchema(database);
  database.exec(`
    DROP TRIGGER manual_retries_history_retained;
    DROP TRIGGER manual_retries_claim_immutable;
    DROP TRIGGER manual_retries_claim_valid;
    DROP TRIGGER manual_retries_binding_immutable;
    DROP INDEX manual_retries_by_job;
    DROP INDEX manual_retries_one_pending_per_job;
    DROP TABLE manual_retries;
    DELETE FROM omqueue_schema_migrations WHERE version = 22;
    PRAGMA user_version = 21;
  `);
}

function removeVersion21WaitingCancellationSchema(
  database: DatabaseSync,
): void {
  removeVersion22ManualRetrySchema(database);
  database.exec(`
    DROP TRIGGER waiting_job_cancellations_history_retained;
    DROP TRIGGER waiting_job_cancellations_immutable;
    DROP TABLE waiting_job_cancellations;
    DELETE FROM omqueue_schema_migrations WHERE version = 21;
    PRAGMA user_version = 20;
  `);
}

function removeVersion20AutomaticRetrySchema(database: DatabaseSync): void {
  removeVersion21WaitingCancellationSchema(database);
  database.exec(`
    DROP TRIGGER automatic_retries_history_retained;
    DROP TRIGGER automatic_retries_claim_immutable;
    DROP TRIGGER automatic_retries_evidence_immutable;
    DROP TRIGGER automatic_retries_attempt_valid;
    DROP INDEX automatic_retries_pending_eligibility;
    DROP INDEX automatic_retries_one_pending_per_job;
    DROP TABLE automatic_retries;
    DELETE FROM omqueue_schema_migrations WHERE version = 20;
    PRAGMA user_version = 19;
  `);
}

function removeVersion19ExecutionTimeoutSchema(database: DatabaseSync): void {
  removeVersion20AutomaticRetrySchema(database);
  database.exec(`
    DROP TRIGGER attempt_execution_timeouts_resolution_immutable;
    DROP TRIGGER attempt_execution_timeouts_association_immutable;
    DROP INDEX attempt_execution_timeouts_requested;
    DROP INDEX attempt_execution_timeouts_pending;
    DROP INDEX attempt_execution_timeouts_by_job;
    DROP TABLE attempt_execution_timeouts;
    DELETE FROM omqueue_schema_migrations WHERE version = 19;
    PRAGMA user_version = 18;
  `);
}

function removeVersion18CancellationSchema(database: DatabaseSync): void {
  removeVersion19ExecutionTimeoutSchema(database);
  database.exec(`
    DROP TRIGGER attempt_cancellations_outcome_immutable;
    DROP TRIGGER attempt_cancellations_association_immutable;
    DROP INDEX attempt_cancellations_pending;
    DROP INDEX attempt_cancellations_by_job;
    DROP TABLE attempt_cancellations;
    DELETE FROM omqueue_schema_migrations WHERE version = 18;
    PRAGMA user_version = 17;
  `);
}

function removeVersion17ArtifactRetentionSchema(database: DatabaseSync): void {
  removeVersion18CancellationSchema(database);
  database.exec(`
    DROP TRIGGER attempt_artifacts_expiration_immutable;
    DROP TRIGGER attempt_artifacts_metadata_immutable;
    DROP INDEX attempt_artifacts_by_expiry;
    DROP TABLE attempt_artifacts;
    DROP TRIGGER attempts_artifact_expiry_immutable;
    DROP INDEX attempts_by_artifact_expiry;
    ALTER TABLE attempts DROP COLUMN artifacts_expire_at;
    DELETE FROM omqueue_schema_migrations WHERE version = 17;
    PRAGMA user_version = 16;
  `);
}

function removeVersion16RecurringSchema(database: DatabaseSync): void {
  removeVersion17ArtifactRetentionSchema(database);
  database.exec(`
    DROP TRIGGER schedule_occurrences_local_minute_valid;
    DROP INDEX schedule_occurrences_by_local_minute;
    DROP TRIGGER schedule_occurrences_immutable;
    ALTER TABLE schedule_occurrences DROP COLUMN local_minute;
    CREATE TRIGGER schedule_occurrences_immutable
      BEFORE UPDATE ON schedule_occurrences
      BEGIN
        SELECT RAISE(ABORT, 'Schedule Occurrence is immutable');
      END;
    DELETE FROM omqueue_schema_migrations WHERE version = 16;
    PRAGMA user_version = 15;
  `);
}

function removeVersion15OccurrenceSchema(database: DatabaseSync): void {
  removeVersion16RecurringSchema(database);
  database.exec(`
    DROP TRIGGER schedules_completion_valid;
    DROP TRIGGER schedules_completion_immutable;
    DROP TRIGGER queue_events_occurrence_reference_valid;
    DROP INDEX queue_events_by_occurrence;
    ALTER TABLE queue_events DROP COLUMN occurrence_id;
    DROP TRIGGER jobs_schedule_origin_valid;
    DROP TRIGGER jobs_snapshot_immutable;
    DROP INDEX jobs_by_occurrence;
    ALTER TABLE jobs DROP COLUMN occurrence_id;
    ALTER TABLE jobs DROP COLUMN schedule_revision;
    ALTER TABLE jobs DROP COLUMN schedule_id;
    CREATE TRIGGER jobs_snapshot_immutable
      BEFORE UPDATE OF
        job_id, definition_id, definition_revision, created_at, queued_at,
        trigger_input_json, definition_snapshot_json
      ON jobs
      BEGIN
        SELECT RAISE(ABORT, 'Job snapshot is immutable');
      END;
    DROP TRIGGER schedule_occurrences_immutable;
    DROP INDEX schedule_occurrences_by_schedule;
    DROP TABLE schedule_occurrences;
    ALTER TABLE schedules DROP COLUMN completion_occurrence_id;
    ALTER TABLE schedules DROP COLUMN completed_at;
    DELETE FROM omqueue_schema_migrations WHERE version = 15;
    PRAGMA user_version = 14;
  `);
}

function removeVersion14ScheduleSchema(database: DatabaseSync): void {
  removeVersion15OccurrenceSchema(database);
  database.exec(`
    DROP TRIGGER queue_events_schedule_reference_valid;
    DROP INDEX queue_events_by_schedule;
    ALTER TABLE queue_events DROP COLUMN schedule_revision;
    ALTER TABLE queue_events DROP COLUMN schedule_id;
    DROP TRIGGER schedule_revisions_immutable;
    DROP INDEX schedule_revisions_by_definition;
    DROP INDEX schedule_revisions_by_schedule;
    DROP TABLE schedule_revisions;
    DROP INDEX schedules_normal_discovery;
    DROP TABLE schedules;
    DELETE FROM omqueue_schema_migrations WHERE version = 14;
  `);
}

async function createVersion11Database(path: string): Promise<void> {
  await createVersion10Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion14ScheduleSchema(database);
    database.exec(`
      DROP TRIGGER attempt_late_terminal_evidence_immutable;
      DROP TABLE attempt_late_terminal_evidence;
      DROP TABLE execution_holds;
      DROP TRIGGER attempt_unknown_outcomes_immutable;
      DROP TABLE attempt_unknown_outcomes;
      DELETE FROM omqueue_schema_migrations WHERE version = 13;
      DROP INDEX attempts_running_lease;
      ALTER TABLE attempts DROP COLUMN lease_heartbeat_at;
      DELETE FROM omqueue_schema_migrations WHERE version = 12;
      PRAGMA user_version = 11;
    `);
  } finally {
    database.close();
  }
}

async function createVersion12Database(path: string): Promise<void> {
  await createVersion11Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion14ScheduleSchema(database);
    database.exec(`
      DROP TRIGGER attempt_late_terminal_evidence_immutable;
      DROP TABLE attempt_late_terminal_evidence;
      DROP TABLE execution_holds;
      DROP TRIGGER attempt_unknown_outcomes_immutable;
      DROP TABLE attempt_unknown_outcomes;
      DELETE FROM omqueue_schema_migrations WHERE version = 13;
      PRAGMA user_version = 12;
    `);
  } finally {
    database.close();
  }
}

async function createVersion13Database(path: string): Promise<void> {
  await createVersion12Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion14ScheduleSchema(database);
    database.exec("PRAGMA user_version = 13");
  } finally {
    database.close();
  }
}

async function createVersion14Database(path: string): Promise<void> {
  await createVersion13Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion15OccurrenceSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion15Database(path: string): Promise<void> {
  await createVersion14Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion16RecurringSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion16Database(path: string): Promise<void> {
  await createVersion15Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion17ArtifactRetentionSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion17Database(path: string): Promise<void> {
  await createVersion16Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion18CancellationSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion18Database(path: string): Promise<void> {
  await createVersion17Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion19ExecutionTimeoutSchema(database);
    database.exec(`
      INSERT INTO jobs (
        job_id, definition_id, definition_revision, state, created_at,
        queued_at, trigger_input_json, definition_snapshot_json,
        schedule_id, schedule_revision, occurrence_id
      ) VALUES (
        'version-18-active-timeout-job', 'version-3-definition', 1, 'running',
        '2026-01-01T00:01:00.000Z', '2026-01-01T00:01:00.000Z', 'null',
        '{"command":{"arguments":[],"executable":"/bin/sh","workingDirectory":"/tmp"},"executionTimeoutMs":9007199254740991,"resourceLimits":{"attemptOutputBytes":2048,"resultArtifactBytes":4096,"triggerInputBytes":1024},"retryPolicy":{"maxAttempts":2},"triggerInputSchema":true}',
        NULL, NULL, NULL
      );
      INSERT INTO attempts (
        attempt_id, job_id, attempt_number, ownership_fence, state,
        claimed_at, output_capture, stdout_artifact_id, stderr_artifact_id,
        result_capture, result_artifact_id, lease_heartbeat_at,
        attempt_output_byte_limit, result_artifact_byte_limit
      ) VALUES (
        'version-18-active-timeout-attempt',
        'version-18-active-timeout-job', 1, 'version-18-timeout-fence',
        'running', '2026-01-01T00:01:01.000Z', 1,
        'version-18-timeout-stdout', 'version-18-timeout-stderr', 1,
        'version-18-timeout-result', '2026-01-01T00:01:01.000Z', 2048, 4096
      );
    `);
  } finally {
    database.close();
  }
}

async function createVersion19Database(path: string): Promise<void> {
  await createVersion18Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion20AutomaticRetrySchema(database);
  } finally {
    database.close();
  }
}

async function createVersion20Database(path: string): Promise<void> {
  await createVersion19Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion21WaitingCancellationSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion21Database(path: string): Promise<void> {
  await createVersion20Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion22ManualRetrySchema(database);
  } finally {
    database.close();
  }
}

async function createVersion22Database(path: string): Promise<void> {
  await createVersion21Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion23ScheduleFrontierSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion23Database(path: string): Promise<void> {
  await createVersion22Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion24ScheduleOverlapSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion24Database(path: string): Promise<void> {
  await createVersion23Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion25ScheduleLabelSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion25Database(path: string): Promise<void> {
  await createVersion24Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion26JobLabelSchema(database);
  } finally {
    database.close();
  }
}

async function createVersion26Database(path: string): Promise<void> {
  await createVersion25Database(path);
  await runQueueMigrationGate(dirname(path));
  const database = new DatabaseSync(path);
  try {
    removeVersion27TerminationEvidenceSchema(database);
  } finally {
    database.close();
  }
}

const supportedSchemaFixtureCreators: readonly ((
  path: string,
) => Promise<void>)[] = [
  async (path) => void (await createVersion1Database(path)),
  createVersion2Database,
  createVersion3Database,
  createVersion4Database,
  createVersion5Database,
  createVersion6Database,
  createVersion7Database,
  createVersion8Database,
  createVersion9Database,
  createVersion10Database,
  createVersion11Database,
  createVersion12Database,
  createVersion13Database,
  createVersion14Database,
  createVersion15Database,
  createVersion16Database,
  createVersion17Database,
  createVersion18Database,
  createVersion19Database,
  createVersion20Database,
  createVersion21Database,
  createVersion22Database,
  createVersion23Database,
  createVersion24Database,
  createVersion25Database,
  createVersion26Database,
];

function inspectDefinitionTables(path: string): {
  readonly definitions: boolean;
  readonly definitionRevisions: boolean;
  readonly queueEvents: boolean;
  readonly definitionStatusColumn: boolean;
  readonly migrationVersions: readonly number[];
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const migrationRows = database
      .prepare("SELECT version FROM omqueue_schema_migrations ORDER BY version")
      .all() as unknown as ReadonlyArray<{ readonly version: number }>;
    const definitionColumns = tableExists(database, "definitions")
      ? (
          database
            .prepare("PRAGMA table_info(definitions)")
            .all() as unknown as ReadonlyArray<{
            readonly name: string;
          }>
        ).map((column) => column.name)
      : [];
    return {
      definitions: tableExists(database, "definitions"),
      definitionRevisions: tableExists(database, "definition_revisions"),
      queueEvents: tableExists(database, "queue_events"),
      definitionStatusColumn: definitionColumns.includes("status"),
      migrationVersions: migrationRows.map((row) => row.version),
    };
  } finally {
    database.close();
  }
}

function inspectTriggerSchema(path: string): {
  readonly jobs: boolean;
  readonly bindings: boolean;
  readonly queueEventJobColumn: boolean;
  readonly definitions: number;
  readonly definitionEvents: number;
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const queueEventColumns = (
      database
        .prepare("PRAGMA table_info(queue_events)")
        .all() as unknown as ReadonlyArray<{ readonly name: string }>
    ).map((column) => column.name);
    const count = (table: string): number =>
      (
        database.prepare(`SELECT count(*) AS count FROM ${table}`).get() as {
          readonly count: number;
        }
      ).count;
    return {
      jobs: tableExists(database, "jobs"),
      bindings: tableExists(database, "trigger_idempotency_bindings"),
      queueEventJobColumn: queueEventColumns.includes("job_id"),
      definitions: count("definitions"),
      definitionEvents: count("queue_events"),
    };
  } finally {
    database.close();
  }
}

function inspectEventCatchUpSchema(path: string): {
  readonly retentionIndex: boolean;
  readonly immutableTrigger: boolean;
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const exists = (type: "index" | "trigger", name: string): boolean =>
      database
        .prepare("SELECT 1 FROM sqlite_schema WHERE type = ? AND name = ?")
        .get(type, name) !== undefined;
    return {
      retentionIndex: exists("index", "queue_events_by_retention"),
      immutableTrigger: exists("trigger", "queue_events_immutable"),
    };
  } finally {
    database.close();
  }
}

function inspectAttemptSchema(path: string): {
  readonly attempts: boolean;
  readonly byJobAttemptNumber: boolean;
  readonly identityImmutable: boolean;
  readonly terminalOutcomeImmutable: boolean;
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const exists = (
      type: "table" | "index" | "trigger",
      name: string,
    ): boolean =>
      database
        .prepare("SELECT 1 FROM sqlite_schema WHERE type = ? AND name = ?")
        .get(type, name) !== undefined;
    return {
      attempts: exists("table", "attempts"),
      byJobAttemptNumber: exists("index", "attempts_by_job_attempt_number"),
      identityImmutable: exists("trigger", "attempts_identity_immutable"),
      terminalOutcomeImmutable: exists(
        "trigger",
        "attempts_terminal_outcome_immutable",
      ),
    };
  } finally {
    database.close();
  }
}

function inspectOutputSchema(path: string): {
  readonly outputColumns: boolean;
  readonly stdoutIndex: boolean;
  readonly stderrIndex: boolean;
  readonly associationUnique: boolean;
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const columns = tableExists(database, "attempts")
      ? (
          database
            .prepare("PRAGMA table_info(attempts)")
            .all() as unknown as ReadonlyArray<{ readonly name: string }>
        ).map((column) => column.name)
      : [];
    const schemaObjectExists = (
      type: "index" | "trigger",
      name: string,
    ): boolean =>
      database
        .prepare("SELECT 1 FROM sqlite_schema WHERE type = ? AND name = ?")
        .get(type, name) !== undefined;
    return {
      outputColumns: [
        "output_capture",
        "stdout_artifact_id",
        "stderr_artifact_id",
        "stdout_bytes",
        "stderr_bytes",
      ].every((column) => columns.includes(column)),
      stdoutIndex: schemaObjectExists("index", "attempts_by_stdout_artifact"),
      stderrIndex: schemaObjectExists("index", "attempts_by_stderr_artifact"),
      associationUnique:
        schemaObjectExists("trigger", "attempts_output_artifacts_unique") ||
        schemaObjectExists("trigger", "attempts_artifacts_unique"),
    };
  } finally {
    database.close();
  }
}

function inspectResultSchema(path: string): {
  readonly resultColumns: boolean;
  readonly resultIndex: boolean;
  readonly associationUnique: boolean;
} {
  const database = new DatabaseSync(path, { readOnly: true });
  try {
    const columns = tableExists(database, "attempts")
      ? (
          database
            .prepare("PRAGMA table_info(attempts)")
            .all() as unknown as ReadonlyArray<{ readonly name: string }>
        ).map((column) => column.name)
      : [];
    const exists = (type: "index" | "trigger", name: string): boolean =>
      database
        .prepare("SELECT 1 FROM sqlite_schema WHERE type = ? AND name = ?")
        .get(type, name) !== undefined;
    return {
      resultColumns: [
        "result_capture",
        "result_artifact_id",
        "result_present",
        "result_bytes",
        "result_sha256",
      ].every((column) => columns.includes(column)),
      resultIndex: exists("index", "attempts_by_result_artifact"),
      associationUnique: exists("trigger", "attempts_artifacts_unique"),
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

test("Job and Schedule Label schema migrates from every supported existing origin", async (t) => {
  assert.equal(
    supportedSchemaFixtureCreators.length,
    CURRENT_QUEUE_SCHEMA_VERSION - OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
  );
  for (const [
    index,
    createFixture,
  ] of supportedSchemaFixtureCreators.entries()) {
    const origin = index + OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION;
    await t.test(`schema version ${origin}`, async (t) => {
      const installation = await createInstallation();
      t.after(async () => {
        await settleAttemptTemporaryDirectories(installation.root);
        await rm(installation.root, { recursive: true, force: true });
      });
      await createFixture(installation.databasePath);

      const migration = await runQueueMigrationGate(installation.stateRoot);
      assert.equal(migration.migratedFrom, origin);
      assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
      assert.equal(inspectDatabase(installation.backupPath).version, origin);
      const migrated = new DatabaseSync(installation.databasePath, {
        readOnly: true,
      });
      try {
        const columns = (table: "jobs" | "schedule_revisions") =>
          (
            migrated.prepare(`PRAGMA table_info(${table})`).all() as {
              readonly name: string;
            }[]
          ).map(({ name }) => name);
        assert.equal(columns("schedule_revisions").includes("label"), true);
        assert.equal(columns("jobs").includes("label"), true);
      } finally {
        migrated.close();
      }
    });
  }
});

test("fresh initialization and repeated attached startup are idempotent", async (t) => {
  const installation = await createInstallation();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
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
        toVersion: 3,
      },
      {
        fromVersion: 3,
        toVersion: 4,
      },
      {
        fromVersion: 4,
        toVersion: 5,
      },
      {
        fromVersion: 5,
        toVersion: 6,
      },
      {
        fromVersion: 6,
        toVersion: 7,
      },
      {
        fromVersion: 7,
        toVersion: 8,
      },
      {
        fromVersion: 8,
        toVersion: 9,
      },
      {
        fromVersion: 9,
        toVersion: 10,
      },
      {
        fromVersion: 10,
        toVersion: 11,
      },
      {
        fromVersion: 11,
        toVersion: 12,
      },
      {
        fromVersion: 12,
        toVersion: 13,
      },
      {
        fromVersion: 13,
        toVersion: 14,
      },
      {
        fromVersion: 14,
        toVersion: 15,
      },
      {
        fromVersion: 15,
        toVersion: 16,
      },
      {
        fromVersion: 16,
        toVersion: 17,
      },
      {
        fromVersion: 17,
        toVersion: 18,
      },
      {
        fromVersion: 18,
        toVersion: 19,
      },
      {
        fromVersion: 19,
        toVersion: 20,
      },
      {
        fromVersion: 20,
        toVersion: 21,
      },
      {
        fromVersion: 21,
        toVersion: 22,
      },
      {
        fromVersion: 22,
        toVersion: 23,
      },
      {
        fromVersion: 23,
        toVersion: 24,
      },
      {
        fromVersion: 24,
        toVersion: 25,
      },
      {
        fromVersion: 25,
        toVersion: 26,
      },
      {
        fromVersion: 26,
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
  assert.deepEqual(inspectTriggerSchema(installation.databasePath), {
    jobs: true,
    bindings: true,
    queueEventJobColumn: true,
    definitions: 0,
    definitionEvents: 0,
  });
  assert.deepEqual(inspectEventCatchUpSchema(installation.databasePath), {
    retentionIndex: true,
    immutableTrigger: true,
  });
  assert.deepEqual(inspectAttemptSchema(installation.databasePath), {
    attempts: true,
    byJobAttemptNumber: true,
    identityImmutable: true,
    terminalOutcomeImmutable: true,
  });
  assert.deepEqual(inspectOutputSchema(installation.databasePath), {
    outputColumns: true,
    stdoutIndex: true,
    stderrIndex: true,
    associationUnique: true,
  });
  assert.deepEqual(inspectResultSchema(installation.databasePath), {
    resultColumns: true,
    resultIndex: true,
    associationUnique: true,
  });
  const freshDatabase = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(freshDatabase, "automatic_retries"), true);
  } finally {
    freshDatabase.close();
  }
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
    await settleAttemptTemporaryDirectories(installation.root);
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

test("schema version 2 databases upgrade to immutable Definition and Job state schema", async (t) => {
  const installation = await createInstallation();
  await createVersion2Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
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
    definitionStatusColumn: true,
    migrationVersions: [
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
      22, 23, 24, 25, 26, 27,
    ],
  });
});

test("schema version 3 databases upgrade to durable Definition status", async (t) => {
  const installation = await createInstallation();
  await createVersion3Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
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
    definitionStatusColumn: true,
    migrationVersions: [
      1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
      22, 23, 24, 25, 26, 27,
    ],
  });
  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const row = migrated
      .prepare(
        "SELECT current_revision, status FROM definitions WHERE definition_id = ?",
      )
      .get("version-3-definition") as {
      readonly current_revision: number;
      readonly status: string;
    };
    assert.deepEqual(
      { current_revision: row.current_revision, status: row.status },
      { current_revision: 1, status: "disabled" },
    );
  } finally {
    migrated.close();
  }
});

test("populated schema version 4 upgrades to Trigger state without rewriting durable Definition history", async (t) => {
  const installation = await createInstallation();
  await createVersion4Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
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
  assert.deepEqual(inspectTriggerSchema(installation.databasePath), {
    jobs: true,
    bindings: true,
    queueEventJobColumn: true,
    definitions: 1,
    definitionEvents: 1,
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: 4,
    integrity: "ok",
    fixtureRows: [],
  });
  assert.deepEqual(inspectTriggerSchema(installation.backupPath), {
    jobs: false,
    bindings: false,
    queueEventJobColumn: false,
    definitions: 1,
    definitionEvents: 1,
  });
});

test("populated schema version 5 gains archived lifecycle without changing Definitions, Jobs, or events", async (t) => {
  const installation = await createInstallation();
  await createVersion5Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  await stopDaemon(daemon);

  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const columns = (
      migrated
        .prepare("PRAGMA table_info(definitions)")
        .all() as unknown as ReadonlyArray<{ readonly name: string }>
    ).map((column) => column.name);
    assert.equal(columns.includes("archived_at"), true);
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            "SELECT current_revision, status, archived_at FROM definitions WHERE definition_id = ?",
          )
          .get("version-3-definition") as Record<string, unknown>),
      },
      { current_revision: 1, status: "enabled", archived_at: null },
    );
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            "SELECT job_id, state, trigger_input_json FROM jobs WHERE job_id = ?",
          )
          .get("version-5-job") as Record<string, unknown>),
      },
      {
        job_id: "version-5-job",
        state: "retry_wait",
        trigger_input_json: '{"fixture":true}',
      },
    );
    assert.equal(
      (
        migrated
          .prepare("SELECT count(*) AS count FROM queue_events")
          .get() as { readonly count: number }
      ).count,
      2,
    );
    assert.deepEqual(
      (
        migrated
          .prepare(
            "SELECT version FROM omqueue_schema_migrations ORDER BY version",
          )
          .all() as unknown as ReadonlyArray<{ readonly version: number }>
      ).map((row) => row.version),
      [
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
        21, 22, 23, 24, 25, 26, 27,
      ],
    );
  } finally {
    migrated.close();
  }

  assert.equal(inspectDatabase(installation.backupPath).version, 5);
  const backup = new DatabaseSync(installation.backupPath, { readOnly: true });
  try {
    const columns = (
      backup
        .prepare("PRAGMA table_info(definitions)")
        .all() as unknown as ReadonlyArray<{ readonly name: string }>
    ).map((column) => column.name);
    assert.equal(columns.includes("archived_at"), false);
    assert.equal(
      (
        backup.prepare("SELECT count(*) AS count FROM jobs").get() as {
          readonly count: number;
        }
      ).count,
      1,
    );
  } finally {
    backup.close();
  }
});

test("populated schema version 6 gains Queue event catch-up indexes without changing history", async (t) => {
  const installation = await createInstallation();
  await createVersion6Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  await stopDaemon(daemon);

  assert.equal(
    inspectDatabase(installation.databasePath).version,
    CURRENT_QUEUE_SCHEMA_VERSION,
  );
  assert.deepEqual(inspectEventCatchUpSchema(installation.databasePath), {
    retentionIndex: true,
    immutableTrigger: true,
  });
  assert.deepEqual(inspectTriggerSchema(installation.databasePath), {
    jobs: true,
    bindings: true,
    queueEventJobColumn: true,
    definitions: 1,
    definitionEvents: 2,
  });
  assert.equal(inspectDatabase(installation.backupPath).version, 6);
  assert.deepEqual(inspectEventCatchUpSchema(installation.backupPath), {
    retentionIndex: false,
    immutableTrigger: false,
  });
});

test("populated schema version 7 gains immutable Attempt history without changing earlier data", async (t) => {
  const installation = await createInstallation();
  await createVersion7Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  await stopDaemon(daemon);

  assert.equal(
    inspectDatabase(installation.databasePath).version,
    CURRENT_QUEUE_SCHEMA_VERSION,
  );
  assert.deepEqual(inspectAttemptSchema(installation.databasePath), {
    attempts: true,
    byJobAttemptNumber: true,
    identityImmutable: true,
    terminalOutcomeImmutable: true,
  });
  assert.equal(inspectDatabase(installation.backupPath).version, 7);
  assert.deepEqual(inspectAttemptSchema(installation.backupPath), {
    attempts: false,
    byJobAttemptNumber: false,
    identityImmutable: false,
    terminalOutcomeImmutable: false,
  });
});

test("populated schema version 8 gains fenced Output metadata without rewriting Attempt history", async (t) => {
  const installation = await createInstallation();
  await createVersion8Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  const migratedInspection = await requestQueueJobInspect(
    installation.env,
    "version-5-job",
  );
  await stopDaemon(daemon);

  assert.equal(migratedInspection.job.state, "succeeded");
  assert.equal(migratedInspection.attempts[0]?.output.stdout.totalBytes, 0);
  assert.equal(migratedInspection.attempts[0]?.output.stderr.totalBytes, 0);
  assert.equal(migratedInspection.attempts[0]?.result, null);
  assert.equal(
    JSON.stringify(migratedInspection).includes(installation.root),
    false,
  );
  assert.equal(
    inspectDatabase(installation.databasePath).version,
    CURRENT_QUEUE_SCHEMA_VERSION,
  );
  assert.deepEqual(inspectOutputSchema(installation.databasePath), {
    outputColumns: true,
    stdoutIndex: true,
    stderrIndex: true,
    associationUnique: true,
  });
  assert.deepEqual(inspectResultSchema(installation.databasePath), {
    resultColumns: true,
    resultIndex: true,
    associationUnique: true,
  });
  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const attempt = migrated
      .prepare(
        `
        SELECT attempt_id, state, output_capture, stdout_artifact_id,
               stderr_artifact_id, stdout_bytes, stderr_bytes
          FROM attempts
         WHERE attempt_id = 'version-8-attempt'
      `,
      )
      .get() as Record<string, unknown>;
    assert.equal(attempt.attempt_id, "version-8-attempt");
    assert.equal(attempt.state, "succeeded");
    assert.equal(attempt.output_capture, 0);
    assert.equal(typeof attempt.stdout_artifact_id, "string");
    assert.equal(typeof attempt.stderr_artifact_id, "string");
    assert.notEqual(attempt.stdout_artifact_id, attempt.stderr_artifact_id);
    assert.equal(attempt.stdout_bytes, 0);
    assert.equal(attempt.stderr_bytes, 0);
  } finally {
    migrated.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 8);
  assert.deepEqual(inspectOutputSchema(installation.backupPath), {
    outputColumns: false,
    stdoutIndex: false,
    stderrIndex: false,
    associationUnique: false,
  });
  assert.deepEqual(inspectResultSchema(installation.backupPath), {
    resultColumns: false,
    resultIndex: false,
    associationUnique: false,
  });
});

test("populated schema version 9 gains optional Result metadata without rewriting Attempt outcomes", async (t) => {
  const installation = await createInstallation();
  await createVersion9Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const daemon = startDaemon(installation);
  await waitForSocket(installation, daemon);
  const inspection = await requestQueueJobInspect(
    installation.env,
    "version-5-job",
  );
  await stopDaemon(daemon);

  assert.equal(inspection.job.state, "succeeded");
  assert.equal(inspection.attempts[0]?.outcome?.code, "COMMAND_SUCCEEDED");
  assert.equal(inspection.attempts[0]?.result, null);
  assert.deepEqual(inspectResultSchema(installation.databasePath), {
    resultColumns: true,
    resultIndex: true,
    associationUnique: true,
  });
  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            `SELECT attempt_id, result_capture, result_artifact_id,
                    result_present, result_bytes, result_sha256
               FROM attempts WHERE attempt_id = 'version-8-attempt'`,
          )
          .get() as Record<string, unknown>),
      },
      {
        attempt_id: "version-8-attempt",
        result_capture: 0,
        result_artifact_id: null,
        result_present: 0,
        result_bytes: null,
        result_sha256: null,
      },
    );
  } finally {
    migrated.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 9);
  assert.deepEqual(inspectOutputSchema(installation.backupPath), {
    outputColumns: true,
    stdoutIndex: true,
    stderrIndex: true,
    associationUnique: true,
  });
  assert.deepEqual(inspectResultSchema(installation.backupPath), {
    resultColumns: false,
    resultIndex: false,
    associationUnique: false,
  });
});

test("populated schema version 10 gains immutable resource-limit outcomes without rewriting Attempt history", async (t) => {
  const installation = await createInstallation();
  await createVersion10Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 10);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 10);

  const migrated = new DatabaseSync(installation.databasePath);
  try {
    const original = migrated
      .prepare(
        "SELECT attempt_id, state, outcome_code FROM attempts WHERE attempt_id = 'version-8-attempt'",
      )
      .get() as Record<string, unknown>;
    assert.deepEqual(
      { ...original },
      {
        attempt_id: "version-8-attempt",
        state: "succeeded",
        outcome_code: "COMMAND_SUCCEEDED",
      },
    );
    const schema = migrated
      .prepare(
        "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'attempts'",
      )
      .get() as { readonly sql: string };
    assert.match(schema.sql, /OUTPUT_LIMIT_EXCEEDED/u);
    assert.match(schema.sql, /RESULT_LIMIT_EXCEEDED/u);

    assert.throws(
      () =>
        migrated
          .prepare(
            `INSERT INTO attempts (
               attempt_id, job_id, attempt_number, ownership_fence, state,
               claimed_at, finished_at, outcome_code, exit_code, exit_signal,
               diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
               stdout_bytes, stderr_bytes, result_capture, result_artifact_id,
               result_present, result_bytes, result_sha256,
               attempt_output_byte_limit, result_artifact_byte_limit
             ) VALUES (
               'invalid-result-limit', 'version-5-job', 2, 'resource-fence', 'failed',
               '2026-01-01T00:00:05.000Z', '2026-01-01T00:00:06.000Z',
               'RESULT_LIMIT_EXCEEDED', 0, NULL, 'Result limit exceeded.',
               1, 'resource-stdout', 'resource-stderr', 0, 0,
               1, 'resource-result', 1, 1, lower(hex(zeroblob(32))), 8, 8
             )`,
          )
          .run(),
      /CHECK constraint failed/u,
    );
    migrated
      .prepare(
        `INSERT INTO attempts (
           attempt_id, job_id, attempt_number, ownership_fence, state,
           claimed_at, finished_at, outcome_code, exit_code, exit_signal,
           diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
           stdout_bytes, stderr_bytes, result_capture, result_artifact_id,
           result_present, result_bytes, result_sha256,
           attempt_output_byte_limit, result_artifact_byte_limit
         ) VALUES (
           'output-limit-attempt', 'version-5-job', 2, 'resource-fence', 'failed',
           '2026-01-01T00:00:05.000Z', '2026-01-01T00:00:06.000Z',
           'OUTPUT_LIMIT_EXCEEDED', NULL, 'SIGKILL', 'Output limit exceeded.',
           1, 'resource-stdout', 'resource-stderr', 8, 0,
           0, NULL, 0, NULL, NULL, 8, 8
         )`,
      )
      .run();
    assert.equal(
      (
        migrated
          .prepare(
            "SELECT outcome_code FROM attempts WHERE attempt_id = 'output-limit-attempt'",
          )
          .get() as { readonly outcome_code: string }
      ).outcome_code,
      "OUTPUT_LIMIT_EXCEEDED",
    );
  } finally {
    migrated.close();
  }
});

test("populated schema version 11 gains durable Attempt leases without rewriting history", async (t) => {
  const installation = await createInstallation();
  await createVersion11Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const before = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  let original: Record<string, unknown>;
  try {
    original = {
      ...(before
        .prepare(
          "SELECT attempt_id, job_id, state, outcome_code FROM attempts WHERE attempt_id = 'version-8-attempt'",
        )
        .get() as Record<string, unknown>),
    };
  } finally {
    before.close();
  }

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 11);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 11);

  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            "SELECT attempt_id, job_id, state, outcome_code FROM attempts WHERE attempt_id = 'version-8-attempt'",
          )
          .get() as Record<string, unknown>),
      },
      original,
    );
    const columns = (
      migrated.prepare("PRAGMA table_info(attempts)").all() as unknown as {
        readonly name: string;
      }[]
    ).map((column) => column.name);
    assert.ok(columns.includes("lease_heartbeat_at"));
    assert.equal(
      (
        migrated
          .prepare(
            "SELECT lease_heartbeat_at AS heartbeat FROM attempts WHERE attempt_id = 'version-8-attempt'",
          )
          .get() as { readonly heartbeat: string | null }
      ).heartbeat,
      null,
    );
    assert.ok(
      migrated
        .prepare(
          "SELECT name FROM sqlite_schema WHERE type = 'index' AND name = 'attempts_running_lease'",
        )
        .get() !== undefined,
    );
  } finally {
    migrated.close();
  }
});

test("populated schema version 12 gains immutable unknown outcomes and Execution holds without rewriting history", async (t) => {
  const installation = await createInstallation();
  await createVersion12Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const before = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  const attemptBefore = before
    .prepare("SELECT attempt_id, state, outcome_code FROM attempts")
    .get() as Record<string, unknown>;
  before.close();

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 12);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 12);
  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      migrated
        .prepare("SELECT attempt_id, state, outcome_code FROM attempts")
        .get(),
      attemptBefore,
    );
    assert.equal(tableExists(migrated, "attempt_unknown_outcomes"), true);
    assert.equal(tableExists(migrated, "execution_holds"), true);
    assert.equal(tableExists(migrated, "attempt_late_terminal_evidence"), true);
  } finally {
    migrated.close();
  }
});

test("populated schema version 15 gains immutable local-minute and DST identity without rewriting Occurrences", async (t) => {
  const installation = await createInstallation();
  await createVersion15Database(installation.databasePath);
  const version15 = new DatabaseSync(installation.databasePath);
  try {
    version15.exec(`
      INSERT INTO schedules (
        schedule_id, current_revision, status, created_at, updated_at,
        archived_at, completed_at, completion_occurrence_id
      ) VALUES (
        'preserved-recurring-schedule', 1, 'enabled',
        '2026-11-01T05:00:00.000Z', '2026-11-01T05:00:00.000Z',
        NULL, NULL, NULL
      );
      INSERT INTO schedule_revisions (
        schedule_id, revision, created_at, definition_id, trigger_input_json,
        time_zone, schedule_kind, at_utc, cron, late_policy,
        schedule_snapshot_hash
      ) VALUES (
        'preserved-recurring-schedule', 1, '2026-11-01T05:00:00.000Z',
        'version-3-definition', 'null', 'America/New_York', 'cron',
        NULL, '30 1 * * *', 'skip',
        'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
      );
      INSERT INTO schedule_occurrences (
        occurrence_id, schedule_id, schedule_revision, scheduled_at,
        accounted_at, time_zone, status, miss_reason, lateness_ms, job_id
      ) VALUES (
        'preserved-occurrence', 'preserved-recurring-schedule', 1,
        '2026-11-01T05:30:00.000Z', '2026-11-01T05:30:10.000Z',
        'America/New_York', 'missed', 'definition_disabled', 0, NULL
      );
    `);
  } finally {
    version15.close();
  }
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 15);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 15);
  const migrated = new DatabaseSync(installation.databasePath);
  try {
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            `SELECT occurrence_id, scheduled_at, local_minute, time_zone,
                    schedule_revision, status, miss_reason
               FROM schedule_occurrences
              WHERE occurrence_id = 'preserved-occurrence'`,
          )
          .get() as Record<string, unknown>),
      },
      {
        occurrence_id: "preserved-occurrence",
        scheduled_at: "2026-11-01T05:30:00.000Z",
        local_minute: "2026-11-01T01:30",
        time_zone: "America/New_York",
        schedule_revision: 1,
        status: "missed",
        miss_reason: "definition_disabled",
      },
    );
    assert.throws(
      () =>
        migrated
          .prepare(
            "UPDATE schedule_occurrences SET local_minute = local_minute WHERE occurrence_id = 'preserved-occurrence'",
          )
          .run(),
      /Schedule Occurrence is immutable/u,
    );
    assert.ok(
      migrated
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = 'schedule_occurrences_by_local_minute'",
        )
        .get() !== undefined,
    );
  } finally {
    migrated.close();
  }
});

test("schema version 16 gains durable artifact retention metadata without rewriting history", async (t) => {
  const installation = await createInstallation();
  await createVersion16Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 16);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const attemptColumns = (
      database.prepare("PRAGMA table_info(attempts)").all() as unknown as {
        readonly name: string;
      }[]
    ).map((column) => column.name);
    assert.equal(attemptColumns.includes("artifacts_expire_at"), true);
    assert.equal(tableExists(database, "attempt_artifacts"), true);
    assert.equal(
      (
        database
          .prepare("SELECT count(*) AS count FROM trigger_idempotency_bindings")
          .get() as { readonly count: number }
      ).count,
      1,
    );
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 16);
});

test("schema version 17 gains durable active Cancellation requests without rewriting history", async (t) => {
  const installation = await createInstallation();
  await createVersion17Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 17);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(database, "attempt_cancellations"), true);
    assert.equal(
      (
        database
          .prepare("SELECT count(*) AS count FROM trigger_idempotency_bindings")
          .get() as { readonly count: number }
      ).count,
      1,
    );
    assert.ok(
      database
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'attempt_cancellations_outcome_immutable'",
        )
        .get() !== undefined,
    );
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 17);
});

test("populated schema version 18 gains durable Execution-timeout intent without rewriting history", async (t) => {
  const installation = await createInstallation();
  await createVersion18Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 18);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(database, "attempt_execution_timeouts"), true);
    assert.equal(
      (
        database.prepare("SELECT count(*) AS count FROM attempts").get() as {
          readonly count: number;
        }
      ).count,
      2,
    );
    assert.deepEqual(
      {
        ...(database
          .prepare(
            `
            SELECT attempt_id, timeout_ms, started_at, disposition
              FROM attempt_execution_timeouts
          `,
          )
          .get() as Record<string, unknown>),
      },
      {
        attempt_id: "version-18-active-timeout-attempt",
        timeout_ms: Number.MAX_SAFE_INTEGER,
        started_at: "2026-01-01T00:01:01.000Z",
        disposition: "pending",
      },
    );
    assert.equal(
      (
        database
          .prepare("SELECT count(*) AS count FROM trigger_idempotency_bindings")
          .get() as { readonly count: number }
      ).count,
      1,
    );
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 18);
});

test("populated schema version 19 gains durable automatic Retry evidence without rewriting history", async (t) => {
  const installation = await createInstallation();
  await createVersion19Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const before = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  let jobsBefore: readonly Record<string, unknown>[];
  let attemptsBefore: readonly Record<string, unknown>[];
  try {
    jobsBefore = before
      .prepare(
        "SELECT job_id, state, definition_snapshot_json FROM jobs ORDER BY job_id",
      )
      .all() as unknown as readonly Record<string, unknown>[];
    attemptsBefore = before
      .prepare(
        "SELECT attempt_id, job_id, attempt_number, state, outcome_code FROM attempts ORDER BY attempt_id",
      )
      .all() as unknown as readonly Record<string, unknown>[];
  } finally {
    before.close();
  }

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 19);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      database
        .prepare(
          "SELECT job_id, state, definition_snapshot_json FROM jobs ORDER BY job_id",
        )
        .all(),
      jobsBefore,
    );
    assert.deepEqual(
      database
        .prepare(
          "SELECT attempt_id, job_id, attempt_number, state, outcome_code FROM attempts ORDER BY attempt_id",
        )
        .all(),
      attemptsBefore,
    );
    assert.equal(tableExists(database, "automatic_retries"), true);
    assert.equal(
      (
        database
          .prepare("SELECT count(*) AS count FROM automatic_retries")
          .get() as { readonly count: number }
      ).count,
      0,
    );
    for (const name of [
      "automatic_retries_one_pending_per_job",
      "automatic_retries_pending_eligibility",
      "automatic_retries_attempt_valid",
      "automatic_retries_evidence_immutable",
      "automatic_retries_claim_immutable",
      "automatic_retries_history_retained",
    ]) {
      assert.ok(
        database
          .prepare("SELECT 1 FROM sqlite_schema WHERE name = ?")
          .get(name) !== undefined,
      );
    }
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 19);
});

test("populated schema version 20 gains waiting-Job Cancellation evidence without rewriting history", async (t) => {
  const installation = await createInstallation();
  await createVersion20Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const before = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  let jobsBefore: readonly Record<string, unknown>[];
  let attemptsBefore: readonly Record<string, unknown>[];
  let eventsBefore: readonly Record<string, unknown>[];
  try {
    jobsBefore = before.prepare("SELECT * FROM jobs ORDER BY job_id").all();
    attemptsBefore = before
      .prepare("SELECT * FROM attempts ORDER BY attempt_id")
      .all();
    eventsBefore = before
      .prepare("SELECT * FROM queue_events ORDER BY event_id")
      .all();
  } finally {
    before.close();
  }

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 20);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      database
        .prepare("SELECT * FROM jobs ORDER BY job_id")
        .all()
        .map((job) => ({ ...job })),
      jobsBefore.map((job) => ({ ...job, label: null })),
    );
    assert.deepEqual(
      database.prepare("SELECT * FROM attempts ORDER BY attempt_id").all(),
      attemptsBefore,
    );
    assert.deepEqual(
      database.prepare("SELECT * FROM queue_events ORDER BY event_id").all(),
      eventsBefore,
    );
    assert.equal(tableExists(database, "waiting_job_cancellations"), true);
    assert.equal(
      (
        database
          .prepare("SELECT count(*) AS count FROM waiting_job_cancellations")
          .get() as { readonly count: number }
      ).count,
      0,
    );
    for (const name of [
      "waiting_job_cancellations_immutable",
      "waiting_job_cancellations_history_retained",
    ]) {
      assert.ok(
        database
          .prepare("SELECT 1 FROM sqlite_schema WHERE name = ?")
          .get(name) !== undefined,
      );
    }
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 20);
});

test("a failed schema version 20 waiting-Job Cancellation migration rolls back its complete evidence schema", async (t) => {
  const installation = await createInstallation();
  await createVersion20Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 21) {
          throw new Error(
            "deterministic waiting-Job Cancellation migration failure",
          );
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(database, "waiting_job_cancellations"), false);
    assert.equal(inspectDatabase(installation.databasePath).version, 20);
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 20);
});

test("a failed schema version 19 automatic Retry migration rolls back its complete evidence schema", async (t) => {
  const installation = await createInstallation();
  await createVersion19Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 20) {
          throw new Error("deterministic automatic Retry migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(database, "automatic_retries"), false);
    assert.equal(inspectDatabase(installation.databasePath).version, 19);
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 19);
});

test("a failed schema version 18 Execution-timeout migration rolls back its complete intent schema", async (t) => {
  const installation = await createInstallation();
  await createVersion18Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 19) {
          throw new Error("deterministic Execution-timeout migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(database, "attempt_execution_timeouts"), false);
    assert.equal(inspectDatabase(installation.databasePath).version, 18);
  } finally {
    database.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 18);
});

test("a failed schema version 17 Cancellation migration rolls back its complete request schema", async (t) => {
  const installation = await createInstallation();
  await createVersion17Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 18) {
          throw new Error(
            "deterministic active Cancellation migration failure",
          );
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(database, "attempt_cancellations"), false);
    assert.equal(inspectDatabase(installation.databasePath).version, 17);
  } finally {
    database.close();
  }
});

test("a failed schema version 16 artifact-retention migration rolls back its complete metadata schema", async (t) => {
  const installation = await createInstallation();
  await createVersion16Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 17) {
          throw new Error("deterministic artifact retention migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  const database = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const columns = (
      database.prepare("PRAGMA table_info(attempts)").all() as unknown as {
        readonly name: string;
      }[]
    ).map((column) => column.name);
    assert.equal(columns.includes("artifacts_expire_at"), false);
    assert.equal(tableExists(database, "attempt_artifacts"), false);
    assert.equal(inspectDatabase(installation.databasePath).version, 16);
  } finally {
    database.close();
  }
});

test("a failed schema version 15 recurring-Occurrence migration rolls back the local-minute representation", async (t) => {
  const installation = await createInstallation();
  await createVersion15Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 16) {
          throw new Error(
            "deterministic recurring Occurrence migration failure",
          );
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 15);
  assert.equal(inspectDatabase(installation.backupPath).version, 15);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const occurrenceColumns = (
      rolledBack
        .prepare("PRAGMA table_info(schedule_occurrences)")
        .all() as unknown as readonly { readonly name: string }[]
    ).map(({ name }) => name);
    assert.equal(occurrenceColumns.includes("local_minute"), false);
  } finally {
    rolledBack.close();
  }
});

test("schema version 14 gains immutable Occurrences, completed Schedules, and origin references", async (t) => {
  const installation = await createInstallation();
  await createVersion14Database(installation.databasePath);
  const version14 = new DatabaseSync(installation.databasePath);
  try {
    version14.exec(`
      INSERT INTO schedules (
        schedule_id, current_revision, status, created_at, updated_at, archived_at
      ) VALUES (
        'preserved-schedule', 1, 'disabled',
        '2026-08-01T00:00:00.000Z', '2026-08-01T00:00:00.000Z', NULL
      );
      INSERT INTO schedule_revisions (
        schedule_id, revision, created_at, definition_id, trigger_input_json,
        time_zone, schedule_kind, at_utc, cron, late_policy,
        schedule_snapshot_hash
      ) VALUES (
        'preserved-schedule', 1, '2026-08-01T00:00:00.000Z',
        'version-3-definition', 'null', 'UTC', 'at',
        '2026-08-02T00:00:00.000Z', NULL, 'skip',
        'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
      );
    `);
  } finally {
    version14.close();
  }
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 14);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 14);
  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(migrated, "schedule_occurrences"), true);
    assert.deepEqual(
      migrated
        .prepare(
          "SELECT schedule_id, current_revision, status FROM schedules ORDER BY schedule_id",
        )
        .all()
        .map((row) => ({ ...row })),
      [
        {
          schedule_id: "preserved-schedule",
          current_revision: 1,
          status: "disabled",
        },
      ],
    );
    assert.equal(
      (
        migrated
          .prepare(
            "SELECT count(*) AS count FROM schedule_revisions WHERE schedule_id = 'preserved-schedule'",
          )
          .get() as { readonly count: number }
      ).count,
      1,
    );
    const scheduleColumns = (
      migrated.prepare("PRAGMA table_info(schedules)").all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(scheduleColumns.includes("completed_at"), true);
    assert.equal(scheduleColumns.includes("completion_occurrence_id"), true);
    const jobColumns = (
      migrated.prepare("PRAGMA table_info(jobs)").all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(jobColumns.includes("occurrence_id"), true);
    const eventColumns = (
      migrated.prepare("PRAGMA table_info(queue_events)").all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(eventColumns.includes("occurrence_id"), true);
    assert.ok(
      migrated
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'schedule_occurrences_immutable'",
        )
        .get() !== undefined,
    );
  } finally {
    migrated.close();
  }
});

test("a failed schema version 14 Occurrence migration rolls back every added reference", async (t) => {
  const installation = await createInstallation();
  await createVersion14Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 15) {
          throw new Error("deterministic Occurrence migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 14);
  assert.equal(inspectDatabase(installation.backupPath).version, 14);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(rolledBack, "schedule_occurrences"), false);
    const scheduleColumns = (
      rolledBack.prepare("PRAGMA table_info(schedules)").all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(scheduleColumns.includes("completed_at"), false);
    const jobColumns = (
      rolledBack.prepare("PRAGMA table_info(jobs)").all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(jobColumns.includes("occurrence_id"), false);
  } finally {
    rolledBack.close();
  }
});

test("schema version 13 gains empty immutable Schedule state and Queue-event references", async (t) => {
  const installation = await createInstallation();
  await createVersion13Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 13);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 13);
  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(migrated, "schedules"), true);
    assert.equal(tableExists(migrated, "schedule_revisions"), true);
    assert.equal(
      (
        migrated.prepare("SELECT count(*) AS count FROM schedules").get() as {
          readonly count: number;
        }
      ).count,
      0,
    );
    const eventColumns = (
      migrated.prepare("PRAGMA table_info(queue_events)").all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(eventColumns.includes("schedule_id"), true);
    assert.equal(eventColumns.includes("schedule_revision"), true);
    assert.ok(
      migrated
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'schedule_revisions_immutable'",
        )
        .get() !== undefined,
    );
  } finally {
    migrated.close();
  }
});

test("a failed schema version 13 Schedule migration rolls back without changing prior state", async (t) => {
  const installation = await createInstallation();
  await createVersion13Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 14) {
          throw new Error("deterministic Schedule migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 13);
  assert.equal(inspectDatabase(installation.backupPath).version, 13);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(rolledBack, "schedules"), false);
    assert.equal(tableExists(rolledBack, "schedule_revisions"), false);
    const eventColumns = (
      rolledBack
        .prepare("PRAGMA table_info(queue_events)")
        .all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(eventColumns.includes("schedule_id"), false);
    assert.equal(eventColumns.includes("schedule_revision"), false);
    assert.equal(tableExists(rolledBack, "attempt_unknown_outcomes"), true);
  } finally {
    rolledBack.close();
  }
});

test("a failed schema version 12 unknown-outcome migration rolls back without changing Attempt history", async (t) => {
  const installation = await createInstallation();
  await createVersion12Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 13) {
          throw new Error("deterministic unknown-outcome migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );

  assert.equal(inspectDatabase(installation.databasePath).version, 12);
  assert.equal(inspectDatabase(installation.backupPath).version, 12);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(tableExists(rolledBack, "attempt_unknown_outcomes"), false);
    assert.equal(tableExists(rolledBack, "execution_holds"), false);
    assert.equal(
      tableExists(rolledBack, "attempt_late_terminal_evidence"),
      false,
    );
    assert.deepEqual(
      {
        ...(rolledBack
          .prepare("SELECT attempt_id, state, outcome_code FROM attempts")
          .get() as Record<string, unknown>),
      },
      {
        attempt_id: "version-8-attempt",
        state: "succeeded",
        outcome_code: "COMMAND_SUCCEEDED",
      },
    );
  } finally {
    rolledBack.close();
  }
});

test("a failed schema version 11 lease migration rolls back without changing Attempt history", async (t) => {
  const installation = await createInstallation();
  await createVersion11Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 12) {
          throw new Error("deterministic lease migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );

  assert.equal(inspectDatabase(installation.databasePath).version, 11);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const columns = (
      rolledBack.prepare("PRAGMA table_info(attempts)").all() as unknown as {
        readonly name: string;
      }[]
    ).map((column) => column.name);
    assert.equal(columns.includes("lease_heartbeat_at"), false);
    assert.deepEqual(
      {
        ...(rolledBack
          .prepare(
            "SELECT attempt_id, state, outcome_code FROM attempts WHERE attempt_id = 'version-8-attempt'",
          )
          .get() as Record<string, unknown>),
      },
      {
        attempt_id: "version-8-attempt",
        state: "succeeded",
        outcome_code: "COMMAND_SUCCEEDED",
      },
    );
  } finally {
    rolledBack.close();
  }
});

test("a failed schema version 10 resource-outcome migration rolls back the complete Attempt replacement", async (t) => {
  const installation = await createInstallation();
  await createVersion10Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 11) {
          throw new Error("deterministic resource outcome migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 10);
  assert.equal(inspectDatabase(installation.backupPath).version, 10);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const schema = rolledBack
      .prepare(
        "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'attempts'",
      )
      .get() as { readonly sql: string };
    assert.doesNotMatch(schema.sql, /OUTPUT_LIMIT_EXCEEDED/u);
    assert.equal(
      (
        rolledBack
          .prepare(
            "SELECT outcome_code FROM attempts WHERE attempt_id = 'version-8-attempt'",
          )
          .get() as { readonly outcome_code: string }
      ).outcome_code,
      "COMMAND_SUCCEEDED",
    );
  } finally {
    rolledBack.close();
  }
});

test("a failed schema version 9 Result migration rolls back the complete Attempt table replacement", async (t) => {
  const installation = await createInstallation();
  await createVersion9Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 10) {
          throw new Error("deterministic Result migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );

  assert.equal(inspectDatabase(installation.databasePath).version, 9);
  assert.deepEqual(inspectOutputSchema(installation.databasePath), {
    outputColumns: true,
    stdoutIndex: true,
    stderrIndex: true,
    associationUnique: true,
  });
  assert.deepEqual(inspectResultSchema(installation.databasePath), {
    resultColumns: false,
    resultIndex: false,
    associationUnique: false,
  });
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      {
        ...(rolledBack
          .prepare(
            "SELECT attempt_id, state, outcome_code FROM attempts WHERE attempt_id = 'version-8-attempt'",
          )
          .get() as Record<string, unknown>),
      },
      {
        attempt_id: "version-8-attempt",
        state: "succeeded",
        outcome_code: "COMMAND_SUCCEEDED",
      },
    );
  } finally {
    rolledBack.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 9);
});

test("a failed schema version 8 Output migration rolls back the complete Attempt table replacement", async (t) => {
  const installation = await createInstallation();
  await createVersion8Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 9) {
          throw new Error("deterministic Output migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );

  assert.equal(inspectDatabase(installation.databasePath).version, 8);
  assert.deepEqual(inspectOutputSchema(installation.databasePath), {
    outputColumns: false,
    stdoutIndex: false,
    stderrIndex: false,
    associationUnique: false,
  });
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      {
        ...(rolledBack
          .prepare(
            "SELECT attempt_id, state, outcome_code FROM attempts WHERE attempt_id = 'version-8-attempt'",
          )
          .get() as Record<string, unknown>),
      },
      {
        attempt_id: "version-8-attempt",
        state: "succeeded",
        outcome_code: "COMMAND_SUCCEEDED",
      },
    );
  } finally {
    rolledBack.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 8);
});

test("a failed schema version 6 Queue event migration rolls back indexes and preserves history", async (t) => {
  const installation = await createInstallation();
  await createVersion6Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 7) {
          throw new Error("deterministic Queue event migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );

  assert.equal(inspectDatabase(installation.databasePath).version, 6);
  assert.deepEqual(inspectEventCatchUpSchema(installation.databasePath), {
    retentionIndex: false,
    immutableTrigger: false,
  });
  assert.deepEqual(inspectTriggerSchema(installation.databasePath), {
    jobs: true,
    bindings: true,
    queueEventJobColumn: true,
    definitions: 1,
    definitionEvents: 2,
  });
  assert.equal(inspectDatabase(installation.backupPath).version, 6);
});

test("a failed schema version 5 lifecycle migration rolls back without changing durable history", async (t) => {
  const installation = await createInstallation();
  await createVersion5Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 6) {
          throw new Error(
            "deterministic Definition lifecycle migration failure",
          );
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );

  assert.equal(inspectDatabase(installation.databasePath).version, 5);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const columns = (
      rolledBack
        .prepare("PRAGMA table_info(definitions)")
        .all() as unknown as ReadonlyArray<{ readonly name: string }>
    ).map((column) => column.name);
    assert.equal(columns.includes("archived_at"), false);
    assert.equal(
      (
        rolledBack.prepare("SELECT count(*) AS count FROM jobs").get() as {
          readonly count: number;
        }
      ).count,
      1,
    );
    assert.equal(
      (
        rolledBack
          .prepare("SELECT count(*) AS count FROM queue_events")
          .get() as { readonly count: number }
      ).count,
      2,
    );
  } finally {
    rolledBack.close();
  }
  assert.equal(inspectDatabase(installation.backupPath).version, 5);
});

test("a failed schema version 4 Trigger migration rolls back tables and history", async (t) => {
  const installation = await createInstallation();
  await createVersion4Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 5) {
          throw new Error("deterministic Trigger migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );

  assert.deepEqual(inspectDatabase(installation.databasePath), {
    version: 4,
    integrity: "ok",
    fixtureRows: [],
  });
  assert.deepEqual(inspectTriggerSchema(installation.databasePath), {
    jobs: false,
    bindings: false,
    queueEventJobColumn: false,
    definitions: 1,
    definitionEvents: 1,
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: 4,
    integrity: "ok",
    fixtureRows: [],
  });
});

test("a failed version 2 Definition migration rolls back its schema and history row", async (t) => {
  const installation = await createInstallation();
  await createVersion2Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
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
    definitionStatusColumn: false,
    migrationVersions: [1, 2],
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: 2,
    integrity: "ok",
    fixtureRows: [],
  });
});

test("a failed version 3 Definition status migration rolls back its schema and history row", async (t) => {
  const installation = await createInstallation();
  await createVersion3Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 4) {
          throw new Error("deterministic Definition status migration failure");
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
    version: 3,
    integrity: "ok",
    fixtureRows: [],
  });
  assert.deepEqual(inspectDefinitionTables(installation.databasePath), {
    definitions: true,
    definitionRevisions: true,
    queueEvents: true,
    definitionStatusColumn: false,
    migrationVersions: [1, 2, 3],
  });
  assert.deepEqual(inspectDatabase(installation.backupPath), {
    version: 3,
    integrity: "ok",
    fixtureRows: [],
  });
});

test("schema version 24 retains legacy Schedule revision hashes and adds absent Labels", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  const legacyPayload = {
    definitionId: "label-migration-definition",
    triggerInput: null,
    timeZone: "UTC",
    cron: "0 9 * * *",
    latePolicy: "skip" as const,
  };
  const legacyHash = hashScheduleApplyPayload(legacyPayload);
  const version24 = new DatabaseSync(installation.databasePath);
  try {
    version24.exec(`
      INSERT INTO definitions (
        definition_id, current_revision, status, created_at, updated_at,
        archived_at
      ) VALUES (
        'label-migration-definition', 1, 'disabled',
        '2026-08-01T00:00:00.000Z', '2026-08-01T00:00:00.000Z', NULL
      );
      INSERT INTO definition_revisions (
        definition_id, revision, created_at, command_executable,
        command_arguments_json, command_working_directory,
        trigger_input_schema_json, trigger_input_byte_limit,
        attempt_output_byte_limit, result_artifact_byte_limit,
        retry_policy_json, execution_timeout_ms, concurrency_key,
        definition_snapshot_hash
      ) VALUES (
        'label-migration-definition', 1, '2026-08-01T00:00:00.000Z',
        '/bin/sh', '[]', '/tmp', 'true', 1024, 1024, 1024,
        '{"maxAttempts":1}', NULL, NULL, 'legacy-definition-hash'
      );
      INSERT INTO schedules (
        schedule_id, current_revision, status, created_at, updated_at,
        archived_at, completed_at, completion_occurrence_id,
        accounting_frontier_at
      ) VALUES (
        'label-migration-schedule', 1, 'disabled',
        '2026-08-01T00:00:00.000Z', '2026-08-01T00:00:00.000Z',
        NULL, NULL, NULL, NULL
      );
    `);
    version24
      .prepare(
        `INSERT INTO schedule_revisions (
           schedule_id, revision, created_at, label, definition_id,
           trigger_input_json, time_zone, schedule_kind, at_utc, cron,
           late_policy, schedule_snapshot_hash
         ) VALUES (?, 1, '2026-08-01T00:00:00.000Z', NULL, ?, 'null',
                   'UTC', 'cron', NULL, '0 9 * * *', 'skip', ?)`,
      )
      .run("label-migration-schedule", legacyPayload.definitionId, legacyHash);
    version24.exec(`
      INSERT INTO queue_events (
        created_at, event_code, schedule_id, schedule_revision, details_json
      ) VALUES (
        '2026-08-01T00:00:00.000Z', 'SCHEDULE_APPLIED',
        'label-migration-schedule', 1,
        '{"created":true,"revision":1,"scheduleId":"label-migration-schedule","status":"disabled"}'
      );
    `);
    removeVersion25ScheduleLabelSchema(version24);
  } finally {
    version24.close();
  }
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 24);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 24);

  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            `SELECT label, definition_id, trigger_input_json, time_zone,
                    schedule_kind, at_utc, cron, late_policy,
                    schedule_snapshot_hash
               FROM schedule_revisions
              WHERE schedule_id = 'label-migration-schedule' AND revision = 1`,
          )
          .get() as Record<string, unknown>),
      },
      {
        label: null,
        definition_id: legacyPayload.definitionId,
        trigger_input_json: "null",
        time_zone: "UTC",
        schedule_kind: "cron",
        at_utc: null,
        cron: "0 9 * * *",
        late_policy: "skip",
        schedule_snapshot_hash: legacyHash,
      },
    );
    assert.equal(
      (
        migrated
          .prepare(
            "SELECT count(*) AS count FROM queue_events WHERE schedule_id = 'label-migration-schedule'",
          )
          .get() as { readonly count: number }
      ).count,
      1,
    );
  } finally {
    migrated.close();
  }

  const state = openQueueState(installation.databasePath, {
    hostConfiguration: JSON.parse(
      JSON.stringify(DEFAULT_HOST_CONFIGURATION),
    ) as typeof DEFAULT_HOST_CONFIGURATION,
    hostConfigurationFile: join(installation.root, "config.json"),
  });
  try {
    const inspected = state.inspectSchedule("label-migration-schedule");
    assert.equal(Object.hasOwn(inspected, "label"), false);
    assert.equal(inspected.cron, "0 9 * * *");
    assert.equal(inspected.status, "disabled");
    assert.equal(
      Object.hasOwn(
        state.exportSchedule("label-migration-schedule").schedule,
        "label",
      ),
      false,
    );
    const listed = state
      .listSchedules(50)
      .schedules.find(
        ({ scheduleId }) => scheduleId === "label-migration-schedule",
      );
    assert.deepEqual(listed, {
      scheduleId: "label-migration-schedule",
      currentRevision: 1,
      status: "disabled",
      createdAt: "2026-08-01T00:00:00.000Z",
      updatedAt: "2026-08-01T00:00:00.000Z",
      completion: null,
      definitionId: legacyPayload.definitionId,
      timeZone: "UTC",
      latePolicy: "skip",
      cron: "0 9 * * *",
    });
  } finally {
    state.close();
  }
});

test("schema version 26 gains nullable immutable unknown termination evidence", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  const hostConfiguration = JSON.parse(
    JSON.stringify(DEFAULT_HOST_CONFIGURATION),
  ) as typeof DEFAULT_HOST_CONFIGURATION;
  let state = openQueueState(installation.databasePath, {
    hostConfiguration,
    hostConfigurationFile: join(installation.root, "config.json"),
  });
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: "/bin/sh",
        arguments: ["-c", "exit 0"],
        workingDirectory: "/tmp",
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  state.enableDefinition(definition.definitionId);
  const accepted = state.triggerJob(
    definition.definitionId,
    "version-26-unknown",
    null,
  );
  assert.equal(accepted.kind, "accepted");
  assert.ok(accepted.kind === "accepted");
  const claimed = state.claimNextQueuedJob();
  assert.ok(claimed !== undefined);
  assert.equal(
    state.reconcileAttemptUnknown(claimed.attemptId, claimed.ownershipFence),
    true,
  );
  state.close();

  const version26 = new DatabaseSync(installation.databasePath);
  removeVersion27TerminationEvidenceSchema(version26);
  version26.close();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 26);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 26);
  const migrated = new DatabaseSync(installation.databasePath);
  try {
    assert.throws(
      () =>
        migrated
          .prepare(
            `UPDATE attempt_unknown_outcomes
                SET termination_evidence = 'host_reboot'
              WHERE attempt_id = ?`,
          )
          .run(claimed.attemptId),
      /Unknown Attempt outcome is immutable/u,
    );
  } finally {
    migrated.close();
  }
  state = openQueueState(installation.databasePath, {
    hostConfiguration,
    hostConfigurationFile: join(installation.root, "config.json"),
  });
  try {
    const inspection = state.inspectJob(accepted.job.jobId);
    assert.equal(inspection.job.state, "unknown");
    assert.equal(inspection.executionHold?.status, "active");
    assert.equal(
      inspection.attempts[0]?.outcome?.terminationEvidence,
      undefined,
    );
  } finally {
    state.close();
  }
});

test("a failed schema version 26 termination-evidence migration rolls back", async (t) => {
  const installation = await createInstallation();
  await createVersion26Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 27) {
          throw new Error("controlled termination-evidence migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 26);
  assert.equal(inspectDatabase(installation.backupPath).version, 26);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const columns = (
      rolledBack
        .prepare("PRAGMA table_info(attempt_unknown_outcomes)")
        .all() as { readonly name: string }[] | undefined
    )?.map((column) => column.name);
    assert.equal(columns?.includes("termination_evidence"), false);
  } finally {
    rolledBack.close();
  }
});

test("schema version 25 preserves legacy unlabeled Jobs and Idempotency replay", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  let state = openQueueState(installation.databasePath, {
    hostConfiguration: JSON.parse(
      JSON.stringify(DEFAULT_HOST_CONFIGURATION),
    ) as typeof DEFAULT_HOST_CONFIGURATION,
    hostConfigurationFile: join(installation.root, "config.json"),
  });
  const definition = state.applyDefinition(
    parseDefinitionApplyPayload({
      command: {
        executable: "/bin/sh",
        arguments: ["-c", "exit 0"],
        workingDirectory: "/tmp",
      },
      triggerInputSchema: true,
      resourceLimits: {
        triggerInputBytes: 1024,
        attemptOutputBytes: 1024,
        resultArtifactBytes: 1024,
      },
      retryPolicy: { maxAttempts: 1 },
    }),
  );
  state.enableDefinition(definition.definitionId);
  const accepted = state.triggerJob(
    definition.definitionId,
    "legacy-unlabeled-binding",
    { legacy: true },
  );
  assert.equal(accepted.kind, "accepted");
  if (accepted.kind !== "accepted") assert.fail("expected accepted Trigger");
  state.close();

  const version25 = new DatabaseSync(installation.databasePath);
  removeVersion26JobLabelSchema(version25);
  version25.close();
  t.after(async () => {
    state.close();
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 25);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  assert.equal(inspectDatabase(installation.backupPath).version, 25);

  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            "SELECT job_id, label, trigger_input_json FROM jobs WHERE job_id = ?",
          )
          .get(accepted.job.jobId) as Record<string, unknown>),
      },
      {
        job_id: accepted.job.jobId,
        label: null,
        trigger_input_json: '{"legacy":true}',
      },
    );
    const queuedEvent = migrated
      .prepare(
        "SELECT details_json FROM queue_events WHERE event_code = 'JOB_QUEUED' AND job_id = ?",
      )
      .get(accepted.job.jobId) as { readonly details_json: string };
    assert.equal(
      Object.hasOwn(JSON.parse(queuedEvent.details_json) as object, "label"),
      false,
    );
  } finally {
    migrated.close();
  }

  state = openQueueState(installation.databasePath, {
    hostConfiguration: JSON.parse(
      JSON.stringify(DEFAULT_HOST_CONFIGURATION),
    ) as typeof DEFAULT_HOST_CONFIGURATION,
    hostConfigurationFile: join(installation.root, "config.json"),
  });
  assert.equal(
    Object.hasOwn(state.inspectJob(accepted.job.jobId).job, "label"),
    false,
  );
  const legacyListRow = state
    .listJobs(50)
    .jobs.find((job) => job.jobId === accepted.job.jobId);
  assert.ok(legacyListRow !== undefined);
  assert.equal(Object.hasOwn(legacyListRow, "label"), false);
  assert.equal(legacyListRow.latestAttempt, null);
  assert.deepEqual(
    state.triggerJob(definition.definitionId, "legacy-unlabeled-binding", {
      legacy: true,
    }),
    accepted,
  );
  assert.throws(
    () =>
      state.triggerJob(
        definition.definitionId,
        "legacy-unlabeled-binding",
        { legacy: true },
        "new Label",
      ),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "IDEMPOTENCY_CONFLICT" &&
      error.diagnostic.evidence.originalJobId === accepted.job.jobId,
  );
});

test("a failed schema version 25 Job Label migration rolls back the nullable column and immutability trigger", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  const version25 = new DatabaseSync(installation.databasePath);
  removeVersion26JobLabelSchema(version25);
  version25.close();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 26) {
          throw new Error("deterministic Job Label migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 25);
  assert.equal(inspectDatabase(installation.backupPath).version, 25);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const columns = (
      rolledBack.prepare("PRAGMA table_info(jobs)").all() as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(columns.includes("label"), false);
    assert.equal(
      rolledBack
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'jobs_label_immutable'",
        )
        .get(),
      undefined,
    );
  } finally {
    rolledBack.close();
  }
});

test("a failed schema version 24 Label migration rolls back the nullable column", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  const version24 = new DatabaseSync(installation.databasePath);
  removeVersion25ScheduleLabelSchema(version24);
  version24.close();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep(step) {
        if (step.toVersion === 25) {
          throw new Error("deterministic Schedule Label migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 24);
  assert.equal(inspectDatabase(installation.backupPath).version, 24);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const columns = (
      rolledBack.prepare("PRAGMA table_info(schedule_revisions)").all() as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(columns.includes("label"), false);
  } finally {
    rolledBack.close();
  }
});

test("schema version 23 preserves populated history and admits constrained overlap-skipped Occurrences", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  const version23 = new DatabaseSync(installation.databasePath);
  version23.exec(`
    INSERT INTO definitions (
      definition_id, current_revision, status, created_at, updated_at, archived_at
    ) VALUES (
      'overlap-migration-definition', 1, 'disabled',
      '2026-08-01T00:00:00.000Z', '2026-08-01T00:00:00.000Z', NULL
    );
    INSERT INTO definition_revisions (
      definition_id, revision, created_at, command_executable,
      command_arguments_json, command_working_directory,
      trigger_input_schema_json, trigger_input_byte_limit,
      attempt_output_byte_limit, result_artifact_byte_limit,
      retry_policy_json, execution_timeout_ms, concurrency_key,
      definition_snapshot_hash
    ) VALUES (
      'overlap-migration-definition', 1, '2026-08-01T00:00:00.000Z',
      '/bin/sh', '[]', '/tmp', 'true', 1024, 1024, 1024,
      '{"maxAttempts":1}', NULL, NULL, 'overlap-migration-snapshot'
    );
    INSERT INTO schedules (
      schedule_id, current_revision, status, created_at, updated_at,
      archived_at, completed_at, completion_occurrence_id,
      accounting_frontier_at
    ) VALUES (
      'overlap-migration-schedule', 1, 'enabled',
      '2026-08-01T00:00:00.000Z', '2026-08-01T00:00:00.000Z',
      NULL, NULL, NULL, '2026-08-01T00:00:00.000Z'
    );
    INSERT INTO schedule_revisions (
      schedule_id, revision, created_at, definition_id, trigger_input_json,
      time_zone, schedule_kind, at_utc, cron, late_policy,
      schedule_snapshot_hash
    ) VALUES (
      'overlap-migration-schedule', 1, '2026-08-01T00:00:00.000Z',
      'overlap-migration-definition', 'null', 'UTC', 'cron', NULL,
      '* * * * *', 'skip',
      'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
    );
    INSERT INTO schedule_occurrences (
      occurrence_id, schedule_id, schedule_revision, scheduled_at,
      accounted_at, time_zone, status, miss_reason, lateness_ms, job_id,
      local_minute, coalesced_by_fire_once,
      overlap_blocking_job_id, overlap_blocking_job_state,
      overlap_blocking_execution_hold_attempt_id
    ) VALUES (
      'overlap-preserved-occurrence', 'overlap-migration-schedule', 1,
      '2026-08-01T00:00:00.000Z', '2026-08-01T00:00:30.000Z', 'UTC',
      'missed', 'definition_disabled', 0, NULL, '2026-08-01T00:00', 0,
      NULL, NULL, NULL
    );
    INSERT INTO queue_events (
      created_at, event_code, schedule_id, schedule_revision, occurrence_id,
      details_json
    ) VALUES (
      '2026-08-01T00:00:30.000Z', 'SCHEDULE_OCCURRENCE_MISSED',
      'overlap-migration-schedule', 1, 'overlap-preserved-occurrence',
      '{"fixture":true}'
    );
    BEGIN;
    INSERT INTO schedule_occurrences (
      occurrence_id, schedule_id, schedule_revision, scheduled_at,
      accounted_at, time_zone, status, miss_reason, lateness_ms, job_id,
      local_minute, coalesced_by_fire_once,
      overlap_blocking_job_id, overlap_blocking_job_state,
      overlap_blocking_execution_hold_attempt_id
    ) VALUES (
      'overlap-fired-occurrence', 'overlap-migration-schedule', 1,
      '2026-08-01T00:01:00.000Z', '2026-08-01T00:01:30.000Z', 'UTC',
      'fired', NULL, 0, 'overlap-preserved-job', '2026-08-01T00:01', 0,
      NULL, NULL, NULL
    );
    INSERT INTO jobs (
      job_id, definition_id, definition_revision, state, created_at,
      queued_at, trigger_input_json, definition_snapshot_json,
      schedule_id, schedule_revision, occurrence_id
    ) VALUES (
      'overlap-preserved-job', 'overlap-migration-definition', 1, 'succeeded',
      '2026-08-01T00:01:30.000Z', '2026-08-01T00:01:30.000Z', 'null',
      '{"command":{"arguments":[],"executable":"/bin/sh","workingDirectory":"/tmp"},"resourceLimits":{"attemptOutputBytes":1024,"resultArtifactBytes":1024,"triggerInputBytes":1024},"retryPolicy":{"maxAttempts":1},"triggerInputSchema":true}',
      'overlap-migration-schedule', 1, 'overlap-fired-occurrence'
    );
    COMMIT;
  `);
  removeVersion24ScheduleOverlapSchema(version23);
  assert.deepEqual(
    version23
      .prepare("PRAGMA table_info(schedule_occurrences)")
      .all()
      .map((column) => (column as { readonly name: string }).name)
      .filter((name) => name.startsWith("overlap_blocking_")),
    [],
  );
  version23.close();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  const migration = await runQueueMigrationGate(installation.stateRoot);
  assert.equal(migration.migratedFrom, 23);
  assert.equal(migration.schemaVersion, CURRENT_QUEUE_SCHEMA_VERSION);
  const migrated = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            `SELECT occurrence_id, status, miss_reason, local_minute,
                    coalesced_by_fire_once, overlap_blocking_job_id
               FROM schedule_occurrences
              WHERE occurrence_id = 'overlap-preserved-occurrence'`,
          )
          .get() as Record<string, unknown>),
      },
      {
        occurrence_id: "overlap-preserved-occurrence",
        status: "missed",
        miss_reason: "definition_disabled",
        local_minute: "2026-08-01T00:00",
        coalesced_by_fire_once: 0,
        overlap_blocking_job_id: null,
      },
    );
    assert.equal(
      (
        migrated
          .prepare(
            "SELECT count(*) AS count FROM queue_events WHERE occurrence_id = 'overlap-preserved-occurrence'",
          )
          .get() as { readonly count: number }
      ).count,
      1,
    );
    assert.deepEqual(
      {
        ...(migrated
          .prepare(
            `SELECT o.status, o.job_id, j.state
               FROM schedule_occurrences AS o
               JOIN jobs AS j ON j.job_id = o.job_id
              WHERE o.occurrence_id = 'overlap-fired-occurrence'`,
          )
          .get() as Record<string, unknown>),
      },
      {
        status: "fired",
        job_id: "overlap-preserved-job",
        state: "succeeded",
      },
    );
    const occurrenceSchema = migrated
      .prepare(
        "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'schedule_occurrences'",
      )
      .get() as { readonly sql: string };
    assert.match(occurrenceSchema.sql, /'overlap_skipped'/u);
    assert.deepEqual(migrated.prepare("PRAGMA foreign_key_check").all(), []);
  } finally {
    migrated.close();
  }
});

test("a failed schema-v23 overlap migration rolls back the complete Occurrence replacement", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  const version23 = new DatabaseSync(installation.databasePath);
  removeVersion24ScheduleOverlapSchema(version23);
  version23.close();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 24) {
          throw new Error("deterministic Schedule overlap migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 23);
  assert.equal(inspectDatabase(installation.backupPath).version, 23);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    assert.equal(
      rolledBack
        .prepare("SELECT 1 FROM omqueue_schema_migrations WHERE version = 24")
        .get(),
      undefined,
    );
    assert.deepEqual(rolledBack.prepare("PRAGMA foreign_key_check").all(), []);
  } finally {
    rolledBack.close();
  }
});

test("a failed schema-v22 Schedule-frontier migration rolls back the added column", async (t) => {
  const installation = await createInstallation();
  await runQueueMigrationGate(installation.stateRoot);
  const version22 = new DatabaseSync(installation.databasePath);
  removeVersion23ScheduleFrontierSchema(version22);
  version22.close();
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
    await rm(installation.root, { recursive: true, force: true });
  });

  await assert.rejects(
    runQueueMigrationGate(installation.stateRoot, {
      afterStep: (step) => {
        if (step.toVersion === 23) {
          throw new Error("deterministic Schedule frontier migration failure");
        }
      },
    }),
    (error: unknown) =>
      isQueueDiagnosticError(error) &&
      error.diagnostic.code === "QUEUE_DATABASE_MIGRATION_FAILED",
  );
  assert.equal(inspectDatabase(installation.databasePath).version, 22);
  assert.equal(inspectDatabase(installation.backupPath).version, 22);
  const rolledBack = new DatabaseSync(installation.databasePath, {
    readOnly: true,
  });
  try {
    const scheduleColumns = (
      rolledBack.prepare("PRAGMA table_info(schedules)").all() as unknown as {
        readonly name: string;
      }[]
    ).map(({ name }) => name);
    assert.equal(scheduleColumns.includes("accounting_frontier_at"), false);
    const occurrenceColumns = (
      rolledBack
        .prepare("PRAGMA table_info(schedule_occurrences)")
        .all() as unknown as { readonly name: string }[]
    ).map(({ name }) => name);
    assert.equal(occurrenceColumns.includes("coalesced_by_fire_once"), false);
  } finally {
    rolledBack.close();
  }
});

test("a failed migration rolls back, keeps prior data usable, and never opens the socket", async (t) => {
  const installation = await createInstallation();
  await createVersion1Database(installation.databasePath);
  t.after(async () => {
    await settleAttemptTemporaryDirectories(installation.root);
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
    await settleAttemptTemporaryDirectories(installation.root);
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
    await settleAttemptTemporaryDirectories(installation.root);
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
    await settleAttemptTemporaryDirectories(installation.root);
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
