import { randomUUID } from "node:crypto";
import { chmod, lstat, open, readdir, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { backup, DatabaseSync } from "node:sqlite";
import {
  entryType,
  isQueueDiagnosticError,
  ownershipMismatchAction,
  QueueDiagnosticError,
  type PrivateEntryFacts,
  type QueueDiagnostic,
} from "./diagnostic.js";
import { scheduleCalendarMinuteAt } from "./schedule.js";

export const QUEUE_DATABASE_NAME = "queue.sqlite3";
export const PRE_MIGRATION_BACKUP_NAME = "queue.pre-migration.sqlite3";
export const OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION = 1;
export const CURRENT_QUEUE_SCHEMA_VERSION = 27;

export interface QueueSchemaMigration {
  readonly fromVersion: number;
  readonly toVersion: number;
  readonly purpose: string;
}

interface QueueSchemaMigrationStep extends QueueSchemaMigration {
  readonly apply: (database: DatabaseSync) => void;
}

const QUEUE_SCHEMA_MIGRATION_STEPS: readonly QueueSchemaMigrationStep[] = [
  {
    fromVersion: 0,
    toVersion: 1,
    purpose: "initialize the oldest supported Queue schema baseline",
    apply: (database) => {
      database.exec(`
        CREATE TABLE omqueue_schema_migrations (
          version INTEGER PRIMARY KEY CHECK (version > 0)
        ) STRICT;
        INSERT INTO omqueue_schema_migrations (version) VALUES (1);
      `);
    },
  },
  {
    fromVersion: 1,
    toVersion: 2,
    purpose: "record the predecessor chain for forward-only migrations",
    apply: (database) => {
      database.exec(`
        ALTER TABLE omqueue_schema_migrations
          ADD COLUMN predecessor_version INTEGER;
        CREATE UNIQUE INDEX omqueue_schema_migrations_predecessor
          ON omqueue_schema_migrations (predecessor_version)
          WHERE predecessor_version IS NOT NULL;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (2, 1);
      `);
    },
  },
  {
    fromVersion: 2,
    toVersion: 3,
    purpose:
      "add immutable Job Definition identities, revision history, and event log",
    apply: (database) => {
      database.exec(`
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
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (3, 2);
      `);
    },
  },
  {
    fromVersion: 3,
    toVersion: 4,
    purpose:
      "add durable enabled and disabled Definition status without rewriting revisions",
    apply: (database) => {
      database.exec(`
        ALTER TABLE definitions
          ADD COLUMN status TEXT NOT NULL DEFAULT 'disabled'
            CHECK (status IN ('disabled', 'enabled'));
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (4, 3);
      `);
    },
  },
  {
    fromVersion: 4,
    toVersion: 5,
    purpose:
      "add immutable queued Job snapshots and installation-wide Trigger idempotency",
    apply: (database) => {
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
      `);
    },
  },
  {
    fromVersion: 5,
    toVersion: 6,
    purpose:
      "add durable archived Definition lifecycle while preserving prior status",
    apply: (database) => {
      database.exec(`
        ALTER TABLE definitions
          ADD COLUMN archived_at TEXT
            CHECK (archived_at IS NULL OR status = 'disabled');
        CREATE INDEX definitions_normal_discovery
          ON definitions (definition_id)
          WHERE archived_at IS NULL;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (6, 5);
      `);
    },
  },
  {
    fromVersion: 6,
    toVersion: 7,
    purpose: "index append-only Queue events for catch-up and retention",
    apply: (database) => {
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
      `);
    },
  },
  {
    fromVersion: 7,
    toVersion: 8,
    purpose:
      "add immutable Attempt history and ownership-fenced terminal command outcomes",
    apply: (database) => {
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
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (8, 7);
      `);
    },
  },
  {
    fromVersion: 8,
    toVersion: 9,
    purpose:
      "associate separate Output artifacts with Attempts and fence terminal byte metadata",
    apply: (database) => {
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
            'COMMAND_SUCCEEDED',
            'COMMAND_EXITED_NONZERO',
            'COMMAND_TERMINATED_BY_SIGNAL',
            'COMMAND_START_FAILED'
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
            ON DELETE RESTRICT
            ON UPDATE CASCADE,
          CHECK (stdout_artifact_id != stderr_artifact_id),
          CHECK (
            (state = 'running' AND
              finished_at IS NULL AND outcome_code IS NULL AND
              exit_code IS NULL AND exit_signal IS NULL AND diagnostic IS NULL AND
              stdout_bytes IS NULL AND stderr_bytes IS NULL) OR
            (state IN ('succeeded', 'failed') AND
              finished_at IS NOT NULL AND outcome_code IS NOT NULL AND
              diagnostic IS NOT NULL AND
              stdout_bytes IS NOT NULL AND stderr_bytes IS NOT NULL)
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
        INSERT INTO attempts_with_output (
          attempt_id, job_id, attempt_number, ownership_fence, state,
          claimed_at, finished_at, outcome_code, exit_code, exit_signal,
          diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
          stdout_bytes, stderr_bytes
        )
        SELECT
          attempt_id, job_id, attempt_number, ownership_fence, state,
          claimed_at, finished_at, outcome_code, exit_code, exit_signal,
          diagnostic, 0,
          'stdout-' || lower(hex(randomblob(16))),
          'stderr-' || lower(hex(randomblob(16))),
          CASE WHEN state = 'running' THEN NULL ELSE 0 END,
          CASE WHEN state = 'running' THEN NULL ELSE 0 END
        FROM attempts;
        DROP TABLE attempts;
        ALTER TABLE attempts_with_output RENAME TO attempts;
        CREATE INDEX attempts_by_job_attempt_number
          ON attempts (job_id, attempt_number);
        CREATE INDEX attempts_by_stdout_artifact
          ON attempts (stdout_artifact_id);
        CREATE INDEX attempts_by_stderr_artifact
          ON attempts (stderr_artifact_id);
        CREATE TRIGGER attempts_output_artifacts_unique
          BEFORE INSERT ON attempts
          WHEN EXISTS (
            SELECT 1 FROM attempts
             WHERE stdout_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id
                   )
                OR stderr_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id
                   )
          )
          BEGIN
            SELECT RAISE(ABORT, 'Output artifact identity is already associated');
          END;
        CREATE TRIGGER attempts_identity_immutable
          BEFORE UPDATE OF
            attempt_id, job_id, attempt_number, ownership_fence, claimed_at,
            output_capture, stdout_artifact_id, stderr_artifact_id
          ON attempts
          BEGIN
            SELECT RAISE(ABORT, 'Attempt identity is immutable');
          END;
        CREATE TRIGGER attempts_terminal_outcome_immutable
          BEFORE UPDATE OF
            state, finished_at, outcome_code, exit_code, exit_signal,
            diagnostic, stdout_bytes, stderr_bytes
          ON attempts
          WHEN OLD.state != 'running'
          BEGIN
            SELECT RAISE(ABORT, 'Attempt outcome is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (9, 8);
      `);
    },
  },
  {
    fromVersion: 9,
    toVersion: 10,
    purpose:
      "attach optional ownership-fenced opaque Result artifact metadata to Attempts",
    apply: (database) => {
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
            'COMMAND_SUCCEEDED',
            'COMMAND_EXITED_NONZERO',
            'COMMAND_TERMINATED_BY_SIGNAL',
            'COMMAND_START_FAILED',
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
            ON DELETE RESTRICT
            ON UPDATE CASCADE,
          CHECK (stdout_artifact_id != stderr_artifact_id),
          CHECK (
            (result_capture = 0 AND result_artifact_id IS NULL) OR
            (result_capture = 1 AND result_artifact_id IS NOT NULL AND
              result_artifact_id != stdout_artifact_id AND
              result_artifact_id != stderr_artifact_id)
          ),
          CHECK (
            (state = 'running' AND
              finished_at IS NULL AND outcome_code IS NULL AND
              exit_code IS NULL AND exit_signal IS NULL AND diagnostic IS NULL AND
              stdout_bytes IS NULL AND stderr_bytes IS NULL AND
              result_present IS NULL AND result_bytes IS NULL AND
              result_sha256 IS NULL) OR
            (state IN ('succeeded', 'failed') AND
              finished_at IS NOT NULL AND outcome_code IS NOT NULL AND
              diagnostic IS NOT NULL AND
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
            outcome_code IS NULL OR
            outcome_code != 'RESULT_PUBLICATION_INVALID' OR
            result_present = 0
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
              exit_code IS NULL AND exit_signal IS NULL) OR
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
        CREATE INDEX attempts_by_job_attempt_number
          ON attempts (job_id, attempt_number);
        CREATE INDEX attempts_by_stdout_artifact
          ON attempts (stdout_artifact_id);
        CREATE INDEX attempts_by_stderr_artifact
          ON attempts (stderr_artifact_id);
        CREATE INDEX attempts_by_result_artifact
          ON attempts (result_artifact_id)
          WHERE result_artifact_id IS NOT NULL;
        CREATE TRIGGER attempts_artifacts_unique
          BEFORE INSERT ON attempts
          WHEN EXISTS (
            SELECT 1 FROM attempts
             WHERE stdout_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id,
                     NEW.result_artifact_id
                   )
                OR stderr_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id,
                     NEW.result_artifact_id
                   )
                OR result_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id,
                     NEW.result_artifact_id
                   )
          )
          BEGIN
            SELECT RAISE(ABORT, 'Artifact identity is already associated');
          END;
        CREATE TRIGGER attempts_identity_immutable
          BEFORE UPDATE OF
            attempt_id, job_id, attempt_number, ownership_fence, claimed_at,
            output_capture, stdout_artifact_id, stderr_artifact_id,
            result_capture, result_artifact_id
          ON attempts
          BEGIN
            SELECT RAISE(ABORT, 'Attempt identity is immutable');
          END;
        CREATE TRIGGER attempts_terminal_outcome_immutable
          BEFORE UPDATE OF
            state, finished_at, outcome_code, exit_code, exit_signal,
            diagnostic, stdout_bytes, stderr_bytes, result_present,
            result_bytes, result_sha256
          ON attempts
          WHEN OLD.state != 'running'
          BEGIN
            SELECT RAISE(ABORT, 'Attempt outcome is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (10, 9);
      `);
    },
  },
  {
    fromVersion: 10,
    toVersion: 11,
    purpose:
      "add deterministic Output and Result resource-limit Attempt outcomes",
    apply: (database) => {
      database.exec(`
        CREATE TABLE attempts_with_resource_limits (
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
            'COMMAND_START_FAILED',
            'OUTPUT_LIMIT_EXCEEDED',
            'RESULT_LIMIT_EXCEEDED',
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
          attempt_output_byte_limit INTEGER CHECK (
            attempt_output_byte_limit IS NULL OR attempt_output_byte_limit > 0
          ),
          result_artifact_byte_limit INTEGER CHECK (
            result_artifact_byte_limit IS NULL OR result_artifact_byte_limit > 0
          ),
          UNIQUE (job_id, attempt_number),
          UNIQUE (stdout_artifact_id),
          UNIQUE (stderr_artifact_id),
          UNIQUE (result_artifact_id),
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT
            ON UPDATE CASCADE,
          CHECK (stdout_artifact_id != stderr_artifact_id),
          CHECK (
            (result_capture = 0 AND result_artifact_id IS NULL) OR
            (result_capture = 1 AND result_artifact_id IS NOT NULL AND
              result_artifact_id != stdout_artifact_id AND
              result_artifact_id != stderr_artifact_id)
          ),
          CHECK (
            (state = 'running' AND
              finished_at IS NULL AND outcome_code IS NULL AND
              exit_code IS NULL AND exit_signal IS NULL AND diagnostic IS NULL AND
              stdout_bytes IS NULL AND stderr_bytes IS NULL AND
              result_present IS NULL AND result_bytes IS NULL AND
              result_sha256 IS NULL) OR
            (state IN ('succeeded', 'failed') AND
              finished_at IS NOT NULL AND outcome_code IS NOT NULL AND
              diagnostic IS NOT NULL AND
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
            (attempt_output_byte_limit IS NULL AND
              result_artifact_byte_limit IS NULL) OR
            (attempt_output_byte_limit IS NOT NULL AND
              result_artifact_byte_limit IS NOT NULL)
          ),
          CHECK (
            outcome_code IS NULL OR
            outcome_code NOT IN ('OUTPUT_LIMIT_EXCEEDED', 'RESULT_LIMIT_EXCEEDED') OR
            attempt_output_byte_limit IS NOT NULL
          ),
          CHECK (
            outcome_code IS NULL OR
            outcome_code NOT IN ('RESULT_PUBLICATION_INVALID', 'RESULT_LIMIT_EXCEEDED') OR
            result_present = 0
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
              exit_code IS NULL AND exit_signal IS NULL) OR
            (outcome_code IN (
                'OUTPUT_LIMIT_EXCEEDED',
                'RESULT_LIMIT_EXCEEDED',
                'RESULT_PUBLICATION_INVALID'
              ) AND (exit_code IS NULL OR exit_signal IS NULL))
          )
        ) STRICT;
        INSERT INTO attempts_with_resource_limits (
          attempt_id, job_id, attempt_number, ownership_fence, state,
          claimed_at, finished_at, outcome_code, exit_code, exit_signal,
          diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
          stdout_bytes, stderr_bytes, result_capture, result_artifact_id,
          result_present, result_bytes, result_sha256,
          attempt_output_byte_limit, result_artifact_byte_limit
        )
        SELECT
          attempt_id, job_id, attempt_number, ownership_fence, state,
          claimed_at, finished_at, outcome_code, exit_code, exit_signal,
          diagnostic, output_capture, stdout_artifact_id, stderr_artifact_id,
          stdout_bytes, stderr_bytes, result_capture, result_artifact_id,
          result_present, result_bytes, result_sha256, NULL, NULL
        FROM attempts;
        DROP TABLE attempts;
        ALTER TABLE attempts_with_resource_limits RENAME TO attempts;
        CREATE INDEX attempts_by_job_attempt_number
          ON attempts (job_id, attempt_number);
        CREATE INDEX attempts_by_stdout_artifact
          ON attempts (stdout_artifact_id);
        CREATE INDEX attempts_by_stderr_artifact
          ON attempts (stderr_artifact_id);
        CREATE INDEX attempts_by_result_artifact
          ON attempts (result_artifact_id)
          WHERE result_artifact_id IS NOT NULL;
        CREATE TRIGGER attempts_artifacts_unique
          BEFORE INSERT ON attempts
          WHEN EXISTS (
            SELECT 1 FROM attempts
             WHERE stdout_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id,
                     NEW.result_artifact_id
                   )
                OR stderr_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id,
                     NEW.result_artifact_id
                   )
                OR result_artifact_id IN (
                     NEW.stdout_artifact_id, NEW.stderr_artifact_id,
                     NEW.result_artifact_id
                   )
          )
          BEGIN
            SELECT RAISE(ABORT, 'Artifact identity is already associated');
          END;
        CREATE TRIGGER attempts_identity_immutable
          BEFORE UPDATE OF
            attempt_id, job_id, attempt_number, ownership_fence, claimed_at,
            output_capture, stdout_artifact_id, stderr_artifact_id,
            result_capture, result_artifact_id, attempt_output_byte_limit,
            result_artifact_byte_limit
          ON attempts
          BEGIN
            SELECT RAISE(ABORT, 'Attempt identity is immutable');
          END;
        CREATE TRIGGER attempts_terminal_outcome_immutable
          BEFORE UPDATE OF
            state, finished_at, outcome_code, exit_code, exit_signal,
            diagnostic, stdout_bytes, stderr_bytes, result_present,
            result_bytes, result_sha256
          ON attempts
          WHEN OLD.state != 'running'
          BEGIN
            SELECT RAISE(ABORT, 'Attempt outcome is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (11, 10);
      `);
    },
  },
  {
    fromVersion: 11,
    toVersion: 12,
    purpose:
      "record Queue-daemon-owned Attempt lease heartbeats for supervisor recovery",
    apply: (database) => {
      database.exec(`
        ALTER TABLE attempts
          ADD COLUMN lease_heartbeat_at TEXT;
        CREATE INDEX attempts_running_lease
          ON attempts (state, lease_heartbeat_at)
          WHERE state = 'running';
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (12, 11);
      `);
    },
  },
  {
    fromVersion: 12,
    toVersion: 13,
    purpose:
      "add immutable unknown execution outcomes, non-expiring Execution holds, and late terminal evidence",
    apply: (database) => {
      database.exec(`
        CREATE TABLE attempt_unknown_outcomes (
          attempt_id TEXT PRIMARY KEY,
          job_id TEXT NOT NULL,
          unknown_at TEXT NOT NULL,
          outcome_code TEXT NOT NULL CHECK (outcome_code = 'EXECUTION_OUTCOME_UNKNOWN'),
          diagnostic TEXT NOT NULL CHECK (length(diagnostic) > 0),
          FOREIGN KEY (attempt_id) REFERENCES attempts(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE
        ) STRICT;
        CREATE INDEX attempt_unknown_outcomes_by_job
          ON attempt_unknown_outcomes (job_id, attempt_id);
        CREATE TRIGGER attempt_unknown_outcomes_immutable
          BEFORE UPDATE ON attempt_unknown_outcomes
          BEGIN
            SELECT RAISE(ABORT, 'Unknown Attempt outcome is immutable');
          END;
        CREATE TABLE execution_holds (
          attempt_id TEXT PRIMARY KEY,
          job_id TEXT NOT NULL,
          definition_id TEXT NOT NULL,
          definition_revision INTEGER NOT NULL CHECK (definition_revision > 0),
          concurrency_key TEXT,
          created_at TEXT NOT NULL,
          released_at TEXT,
          release_reason TEXT CHECK (
            release_reason IS NULL OR release_reason IN ('late_terminal_evidence', 'duplicate_effects_acknowledged')
          ),
          duplicate_effects_acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (duplicate_effects_acknowledged IN (0, 1)),
          CHECK (
            (released_at IS NULL AND release_reason IS NULL AND duplicate_effects_acknowledged = 0) OR
            (released_at IS NOT NULL AND release_reason = 'late_terminal_evidence' AND duplicate_effects_acknowledged = 0) OR
            (released_at IS NOT NULL AND release_reason = 'duplicate_effects_acknowledged' AND duplicate_effects_acknowledged = 1)
          ),
          FOREIGN KEY (attempt_id) REFERENCES attempt_unknown_outcomes(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (definition_id, definition_revision)
            REFERENCES definition_revisions(definition_id, revision)
            ON DELETE RESTRICT ON UPDATE CASCADE
        ) STRICT;
        CREATE UNIQUE INDEX execution_holds_one_active_per_job
          ON execution_holds (job_id)
          WHERE released_at IS NULL;
        CREATE INDEX execution_holds_by_job
          ON execution_holds (job_id, created_at, attempt_id);
        CREATE INDEX execution_holds_active
          ON execution_holds (created_at, attempt_id)
          WHERE released_at IS NULL;
        CREATE INDEX execution_holds_active_concurrency_key
          ON execution_holds (concurrency_key, attempt_id)
          WHERE released_at IS NULL AND concurrency_key IS NOT NULL;
        CREATE TRIGGER execution_holds_association_immutable
          BEFORE UPDATE OF
            attempt_id, job_id, definition_id, definition_revision,
            concurrency_key, created_at
          ON execution_holds
          BEGIN
            SELECT RAISE(ABORT, 'Execution hold association is immutable');
          END;
        CREATE TRIGGER execution_holds_release_immutable
          BEFORE UPDATE OF
            released_at, release_reason, duplicate_effects_acknowledged
          ON execution_holds
          WHEN OLD.released_at IS NOT NULL
          BEGIN
            SELECT RAISE(ABORT, 'Execution hold release is immutable');
          END;
        CREATE TABLE attempt_late_terminal_evidence (
          attempt_id TEXT PRIMARY KEY,
          attached_at TEXT NOT NULL,
          packet_json TEXT NOT NULL,
          FOREIGN KEY (attempt_id) REFERENCES attempt_unknown_outcomes(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE
        ) STRICT;
        CREATE TRIGGER attempt_late_terminal_evidence_immutable
          BEFORE UPDATE ON attempt_late_terminal_evidence
          BEGIN
            SELECT RAISE(ABORT, 'Late terminal evidence is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (13, 12);
      `);
    },
  },
  {
    fromVersion: 13,
    toVersion: 14,
    purpose:
      "add stable Schedule identities, immutable revisions, lifecycle, and Queue-event references",
    apply: (database) => {
      database.exec(`
        CREATE TABLE schedules (
          schedule_id TEXT PRIMARY KEY,
          current_revision INTEGER NOT NULL CHECK (current_revision > 0),
          status TEXT NOT NULL CHECK (status IN ('disabled', 'enabled')),
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          archived_at TEXT CHECK (
            archived_at IS NULL OR status = 'disabled'
          )
        ) STRICT;
        CREATE INDEX schedules_normal_discovery
          ON schedules (schedule_id)
          WHERE archived_at IS NULL;
        CREATE TABLE schedule_revisions (
          schedule_id TEXT NOT NULL,
          revision INTEGER NOT NULL CHECK (revision > 0),
          created_at TEXT NOT NULL,
          definition_id TEXT NOT NULL,
          trigger_input_json TEXT NOT NULL,
          time_zone TEXT NOT NULL CHECK (length(time_zone) > 0),
          schedule_kind TEXT NOT NULL CHECK (schedule_kind IN ('at', 'cron')),
          at_utc TEXT,
          cron TEXT,
          late_policy TEXT NOT NULL CHECK (late_policy IN ('skip', 'fire_once')),
          schedule_snapshot_hash TEXT NOT NULL CHECK (
            length(schedule_snapshot_hash) = 64 AND
            schedule_snapshot_hash NOT GLOB '*[^0-9a-f]*'
          ),
          PRIMARY KEY (schedule_id, revision),
          FOREIGN KEY (schedule_id) REFERENCES schedules(schedule_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (definition_id) REFERENCES definitions(definition_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          CHECK (
            (schedule_kind = 'at' AND at_utc IS NOT NULL AND cron IS NULL) OR
            (schedule_kind = 'cron' AND at_utc IS NULL AND cron IS NOT NULL)
          )
        ) STRICT;
        CREATE INDEX schedule_revisions_by_schedule
          ON schedule_revisions (schedule_id, revision);
        CREATE INDEX schedule_revisions_by_definition
          ON schedule_revisions (definition_id, schedule_id, revision);
        CREATE TRIGGER schedule_revisions_immutable
          BEFORE UPDATE ON schedule_revisions
          BEGIN
            SELECT RAISE(ABORT, 'Schedule revision is immutable');
          END;
        ALTER TABLE queue_events ADD COLUMN schedule_id TEXT;
        ALTER TABLE queue_events ADD COLUMN schedule_revision INTEGER;
        CREATE INDEX queue_events_by_schedule
          ON queue_events (schedule_id, schedule_revision, event_id)
          WHERE schedule_id IS NOT NULL;
        CREATE TRIGGER queue_events_schedule_reference_valid
          BEFORE INSERT ON queue_events
          WHEN
            (NEW.schedule_id IS NULL) != (NEW.schedule_revision IS NULL) OR
            (NEW.schedule_revision IS NOT NULL AND NEW.schedule_revision <= 0) OR
            (NEW.schedule_id IS NOT NULL AND NOT EXISTS (
              SELECT 1 FROM schedule_revisions
               WHERE schedule_id = NEW.schedule_id
                 AND revision = NEW.schedule_revision
            ))
          BEGIN
            SELECT RAISE(ABORT, 'Queue event Schedule reference is invalid');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (14, 13);
      `);
    },
  },
  {
    fromVersion: 14,
    toVersion: 15,
    purpose:
      "account for one-time Schedule Occurrences and Schedule-originated Jobs",
    apply: (database) => {
      database.exec(`
        ALTER TABLE schedules ADD COLUMN completed_at TEXT;
        ALTER TABLE schedules ADD COLUMN completion_occurrence_id TEXT;

        CREATE TABLE schedule_occurrences (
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
        CREATE INDEX schedule_occurrences_by_schedule
          ON schedule_occurrences (schedule_id, scheduled_at, occurrence_id);
        CREATE TRIGGER schedule_occurrences_immutable
          BEFORE UPDATE ON schedule_occurrences
          BEGIN
            SELECT RAISE(ABORT, 'Schedule Occurrence is immutable');
          END;

        ALTER TABLE jobs ADD COLUMN schedule_id TEXT;
        ALTER TABLE jobs ADD COLUMN schedule_revision INTEGER;
        ALTER TABLE jobs ADD COLUMN occurrence_id TEXT
          REFERENCES schedule_occurrences(occurrence_id)
          ON DELETE RESTRICT ON UPDATE CASCADE;
        DROP TRIGGER jobs_snapshot_immutable;
        CREATE TRIGGER jobs_snapshot_immutable
          BEFORE UPDATE OF
            job_id, definition_id, definition_revision, schedule_id,
            schedule_revision, occurrence_id, created_at, queued_at,
            trigger_input_json, definition_snapshot_json
          ON jobs
          BEGIN
            SELECT RAISE(ABORT, 'Job snapshot is immutable');
          END;
        CREATE UNIQUE INDEX jobs_by_occurrence
          ON jobs (occurrence_id)
          WHERE occurrence_id IS NOT NULL;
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

        ALTER TABLE queue_events ADD COLUMN occurrence_id TEXT;
        CREATE INDEX queue_events_by_occurrence
          ON queue_events (occurrence_id, event_id)
          WHERE occurrence_id IS NOT NULL;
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
        CREATE TRIGGER schedules_completion_immutable
          BEFORE UPDATE OF completed_at, completion_occurrence_id
          ON schedules
          WHEN OLD.completed_at IS NOT NULL
          BEGIN
            SELECT RAISE(ABORT, 'Schedule completion is immutable');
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
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (15, 14);
      `);
    },
  },
  {
    fromVersion: 15,
    toVersion: 16,
    purpose: "retain recurring Schedule local-minute identity and DST evidence",
    apply: (database) => {
      database.exec(`
        DROP TRIGGER schedule_occurrences_immutable;
        ALTER TABLE schedule_occurrences
          ADD COLUMN local_minute TEXT NOT NULL DEFAULT '0000-00-00T00:00';
      `);
      const rows = database
        .prepare(
          `
          SELECT occurrence_id, scheduled_at, time_zone
            FROM schedule_occurrences
        `,
        )
        .all() as unknown as readonly {
        readonly occurrence_id: string;
        readonly scheduled_at: string;
        readonly time_zone: string;
      }[];
      const updateLocalMinute = database.prepare(`
        UPDATE schedule_occurrences
           SET local_minute = ?
         WHERE occurrence_id = ?
      `);
      for (const row of rows) {
        updateLocalMinute.run(
          scheduleCalendarMinuteAt(Date.parse(row.scheduled_at), row.time_zone)
            .localMinute,
          row.occurrence_id,
        );
      }
      database.exec(`
        CREATE UNIQUE INDEX schedule_occurrences_by_local_minute
          ON schedule_occurrences (schedule_id, local_minute, time_zone);
        CREATE TRIGGER schedule_occurrences_local_minute_valid
          BEFORE INSERT ON schedule_occurrences
          WHEN
            length(NEW.local_minute) != 16 OR
            NEW.local_minute NOT GLOB
              '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]'
          BEGIN
            SELECT RAISE(ABORT, 'Schedule Occurrence local minute is invalid');
          END;
        CREATE TRIGGER schedule_occurrences_immutable
          BEFORE UPDATE ON schedule_occurrences
          BEGIN
            SELECT RAISE(ABORT, 'Schedule Occurrence is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (16, 15);
      `);
    },
  },
  {
    fromVersion: 16,
    toVersion: 17,
    purpose:
      "retain compact artifact metadata while expiring Output and Result bytes",
    apply: (database) => {
      database.exec(`
        ALTER TABLE attempts ADD COLUMN artifacts_expire_at TEXT;
        CREATE INDEX attempts_by_artifact_expiry
          ON attempts (artifacts_expire_at, attempt_id)
          WHERE artifacts_expire_at IS NOT NULL;
        CREATE TRIGGER attempts_artifact_expiry_immutable
          BEFORE UPDATE OF artifacts_expire_at ON attempts
          WHEN OLD.artifacts_expire_at IS NOT NULL
          BEGIN
            SELECT RAISE(ABORT, 'Attempt artifact expiry is immutable');
          END;
        CREATE TABLE attempt_artifacts (
          artifact_id TEXT PRIMARY KEY CHECK (length(artifact_id) > 0),
          attempt_id TEXT NOT NULL,
          artifact_kind TEXT NOT NULL CHECK (
            artifact_kind IN ('stdout', 'stderr', 'result')
          ),
          total_bytes INTEGER NOT NULL CHECK (total_bytes >= 0),
          sha256 TEXT NOT NULL CHECK (
            length(sha256) = 64 AND sha256 NOT GLOB '*[^0-9a-f]*'
          ),
          expires_at TEXT NOT NULL,
          collection_started_at TEXT,
          expired_at TEXT,
          UNIQUE (attempt_id, artifact_kind),
          FOREIGN KEY (attempt_id) REFERENCES attempts(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          CHECK (expired_at IS NULL OR collection_started_at IS NOT NULL)
        ) STRICT;
        CREATE INDEX attempt_artifacts_by_expiry
          ON attempt_artifacts (expires_at, artifact_id)
          WHERE expired_at IS NULL;
        CREATE TRIGGER attempt_artifacts_metadata_immutable
          BEFORE UPDATE OF
            artifact_id, attempt_id, artifact_kind, total_bytes, sha256,
            expires_at
          ON attempt_artifacts
          BEGIN
            SELECT RAISE(ABORT, 'Artifact metadata is immutable');
          END;
        CREATE TRIGGER attempt_artifacts_expiration_immutable
          BEFORE UPDATE OF collection_started_at, expired_at ON attempt_artifacts
          WHEN OLD.expired_at IS NOT NULL
          BEGIN
            SELECT RAISE(ABORT, 'Artifact expiration is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (17, 16);
      `);
    },
  },
  {
    fromVersion: 17,
    toVersion: 18,
    purpose:
      "persist ownership-fenced active Cancellation requests and outcomes",
    apply: (database) => {
      database.exec(`
        CREATE TABLE attempt_cancellations (
          request_id TEXT PRIMARY KEY CHECK (length(request_id) > 0),
          attempt_id TEXT NOT NULL UNIQUE,
          job_id TEXT NOT NULL,
          ownership_fence TEXT NOT NULL CHECK (length(ownership_fence) > 0),
          requested_at TEXT NOT NULL,
          signal_delivered_at TEXT,
          resolved_at TEXT,
          disposition TEXT NOT NULL CHECK (
            disposition IN ('requested', 'late', 'cancelled', 'superseded', 'unknown')
          ),
          FOREIGN KEY (attempt_id) REFERENCES attempts(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          CHECK (
            (disposition = 'requested' AND signal_delivered_at IS NULL AND resolved_at IS NULL) OR
            (disposition = 'late' AND signal_delivered_at IS NULL AND resolved_at IS NOT NULL) OR
            (disposition IN ('cancelled', 'superseded') AND signal_delivered_at IS NOT NULL AND resolved_at IS NOT NULL) OR
            (disposition = 'unknown' AND resolved_at IS NOT NULL)
          )
        ) STRICT;
        CREATE INDEX attempt_cancellations_by_job
          ON attempt_cancellations (job_id, requested_at, request_id);
        CREATE INDEX attempt_cancellations_pending
          ON attempt_cancellations (requested_at, request_id)
          WHERE disposition = 'requested';
        CREATE TRIGGER attempt_cancellations_association_immutable
          BEFORE UPDATE OF
            request_id, attempt_id, job_id, ownership_fence, requested_at
          ON attempt_cancellations
          BEGIN
            SELECT RAISE(ABORT, 'Cancellation association is immutable');
          END;
        CREATE TRIGGER attempt_cancellations_outcome_immutable
          BEFORE UPDATE OF signal_delivered_at, resolved_at, disposition
          ON attempt_cancellations
          WHEN OLD.disposition != 'requested'
          BEGIN
            SELECT RAISE(ABORT, 'Cancellation outcome is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (18, 17);
      `);
    },
  },
  {
    fromVersion: 18,
    toVersion: 19,
    purpose: "persist ownership-fenced Execution timeout intent and resolution",
    apply: (database) => {
      database.exec(`
        CREATE TABLE attempt_execution_timeouts (
          request_id TEXT PRIMARY KEY CHECK (length(request_id) > 0),
          attempt_id TEXT NOT NULL UNIQUE,
          job_id TEXT NOT NULL,
          ownership_fence TEXT NOT NULL CHECK (length(ownership_fence) > 0),
          timeout_ms INTEGER NOT NULL CHECK (timeout_ms > 0),
          started_at TEXT NOT NULL,
          requested_at TEXT,
          signal_delivered_at TEXT,
          resolved_at TEXT,
          disposition TEXT NOT NULL CHECK (
            disposition IN ('pending', 'requested', 'not_reached', 'late', 'timed_out', 'superseded', 'unknown')
          ),
          automatic_retry_eligible INTEGER CHECK (
            automatic_retry_eligible IN (0, 1)
          ),
          FOREIGN KEY (attempt_id) REFERENCES attempts(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          CHECK (
            (disposition = 'pending' AND requested_at IS NULL AND signal_delivered_at IS NULL AND resolved_at IS NULL AND automatic_retry_eligible IS NULL) OR
            (disposition = 'requested' AND requested_at IS NOT NULL AND signal_delivered_at IS NULL AND resolved_at IS NULL AND automatic_retry_eligible IS NULL) OR
            (disposition = 'not_reached' AND requested_at IS NULL AND signal_delivered_at IS NULL AND resolved_at IS NOT NULL AND automatic_retry_eligible = 0) OR
            (disposition = 'late' AND requested_at IS NOT NULL AND signal_delivered_at IS NULL AND resolved_at IS NOT NULL AND automatic_retry_eligible = 0) OR
            (disposition IN ('timed_out', 'superseded') AND requested_at IS NOT NULL AND signal_delivered_at IS NOT NULL AND resolved_at IS NOT NULL AND automatic_retry_eligible IS NOT NULL) OR
            (disposition = 'unknown' AND requested_at IS NOT NULL AND resolved_at IS NOT NULL AND automatic_retry_eligible = 0)
          )
        ) STRICT;
        CREATE INDEX attempt_execution_timeouts_by_job
          ON attempt_execution_timeouts (job_id, started_at, request_id);
        CREATE INDEX attempt_execution_timeouts_pending
          ON attempt_execution_timeouts (started_at, request_id)
          WHERE disposition = 'pending';
        CREATE INDEX attempt_execution_timeouts_requested
          ON attempt_execution_timeouts (requested_at, request_id)
          WHERE disposition = 'requested';
        CREATE TRIGGER attempt_execution_timeouts_association_immutable
          BEFORE UPDATE OF
            request_id, attempt_id, job_id, ownership_fence, timeout_ms,
            started_at
          ON attempt_execution_timeouts
          BEGIN
            SELECT RAISE(ABORT, 'Execution timeout association is immutable');
          END;
        CREATE TRIGGER attempt_execution_timeouts_resolution_immutable
          BEFORE UPDATE OF
            requested_at, signal_delivered_at, resolved_at, disposition,
            automatic_retry_eligible
          ON attempt_execution_timeouts
          WHEN OLD.disposition NOT IN ('pending', 'requested')
          BEGIN
            SELECT RAISE(ABORT, 'Execution timeout resolution is immutable');
          END;
      `);
      const activeAttempts = database
        .prepare(
          `
          SELECT a.attempt_id, a.job_id, a.ownership_fence, a.claimed_at,
                 j.definition_snapshot_json
            FROM attempts AS a
            JOIN jobs AS j ON j.job_id = a.job_id
           WHERE a.state = 'running'
             AND NOT EXISTS (
               SELECT 1 FROM attempt_unknown_outcomes AS u
                WHERE u.attempt_id = a.attempt_id
             )
        `,
        )
        .all() as unknown as readonly {
        readonly attempt_id: string;
        readonly job_id: string;
        readonly ownership_fence: string;
        readonly claimed_at: string;
        readonly definition_snapshot_json: string;
      }[];
      const insertTimeout = database.prepare(`
        INSERT INTO attempt_execution_timeouts (
          request_id, attempt_id, job_id, ownership_fence, timeout_ms,
          started_at, disposition
        ) VALUES (?, ?, ?, ?, ?, ?, 'pending')
      `);
      for (const attempt of activeAttempts) {
        const snapshot = JSON.parse(attempt.definition_snapshot_json) as {
          readonly executionTimeoutMs?: unknown;
        };
        if (
          !Number.isSafeInteger(snapshot.executionTimeoutMs) ||
          (snapshot.executionTimeoutMs as number) <= 0
        ) {
          continue;
        }
        insertTimeout.run(
          randomUUID(),
          attempt.attempt_id,
          attempt.job_id,
          attempt.ownership_fence,
          snapshot.executionTimeoutMs as number,
          attempt.claimed_at,
        );
      }
      database.exec(`
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (19, 18);
      `);
    },
  },
  {
    fromVersion: 19,
    toVersion: 20,
    purpose:
      "persist automatic Retry eligibility and deterministic backoff evidence",
    apply: (database) => {
      database.exec(`
        CREATE TABLE automatic_retries (
          job_id TEXT NOT NULL,
          failed_attempt_id TEXT NOT NULL UNIQUE,
          failed_attempt_number INTEGER NOT NULL CHECK (failed_attempt_number > 0),
          next_attempt_number INTEGER NOT NULL CHECK (next_attempt_number > 1),
          eligible_at TEXT NOT NULL,
          delay_ms INTEGER NOT NULL CHECK (delay_ms > 0),
          claimed_at TEXT,
          PRIMARY KEY (job_id, next_attempt_number),
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (failed_attempt_id) REFERENCES attempts(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          CHECK (next_attempt_number = failed_attempt_number + 1)
        ) STRICT;
        CREATE UNIQUE INDEX automatic_retries_one_pending_per_job
          ON automatic_retries (job_id)
          WHERE claimed_at IS NULL;
        CREATE INDEX automatic_retries_pending_eligibility
          ON automatic_retries (eligible_at, job_id)
          WHERE claimed_at IS NULL;
        CREATE TRIGGER automatic_retries_attempt_valid
          BEFORE INSERT ON automatic_retries
          WHEN NOT EXISTS (
            SELECT 1 FROM attempts AS a
             WHERE a.attempt_id = NEW.failed_attempt_id
               AND a.job_id = NEW.job_id
               AND a.attempt_number = NEW.failed_attempt_number
               AND (
                 a.state = 'failed' OR
                 EXISTS (
                   SELECT 1 FROM attempt_execution_timeouts AS timeout
                    WHERE timeout.attempt_id = a.attempt_id
                      AND timeout.disposition = 'timed_out'
                 )
               )
          )
          BEGIN
            SELECT RAISE(ABORT, 'Automatic Retry failed Attempt is invalid');
          END;
        CREATE TRIGGER automatic_retries_evidence_immutable
          BEFORE UPDATE OF
            job_id, failed_attempt_id, failed_attempt_number,
            next_attempt_number, eligible_at, delay_ms
          ON automatic_retries
          BEGIN
            SELECT RAISE(ABORT, 'Automatic Retry evidence is immutable');
          END;
        CREATE TRIGGER automatic_retries_claim_immutable
          BEFORE UPDATE OF claimed_at ON automatic_retries
          WHEN OLD.claimed_at IS NOT NULL
          BEGIN
            SELECT RAISE(ABORT, 'Automatic Retry claim is immutable');
          END;
        CREATE TRIGGER automatic_retries_history_retained
          BEFORE DELETE ON automatic_retries
          BEGIN
            SELECT RAISE(ABORT, 'Automatic Retry history is retained');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (20, 19);
      `);
    },
  },
  {
    fromVersion: 20,
    toVersion: 21,
    purpose: "persist direct waiting-Job Cancellation evidence",
    apply: (database) => {
      database.exec(`
        CREATE TABLE waiting_job_cancellations (
          request_id TEXT PRIMARY KEY CHECK (length(request_id) > 0),
          job_id TEXT NOT NULL UNIQUE,
          requested_at TEXT NOT NULL,
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE
        ) STRICT;
        CREATE TRIGGER waiting_job_cancellations_immutable
          BEFORE UPDATE ON waiting_job_cancellations
          BEGIN
            SELECT RAISE(ABORT, 'Waiting Job Cancellation is immutable');
          END;
        CREATE TRIGGER waiting_job_cancellations_history_retained
          BEFORE DELETE ON waiting_job_cancellations
          BEGIN
            SELECT RAISE(ABORT, 'Waiting Job Cancellation history is retained');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (21, 20);
      `);
    },
  },
  {
    fromVersion: 21,
    toVersion: 22,
    purpose:
      "persist idempotent Manual Retry bindings and reserved Attempt identities",
    apply: (database) => {
      database.exec(`
        CREATE TABLE manual_retries (
          recovery_key TEXT PRIMARY KEY
            CHECK (length(CAST(recovery_key AS BLOB)) > 0),
          job_id TEXT NOT NULL,
          attempt_id TEXT NOT NULL UNIQUE CHECK (length(attempt_id) > 0),
          attempt_number INTEGER NOT NULL CHECK (attempt_number > 1),
          requested_at TEXT NOT NULL,
          claimed_at TEXT,
          duplicate_effects_acknowledged INTEGER NOT NULL
            CHECK (duplicate_effects_acknowledged IN (0, 1)),
          UNIQUE (job_id, attempt_number),
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE
        ) STRICT;
        CREATE UNIQUE INDEX manual_retries_one_pending_per_job
          ON manual_retries (job_id)
          WHERE claimed_at IS NULL;
        CREATE INDEX manual_retries_by_job
          ON manual_retries (job_id, attempt_number);
        CREATE TRIGGER manual_retries_binding_immutable
          BEFORE UPDATE OF
            recovery_key, job_id, attempt_id, attempt_number, requested_at,
            duplicate_effects_acknowledged
          ON manual_retries
          BEGIN
            SELECT RAISE(ABORT, 'Manual Retry binding is immutable');
          END;
        CREATE TRIGGER manual_retries_claim_valid
          BEFORE UPDATE OF claimed_at ON manual_retries
          WHEN NEW.claimed_at IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM attempts AS a
             WHERE a.attempt_id = NEW.attempt_id
               AND a.job_id = NEW.job_id
               AND a.attempt_number = NEW.attempt_number
               AND a.state = 'running'
          )
          BEGIN
            SELECT RAISE(ABORT, 'Manual Retry Attempt claim is invalid');
          END;
        CREATE TRIGGER manual_retries_claim_immutable
          BEFORE UPDATE OF claimed_at ON manual_retries
          WHEN OLD.claimed_at IS NOT NULL
          BEGIN
            SELECT RAISE(ABORT, 'Manual Retry claim is immutable');
          END;
        CREATE TRIGGER manual_retries_history_retained
          BEFORE DELETE ON manual_retries
          BEGIN
            SELECT RAISE(ABORT, 'Manual Retry history is retained');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (22, 21);
      `);
    },
  },
  {
    fromVersion: 22,
    toVersion: 23,
    purpose: "add durable enabled-window Schedule accounting frontiers",
    apply: (database) => {
      database.exec(`
        ALTER TABLE schedules ADD COLUMN accounting_frontier_at TEXT;
        ALTER TABLE schedule_occurrences
          ADD COLUMN coalesced_by_fire_once INTEGER NOT NULL DEFAULT 0
            CHECK (coalesced_by_fire_once IN (0, 1));
        CREATE TRIGGER schedule_occurrences_coalescing_valid
          BEFORE INSERT ON schedule_occurrences
          WHEN NEW.coalesced_by_fire_once = 1 AND (
            NEW.status != 'missed' OR NEW.miss_reason != 'late_policy_skip'
          )
          BEGIN
            SELECT RAISE(ABORT, 'Schedule Occurrence coalescing evidence is invalid');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (23, 22);
      `);
    },
  },
  {
    fromVersion: 23,
    toVersion: 24,
    purpose:
      "admit overlap-skipped Schedule Occurrences with durable blocker evidence",
    apply: (database) => {
      database.exec(`
        DROP TRIGGER IF EXISTS schedule_occurrences_overlap_blocker_valid;
        DROP TRIGGER schedule_occurrences_coalescing_valid;
        DROP TRIGGER schedule_occurrences_local_minute_valid;
        DROP TRIGGER schedule_occurrences_immutable;
        DROP TRIGGER jobs_schedule_origin_valid;
        DROP TRIGGER queue_events_occurrence_reference_valid;
        DROP TRIGGER schedules_completion_valid;

        CREATE TABLE schedule_occurrences_v24 (
          occurrence_id TEXT PRIMARY KEY,
          schedule_id TEXT NOT NULL,
          schedule_revision INTEGER NOT NULL CHECK (schedule_revision > 0),
          scheduled_at TEXT NOT NULL,
          accounted_at TEXT NOT NULL,
          time_zone TEXT NOT NULL CHECK (length(time_zone) > 0),
          status TEXT NOT NULL CHECK (
            status IN ('fired', 'missed', 'overlap_skipped')
          ),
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
          overlap_blocking_job_id TEXT,
          overlap_blocking_job_state TEXT CHECK (
            overlap_blocking_job_state IS NULL OR overlap_blocking_job_state IN (
              'queued', 'running', 'retry_wait', 'cancel_requested', 'unknown'
            )
          ),
          overlap_blocking_execution_hold_attempt_id TEXT,
          UNIQUE (schedule_id, scheduled_at),
          FOREIGN KEY (schedule_id, schedule_revision)
            REFERENCES schedule_revisions(schedule_id, revision)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE
            DEFERRABLE INITIALLY DEFERRED,
          FOREIGN KEY (overlap_blocking_job_id) REFERENCES jobs(job_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          FOREIGN KEY (overlap_blocking_execution_hold_attempt_id)
            REFERENCES execution_holds(attempt_id)
            ON DELETE RESTRICT ON UPDATE CASCADE,
          CHECK (
            (status = 'fired' AND miss_reason IS NULL AND job_id IS NOT NULL AND
              overlap_blocking_job_id IS NULL AND
              overlap_blocking_job_state IS NULL AND
              overlap_blocking_execution_hold_attempt_id IS NULL) OR
            (status = 'missed' AND miss_reason IS NOT NULL AND job_id IS NULL AND
              overlap_blocking_job_id IS NULL AND
              overlap_blocking_job_state IS NULL AND
              overlap_blocking_execution_hold_attempt_id IS NULL) OR
            (status = 'overlap_skipped' AND miss_reason IS NULL AND
              job_id IS NULL AND overlap_blocking_job_id IS NOT NULL AND
              overlap_blocking_job_state IS NOT NULL AND (
                (overlap_blocking_job_state = 'unknown' AND
                  overlap_blocking_execution_hold_attempt_id IS NOT NULL) OR
                (overlap_blocking_job_state != 'unknown' AND
                  overlap_blocking_execution_hold_attempt_id IS NULL)
              ))
          )
        ) STRICT;

        INSERT INTO schedule_occurrences_v24 (
          occurrence_id, schedule_id, schedule_revision, scheduled_at,
          accounted_at, time_zone, status, miss_reason, lateness_ms, job_id,
          local_minute, coalesced_by_fire_once,
          overlap_blocking_job_id, overlap_blocking_job_state,
          overlap_blocking_execution_hold_attempt_id
        )
        SELECT
          occurrence_id, schedule_id, schedule_revision, scheduled_at,
          accounted_at, time_zone, status, miss_reason, lateness_ms, job_id,
          local_minute, coalesced_by_fire_once, NULL, NULL, NULL
        FROM schedule_occurrences;

        DROP TABLE schedule_occurrences;
        ALTER TABLE schedule_occurrences_v24 RENAME TO schedule_occurrences;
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
        CREATE TRIGGER schedule_occurrences_overlap_blocker_valid
          BEFORE INSERT ON schedule_occurrences
          WHEN NEW.status = 'overlap_skipped' AND NOT EXISTS (
            SELECT 1
              FROM jobs AS j
              LEFT JOIN execution_holds AS h
                ON h.job_id = j.job_id
               AND h.released_at IS NULL
             WHERE j.job_id = NEW.overlap_blocking_job_id
               AND j.schedule_id = NEW.schedule_id
               AND j.state = NEW.overlap_blocking_job_state
               AND (
                 (j.state IN (
                    'queued', 'running', 'retry_wait', 'cancel_requested'
                  ) AND
                  NEW.overlap_blocking_execution_hold_attempt_id IS NULL) OR
                 (j.state = 'unknown' AND
                  h.attempt_id =
                    NEW.overlap_blocking_execution_hold_attempt_id)
               )
          )
          BEGIN
            SELECT RAISE(ABORT, 'Schedule Occurrence overlap blocker is invalid');
          END;
        CREATE TRIGGER schedule_occurrences_immutable
          BEFORE UPDATE ON schedule_occurrences
          BEGIN
            SELECT RAISE(ABORT, 'Schedule Occurrence is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (24, 23);
      `);
    },
  },
  {
    fromVersion: 24,
    toVersion: 25,
    purpose: "retain optional Labels in immutable Schedule revisions",
    apply: (database) => {
      database.exec(`
        ALTER TABLE schedule_revisions ADD COLUMN label TEXT CHECK (
          label IS NULL OR (
            length(CAST(label AS BLOB)) BETWEEN 1 AND 256 AND
            instr(label, char(0)) = 0
          )
        );
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (25, 24);
      `);
    },
  },
  {
    fromVersion: 25,
    toVersion: 26,
    purpose: "retain optional immutable Labels on manually Triggered Jobs",
    apply: (database) => {
      database.exec(`
        ALTER TABLE jobs ADD COLUMN label TEXT CHECK (
          label IS NULL OR (
            length(CAST(label AS BLOB)) BETWEEN 1 AND 256 AND
            instr(label, char(0)) = 0
          )
        );
        CREATE TRIGGER jobs_label_immutable
          BEFORE UPDATE OF label ON jobs
          BEGIN
            SELECT RAISE(ABORT, 'Job Label is immutable');
          END;
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (26, 25);
      `);
    },
  },
  {
    fromVersion: 26,
    toVersion: 27,
    purpose: "retain trusted local-termination evidence for unknown Attempts",
    apply: (database) => {
      database.exec(`
        ALTER TABLE attempt_unknown_outcomes
          ADD COLUMN termination_evidence TEXT CHECK (
            termination_evidence IS NULL OR termination_evidence = 'host_reboot'
          );
        INSERT INTO omqueue_schema_migrations (version, predecessor_version)
          VALUES (27, 26);
      `);
    },
  },
];

export const QUEUE_SCHEMA_MIGRATIONS: readonly QueueSchemaMigration[] =
  QUEUE_SCHEMA_MIGRATION_STEPS.map(({ fromVersion, toVersion, purpose }) => ({
    fromVersion,
    toVersion,
    purpose,
  }));

export interface QueueMigrationGateResult {
  readonly databasePath: string;
  readonly schemaVersion: typeof CURRENT_QUEUE_SCHEMA_VERSION;
  readonly migratedFrom?: number;
  readonly backupPath?: string;
}

export interface QueueBackupProgress {
  readonly totalPages: number;
  readonly remainingPages: number;
}

export interface QueueMigrationGateOptions {
  /** Narrow deterministic failure seam for transaction rollback tests. */
  readonly afterStep?: (step: QueueSchemaMigration) => void;
  /** Narrow deterministic interruption seam for backup crash tests. */
  readonly backupProgress?: (progress: QueueBackupProgress) => void;
}

interface SchemaInspection {
  readonly version: number;
  readonly empty: boolean;
}

function isNodeError(error: unknown): error is NodeJS.ErrnoException {
  return error instanceof Error && "code" in error;
}

function isMissing(error: unknown): boolean {
  return isNodeError(error) && error.code === "ENOENT";
}

function errorCode(error: unknown): string {
  return isNodeError(error) ? (error.code ?? "UNKNOWN") : "UNKNOWN";
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", `'\\''`)}'`;
}

export function privateFileDiagnostic(
  path: string,
  purpose: string,
  entry: PrivateEntryFacts,
  uid: number | undefined,
): QueueDiagnostic | undefined {
  const actualMode = entry.mode & 0o7777;
  const evidence = {
    path,
    expectedType: "file",
    actualType: entry.type === "file" ? "file" : "other",
    expectedUid: uid ?? "unavailable",
    actualUid: entry.uid,
    expectedMode: "0600",
    actualMode: actualMode.toString(8).padStart(4, "0"),
  };
  const message = `Queue ${purpose} is not an owner-private file.`;
  if (uid === undefined || entry.type !== "file") {
    return {
      code: "PRIVATE_PATH_UNSAFE",
      message,
      evidence,
      nextAction: `Move ${JSON.stringify(path)} aside for inspection, then rerun 'omqueue daemon run'.`,
    };
  }
  if (entry.uid !== uid) {
    return {
      code: "PRIVATE_PATH_UNSAFE",
      message,
      evidence,
      nextAction: ownershipMismatchAction(path, entry.uid, uid),
    };
  }
  if (actualMode !== 0o600) {
    return {
      code: "PRIVATE_PATH_UNSAFE",
      message,
      evidence,
      nextAction: `Run chmod 600 ${shellQuote(path)} as the installation owner, then rerun 'omqueue daemon run'.`,
    };
  }
  return undefined;
}

async function inspectPrivateFile(
  path: string,
  purpose: string,
): Promise<void> {
  const stat = await lstat(path);
  const diagnostic = privateFileDiagnostic(
    path,
    purpose,
    { type: entryType(stat), uid: stat.uid, mode: stat.mode },
    process.getuid?.(),
  );
  if (diagnostic !== undefined) throw new QueueDiagnosticError(diagnostic);
}

async function syncPath(path: string): Promise<void> {
  const handle = await open(path, "r");
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function prepareDatabaseFile(path: string): Promise<void> {
  try {
    await inspectPrivateFile(path, "database");
    return;
  } catch (error) {
    if (!isMissing(error)) throw error;
  }

  let handle;
  try {
    handle = await open(path, "wx", 0o600);
    await handle.chmod(0o600);
    await handle.sync();
    await syncPath(dirname(path));
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "QUEUE_DATABASE_OPEN_FAILED",
        message: "Queue database could not be created privately.",
        evidence: { databasePath: path, errorCode: errorCode(error) },
        nextAction: `Make the Queue state root writable with sufficient capacity, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  } finally {
    await handle?.close().catch(() => undefined);
  }
}

function readSchemaInspection(database: DatabaseSync): SchemaInspection {
  const versionRow = database.prepare("PRAGMA user_version").get() as
    { readonly user_version?: unknown } | undefined;
  const countRow = database
    .prepare(
      "SELECT count(*) AS count FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
    )
    .get() as { readonly count?: unknown } | undefined;
  const version = versionRow?.user_version;
  const objectCount = countRow?.count;
  if (
    !Number.isSafeInteger(version) ||
    (version as number) < 0 ||
    !Number.isSafeInteger(objectCount) ||
    (objectCount as number) < 0
  ) {
    throw new Error("SQLite returned invalid schema metadata");
  }
  return {
    version: version as number,
    empty: objectCount === 0,
  };
}

function inspectDatabaseSchema(path: string): SchemaInspection {
  let database: DatabaseSync | undefined;
  try {
    database = new DatabaseSync(path, { readOnly: true, timeout: 5_000 });
    return readSchemaInspection(database);
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "QUEUE_DATABASE_OPEN_FAILED",
        message: "Queue database schema could not be inspected safely.",
        evidence: { databasePath: path, errorCode: errorCode(error) },
        nextAction: `Inspect ${JSON.stringify(path)} with a compatible SQLite tool, repair or restore it if needed, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  } finally {
    database?.close();
  }
}

function newerSchemaDiagnostic(
  databasePath: string,
  observedVersion: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "QUEUE_DATABASE_SCHEMA_NEWER",
    message: "Queue database schema is newer than this daemon supports.",
    evidence: {
      databasePath,
      observedSchemaVersion: observedVersion,
      supportedSchemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
    },
    nextAction: `Upgrade OMQueue to a daemon that supports Queue database schema ${observedVersion}, then rerun 'omqueue daemon run'.`,
  });
}

function unsupportedOlderSchemaDiagnostic(
  databasePath: string,
  observedVersion: number,
): QueueDiagnosticError {
  return new QueueDiagnosticError({
    code: "QUEUE_DATABASE_SCHEMA_UNSUPPORTED",
    message: "Queue database schema is older than the supported baseline.",
    evidence: {
      databasePath,
      observedSchemaVersion: observedVersion,
      oldestSupportedSchemaVersion: OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION,
      supportedSchemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
    },
    nextAction: `Use a compatible OMQueue version to migrate ${JSON.stringify(databasePath)} to schema ${OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION}, then rerun 'omqueue daemon run'.`,
  });
}

async function readRawSchemaVersion(path: string): Promise<number | undefined> {
  const handle = await open(path, "r");
  try {
    const header = Buffer.alloc(100);
    const { bytesRead } = await handle.read(header, 0, header.length, 0);
    if (bytesRead === 0) return 0;
    if (
      bytesRead < header.length ||
      header.subarray(0, 16).toString("binary") !== "SQLite format 3\0"
    ) {
      return undefined;
    }
    return header.readUInt32BE(60);
  } finally {
    await handle.close();
  }
}

async function recoverInterruptedMigration(
  databasePath: string,
): Promise<void> {
  const journalPath = `${databasePath}-journal`;
  try {
    await inspectPrivateFile(journalPath, "database rollback journal");
  } catch (error) {
    if (isMissing(error)) return;
    throw error;
  }

  const rawSchemaVersion = await readRawSchemaVersion(databasePath);
  if (rawSchemaVersion === undefined) return;
  if (rawSchemaVersion > CURRENT_QUEUE_SCHEMA_VERSION) {
    throw newerSchemaDiagnostic(databasePath, rawSchemaVersion);
  }

  let database: DatabaseSync | undefined;
  try {
    database = new DatabaseSync(databasePath, { timeout: 5_000 });
    readSchemaInspection(database);
  } catch (error) {
    throw new QueueDiagnosticError(
      {
        code: "QUEUE_DATABASE_OPEN_FAILED",
        message: "Interrupted Queue database migration could not be recovered.",
        evidence: { databasePath, errorCode: errorCode(error) },
        nextAction: `Inspect ${JSON.stringify(databasePath)} and its rollback journal with a compatible SQLite tool, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  } finally {
    database?.close();
  }
}

const BACKUP_TEMPORARY_NAME_PATTERN =
  /^\.queue\.pre-migration\.sqlite3\.[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.tmp(?:-(?:journal|wal|shm))?$/u;

async function removeInterruptedBackupFiles(stateRoot: string): Promise<void> {
  const names = (await readdir(stateRoot)).filter((name) =>
    BACKUP_TEMPORARY_NAME_PATTERN.test(name),
  );
  for (const name of names) {
    const path = join(stateRoot, name);
    await inspectPrivateFile(path, "interrupted pre-migration backup");
    await unlink(path);
  }
  if (names.length > 0) await syncPath(stateRoot);
}

async function createPreMigrationBackup(
  database: DatabaseSync,
  stateRoot: string,
  options: QueueMigrationGateOptions,
): Promise<string> {
  const backupPath = join(stateRoot, PRE_MIGRATION_BACKUP_NAME);
  const temporaryPath = join(
    stateRoot,
    `.${PRE_MIGRATION_BACKUP_NAME}.${randomUUID()}.tmp`,
  );

  try {
    await removeInterruptedBackupFiles(stateRoot);
    try {
      await inspectPrivateFile(backupPath, "pre-migration backup");
    } catch (error) {
      if (!isMissing(error)) throw error;
    }

    const handle = await open(temporaryPath, "wx", 0o600);
    try {
      await handle.chmod(0o600);
      await handle.sync();
    } finally {
      await handle.close();
    }

    if (options.backupProgress === undefined) {
      await backup(database, temporaryPath);
    } else {
      await backup(database, temporaryPath, {
        rate: 1,
        progress: options.backupProgress,
      });
    }
    const backupDatabase = new DatabaseSync(temporaryPath, { timeout: 5_000 });
    try {
      backupDatabase.exec("PRAGMA journal_mode = DELETE");
    } finally {
      backupDatabase.close();
    }
    await chmod(temporaryPath, 0o600);
    await inspectPrivateFile(temporaryPath, "pre-migration backup");
    await syncPath(temporaryPath);
    await rename(temporaryPath, backupPath);
    await inspectPrivateFile(backupPath, "pre-migration backup");
    await syncPath(stateRoot);
    return backupPath;
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    throw new QueueDiagnosticError(
      {
        code: "QUEUE_DATABASE_BACKUP_FAILED",
        message: "Queue pre-migration backup could not be created.",
        evidence: {
          databasePath: join(stateRoot, QUEUE_DATABASE_NAME),
          backupPath,
          errorCode: errorCode(error),
        },
        nextAction: `Resolve the filesystem or SQLite error for ${JSON.stringify(backupPath)}, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  } finally {
    for (const suffix of ["", "-journal", "-wal", "-shm"]) {
      await unlink(`${temporaryPath}${suffix}`).catch(() => undefined);
    }
  }
}

function migrationStepsFrom(
  version: number,
): readonly QueueSchemaMigrationStep[] {
  const steps: QueueSchemaMigrationStep[] = [];
  let nextVersion = version;
  while (nextVersion < CURRENT_QUEUE_SCHEMA_VERSION) {
    const step = QUEUE_SCHEMA_MIGRATION_STEPS.find(
      (candidate) => candidate.fromVersion === nextVersion,
    );
    if (step === undefined || step.toVersion <= nextVersion) {
      throw new Error(`No forward Queue schema migration from ${nextVersion}`);
    }
    steps.push(step);
    nextVersion = step.toVersion;
  }
  if (nextVersion !== CURRENT_QUEUE_SCHEMA_VERSION) {
    throw new Error(`Queue schema migration ended at ${nextVersion}`);
  }
  return steps;
}

function migrateTransactionally(
  database: DatabaseSync,
  databasePath: string,
  fromVersion: number,
  backupPath: string | undefined,
  options: QueueMigrationGateOptions,
): void {
  let transactionOpen = false;
  try {
    database.exec("PRAGMA foreign_keys = OFF");
    database.exec("BEGIN IMMEDIATE");
    transactionOpen = true;
    for (const step of migrationStepsFrom(fromVersion)) {
      step.apply(database);
      database.exec(`PRAGMA user_version = ${step.toVersion}`);
      options.afterStep?.({
        fromVersion: step.fromVersion,
        toVersion: step.toVersion,
        purpose: step.purpose,
      });
    }
    const foreignKeyViolations = database
      .prepare("PRAGMA foreign_key_check")
      .all();
    if (foreignKeyViolations.length > 0) {
      throw new Error(
        "Queue migration produced invalid foreign-key references",
      );
    }
    database.exec("COMMIT");
    transactionOpen = false;
    database.exec("PRAGMA foreign_keys = ON");
  } catch (error) {
    let rollbackSucceeded = true;
    if (transactionOpen) {
      try {
        database.exec("ROLLBACK");
      } catch {
        rollbackSucceeded = false;
      }
    }
    database.exec("PRAGMA foreign_keys = ON");
    throw new QueueDiagnosticError(
      {
        code: "QUEUE_DATABASE_MIGRATION_FAILED",
        message: "Queue database migration failed before daemon startup.",
        evidence: {
          databasePath,
          fromSchemaVersion: fromVersion,
          targetSchemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
          preMigrationBackup: backupPath ?? "not required for fresh database",
          rollbackSucceeded,
        },
        nextAction:
          backupPath === undefined
            ? `Inspect ${JSON.stringify(databasePath)}, then rerun 'omqueue daemon run' to initialize it again.`
            : `Keep ${JSON.stringify(backupPath)} available, inspect the Queue database with a compatible OMQueue version, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  }
}

export async function runQueueMigrationGate(
  stateRoot: string,
  options: QueueMigrationGateOptions = {},
): Promise<QueueMigrationGateResult> {
  const databasePath = join(stateRoot, QUEUE_DATABASE_NAME);
  await prepareDatabaseFile(databasePath);
  await recoverInterruptedMigration(databasePath);
  const inspection = inspectDatabaseSchema(databasePath);

  if (inspection.version > CURRENT_QUEUE_SCHEMA_VERSION) {
    throw newerSchemaDiagnostic(databasePath, inspection.version);
  }
  if (inspection.version === CURRENT_QUEUE_SCHEMA_VERSION) {
    return {
      databasePath,
      schemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
    };
  }

  const freshDatabase = inspection.version === 0 && inspection.empty;
  if (
    !freshDatabase &&
    inspection.version < OLDEST_SUPPORTED_QUEUE_SCHEMA_VERSION
  ) {
    throw unsupportedOlderSchemaDiagnostic(databasePath, inspection.version);
  }

  let database: DatabaseSync | undefined;
  try {
    database = new DatabaseSync(databasePath, { timeout: 5_000 });
    const repeatedInspection = readSchemaInspection(database);
    if (
      repeatedInspection.version !== inspection.version ||
      repeatedInspection.empty !== inspection.empty
    ) {
      throw new QueueDiagnosticError({
        code: "QUEUE_DATABASE_SCHEMA_CHANGED",
        message: "Queue database schema changed during startup inspection.",
        evidence: {
          databasePath,
          firstObservedSchemaVersion: inspection.version,
          secondObservedSchemaVersion: repeatedInspection.version,
        },
        nextAction:
          "Stop external SQLite writers, then rerun 'omqueue daemon run'.",
      });
    }

    const backupPath = freshDatabase
      ? undefined
      : await createPreMigrationBackup(database, stateRoot, options);
    migrateTransactionally(
      database,
      databasePath,
      inspection.version,
      backupPath,
      options,
    );
    return {
      databasePath,
      schemaVersion: CURRENT_QUEUE_SCHEMA_VERSION,
      ...(freshDatabase ? {} : { migratedFrom: inspection.version }),
      ...(backupPath === undefined ? {} : { backupPath }),
    };
  } catch (error) {
    if (isQueueDiagnosticError(error)) throw error;
    throw new QueueDiagnosticError(
      {
        code: "QUEUE_DATABASE_OPEN_FAILED",
        message: "Queue database could not be opened for migration.",
        evidence: { databasePath, errorCode: errorCode(error) },
        nextAction: `Inspect ${JSON.stringify(databasePath)} and stop external SQLite writers, then rerun 'omqueue daemon run'.`,
      },
      { cause: error },
    );
  } finally {
    database?.close();
  }
}
