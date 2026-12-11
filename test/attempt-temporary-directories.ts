import assert from "node:assert/strict";
import { lstat, readdir } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  attemptTemporaryDirectory,
  removeAttemptTemporaryDirectory,
} from "../src/attempt-protocol.js";

interface AttemptRow {
  readonly attempt_id: string;
  readonly state: string;
  readonly unknown_attempt_id: string | null;
}

/**
 * Settle the per-Attempt TMPDIRs (`/tmp/omq-*`) of every Queue under a test
 * fixture root, right before the root is deleted, so `npm test` leaves none
 * behind (#209). A cleanly terminal Attempt must already have lost its
 * directory; that assertion is the suite's regression check. Attempts a test
 * left running or unknown keep theirs by design, so those are removed here
 * through the production helper. Call it after the test's daemon stops.
 */
export async function settleAttemptTemporaryDirectories(
  root: string,
): Promise<void> {
  let entries: string[];
  try {
    entries = await readdir(root, { recursive: true });
  } catch {
    return;
  }
  const lingering: string[] = [];
  for (const entry of entries) {
    if (basename(entry) !== "queue.sqlite3") continue;
    const stateRoot = dirname(join(root, entry));
    for (const row of readAttempts(join(root, entry))) {
      const confirmedTerminal =
        row.unknown_attempt_id === null && row.state !== "running";
      if (confirmedTerminal && (await exists(row.attempt_id))) {
        lingering.push(row.attempt_id);
      }
      await removeAttemptTemporaryDirectory(stateRoot, row.attempt_id);
    }
  }
  assert.deepEqual(
    lingering,
    [],
    "terminal Attempts must not leave their TMPDIR behind",
  );
}

function readAttempts(databasePath: string): readonly AttemptRow[] {
  try {
    const database = new DatabaseSync(databasePath, { readOnly: true });
    try {
      return database
        .prepare(
          `SELECT a.attempt_id, a.state, u.attempt_id AS unknown_attempt_id
             FROM attempts AS a
             LEFT JOIN attempt_unknown_outcomes AS u
               ON u.attempt_id = a.attempt_id`,
        )
        .all() as unknown as AttemptRow[];
    } finally {
      database.close();
    }
  } catch (error) {
    // A fixture from before Attempts existed has nothing to settle; any other
    // failure must not silently switch the check off.
    if (error instanceof Error && /no such table/u.test(error.message)) {
      return [];
    }
    throw error;
  }
}

async function exists(attemptId: string): Promise<boolean> {
  try {
    await lstat(attemptTemporaryDirectory(attemptId));
    return true;
  } catch {
    return false;
  }
}
