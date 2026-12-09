import assert from "node:assert/strict";
import { test } from "node:test";
import { ownedEntryDiagnostic } from "../src/host-config.js";
import { privateFileDiagnostic } from "../src/sqlite-state.js";

const USER_UID = 501;
const ROOT_UID = 0;

function assertIdentityGuidance(nextAction: string, ownerUid: number): void {
  assert.match(nextAction, /Verify which account/u);
  assert.match(nextAction, new RegExp(`UID ${ownerUid}\\b`, "u"));
  assert.match(nextAction, /chmod cannot change ownership/u);
  assert.doesNotMatch(nextAction, /\bchown \d/u);
  assert.doesNotMatch(nextAction, /\bRun chmod\b/u);
  assert.doesNotMatch(nextAction, /Move .* aside/u);
}

test("a root caller on a normal user's Queue is directed to verify service identity, not chown to root", () => {
  const diagnostic = ownedEntryDiagnostic(
    "/home/user/.local/state/omqueue",
    "directory",
    { type: "directory", uid: USER_UID, mode: 0o700 },
    ROOT_UID,
  );
  assert.ok(diagnostic !== undefined);
  assert.equal(diagnostic.code, "PRIVATE_PATH_UNSAFE");
  assert.deepEqual(diagnostic.evidence, {
    path: "/home/user/.local/state/omqueue",
    expectedUid: ROOT_UID,
    actualUid: USER_UID,
  });
  assertIdentityGuidance(diagnostic.nextAction, USER_UID);
});

test("an owner and mode mismatch reports ownership first without implying chmod fixes it", () => {
  const diagnostic = ownedEntryDiagnostic(
    "/home/user/.config/omqueue/config.json",
    "file",
    { type: "file", uid: USER_UID, mode: 0o644 },
    ROOT_UID,
  );
  assert.ok(diagnostic !== undefined);
  assertIdentityGuidance(diagnostic.nextAction, USER_UID);
});

test("a mode-only failure keeps the owner's chmod repair", () => {
  const directory = ownedEntryDiagnostic(
    "/home/user/.local/state/omqueue",
    "directory",
    { type: "directory", uid: USER_UID, mode: 0o755 },
    USER_UID,
  );
  assert.ok(directory !== undefined);
  assert.equal(
    directory.nextAction,
    "Run chmod 700 '/home/user/.local/state/omqueue' as the installation owner, then retry.",
  );
  assert.equal(
    ownedEntryDiagnostic(
      "/home/user/.local/state/omqueue",
      "directory",
      { type: "directory", uid: USER_UID, mode: 0o700 },
      USER_UID,
    ),
    undefined,
  );
});

test("a database owner mismatch gives identity guidance instead of chmod or moving the database aside", () => {
  const diagnostic = privateFileDiagnostic(
    "/home/user/.local/state/omqueue/queue.sqlite3",
    "database",
    { type: "file", uid: USER_UID, mode: 0o600 },
    ROOT_UID,
  );
  assert.ok(diagnostic !== undefined);
  assert.equal(diagnostic.code, "PRIVATE_PATH_UNSAFE");
  assert.equal(diagnostic.evidence.expectedUid, ROOT_UID);
  assert.equal(diagnostic.evidence.actualUid, USER_UID);
  assertIdentityGuidance(diagnostic.nextAction, USER_UID);
});

test("a database mode-only failure keeps the owner's chmod repair", () => {
  const diagnostic = privateFileDiagnostic(
    "/home/user/.local/state/omqueue/queue.sqlite3",
    "database",
    { type: "file", uid: USER_UID, mode: 0o644 },
    USER_UID,
  );
  assert.ok(diagnostic !== undefined);
  assert.match(diagnostic.nextAction, /^Run chmod 600 '/u);
  assert.doesNotMatch(diagnostic.nextAction, /Move .* aside/u);
  assert.equal(
    privateFileDiagnostic(
      "/home/user/.local/state/omqueue/queue.sqlite3",
      "database",
      { type: "file", uid: USER_UID, mode: 0o600 },
      USER_UID,
    ),
    undefined,
  );
});
