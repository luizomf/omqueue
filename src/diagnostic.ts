import type { DefinitionProtectionPage } from "./definition-protection.js";
import type { DefinitionReadinessPage } from "./definition-readiness.js";
import type { TriggerValidationPage } from "./trigger.js";

export interface QueueDiagnostic {
  readonly code: string;
  readonly message: string;
  readonly evidence: Readonly<Record<string, string | number | boolean>>;
  readonly nextAction: string;
  readonly readiness?: DefinitionReadinessPage;
  readonly validation?: TriggerValidationPage;
  readonly protection?: DefinitionProtectionPage;
}

export class QueueDiagnosticError extends Error {
  readonly diagnostic: QueueDiagnostic;

  constructor(diagnostic: QueueDiagnostic, options?: ErrorOptions) {
    super(diagnostic.message, options);
    this.name = "QueueDiagnosticError";
    this.diagnostic = diagnostic;
  }
}

export function isQueueDiagnosticError(
  error: unknown,
): error is QueueDiagnosticError {
  return error instanceof QueueDiagnosticError;
}

/** Filesystem facts that private-path checks judge, without following links. */
export interface PrivateEntryFacts {
  readonly type: "directory" | "file" | "symlink" | "other";
  readonly uid: number;
  readonly mode: number;
}

/**
 * Guidance for a Queue-owned path whose owner is not the running account.
 * The usual cause is the wrong caller (root, or a system service against a
 * user Queue), which chmod or a chown to the caller would make worse.
 */
export function ownershipMismatchAction(
  path: string,
  ownerUid: number,
  currentUid: number,
): string {
  return (
    `${JSON.stringify(path)} belongs to UID ${ownerUid}, but this OMQueue process runs as UID ${currentUid}. ` +
    `Verify which account is meant to run this Queue: if this process or its service runs as the wrong account (for example root or a system-level unit), stop it and run OMQueue as UID ${ownerUid}. ` +
    "Only if the owner itself is wrong, back up the Queue and have an authorized administrator correct ownership; chmod cannot change ownership. Keep all Queue state."
  );
}

export function entryType(stat: {
  isSymbolicLink(): boolean;
  isDirectory(): boolean;
  isFile(): boolean;
}): PrivateEntryFacts["type"] {
  if (stat.isSymbolicLink()) return "symlink";
  if (stat.isDirectory()) return "directory";
  return stat.isFile() ? "file" : "other";
}
