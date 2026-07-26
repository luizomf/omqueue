import type { DefinitionReadinessPage } from "./definition-readiness.js";

export interface QueueDiagnostic {
  readonly code: string;
  readonly message: string;
  readonly evidence: Readonly<Record<string, string | number | boolean>>;
  readonly nextAction: string;
  readonly readiness?: DefinitionReadinessPage;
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
