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
