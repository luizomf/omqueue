import { canonicalJson, hashUtf8 } from "./canonical-json.js";
import type {
  DefinitionStatus,
  DiagnosticFinding,
  DiagnosticSummaryEntry,
} from "./definition-readiness.js";

const DEFAULT_FINDING_LIMIT = 50;
export const MAX_DEFINITION_PROTECTION_FINDING_LIMIT = 200;
export const DEFAULT_DEFINITION_PROTECTION_PAGE_BYTES = 64 * 1024;
export const MAX_DEFINITION_PROTECTION_PAGE_BYTES = 1024 * 1024;
const CONTINUATION_RESERVE_BYTES = 4 * 1024;

export type DefinitionProtectionOperation =
  "definition apply" | "definition archive";

export interface DefinitionProtectionEvaluation {
  readonly operation: DefinitionProtectionOperation;
  readonly definitionId: string;
  readonly definitionStatus: DefinitionStatus;
  readonly currentRevision: number;
  readonly candidateRevision: number;
  readonly checkedAt: string;
  readonly summary: readonly DiagnosticSummaryEntry[];
  readonly findings: readonly DiagnosticFinding[];
  readonly fingerprint: string;
}

export interface DefinitionProtectionPage {
  readonly operation: DefinitionProtectionOperation;
  readonly definitionId: string;
  readonly definitionStatus: DefinitionStatus;
  readonly currentRevision: number;
  readonly candidateRevision: number;
  readonly checkedAt: string;
  readonly summary: readonly DiagnosticSummaryEntry[];
  readonly findings: readonly DiagnosticFinding[];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
  readonly nextAction: string;
}

export interface DefinitionProtectionCursorExpectation {
  readonly definitionStatus: DefinitionStatus;
  readonly currentRevision: number;
  readonly candidateRevision: number;
  readonly fingerprint: string;
}

export function summarizeDefinitionProtectionFindings(
  findings: readonly DiagnosticFinding[],
): readonly DiagnosticSummaryEntry[] {
  const counts = new Map<string, number>();
  for (const finding of findings) {
    counts.set(finding.code, (counts.get(finding.code) ?? 0) + 1);
  }
  return [...counts.entries()]
    .sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
    .map(([code, count]) => ({ code, severity: "error", count }) as const);
}

export function fingerprintDefinitionProtection(
  evaluation: Omit<DefinitionProtectionEvaluation, "checkedAt" | "fingerprint">,
  sources: unknown,
): string {
  return hashUtf8(
    canonicalJson({
      operation: evaluation.operation,
      definitionId: evaluation.definitionId,
      definitionStatus: evaluation.definitionStatus,
      currentRevision: evaluation.currentRevision,
      candidateRevision: evaluation.candidateRevision,
      summary: evaluation.summary,
      findings: evaluation.findings,
      sources,
    }),
  );
}

export function pageDefinitionProtectionFindingLimit(
  limit: number | undefined,
): number {
  if (limit === undefined) return DEFAULT_FINDING_LIMIT;
  return Math.min(limit, MAX_DEFINITION_PROTECTION_FINDING_LIMIT);
}

export function buildDefinitionProtectionPage(
  evaluation: DefinitionProtectionEvaluation,
  limit = DEFAULT_FINDING_LIMIT,
  offset = 0,
  nextCursor?: string,
  nextAction?: string,
): DefinitionProtectionPage {
  const safeLimit = pageDefinitionProtectionFindingLimit(limit);
  const maximumBytes =
    safeLimit <= DEFAULT_FINDING_LIMIT
      ? DEFAULT_DEFINITION_PROTECTION_PAGE_BYTES
      : MAX_DEFINITION_PROTECTION_PAGE_BYTES;
  const findings: DiagnosticFinding[] = [];
  let usedBytes =
    Buffer.byteLength(
      JSON.stringify({
        operation: evaluation.operation,
        definitionId: evaluation.definitionId,
        definitionStatus: evaluation.definitionStatus,
        currentRevision: evaluation.currentRevision,
        candidateRevision: evaluation.candidateRevision,
        checkedAt: evaluation.checkedAt,
        summary: evaluation.summary,
        findings: [],
      }),
      "utf8",
    ) + CONTINUATION_RESERVE_BYTES;

  for (let index = offset; index < evaluation.findings.length; index += 1) {
    const finding = evaluation.findings[index];
    if (finding === undefined || findings.length >= safeLimit) break;
    const findingBytes = Buffer.byteLength(JSON.stringify(finding), "utf8");
    if (usedBytes + findingBytes > maximumBytes) break;
    findings.push(finding);
    usedBytes += findingBytes;
  }

  const hasMore = offset + findings.length < evaluation.findings.length;
  return {
    operation: evaluation.operation,
    definitionId: evaluation.definitionId,
    definitionStatus: evaluation.definitionStatus,
    currentRevision: evaluation.currentRevision,
    candidateRevision: evaluation.candidateRevision,
    checkedAt: evaluation.checkedAt,
    summary: evaluation.summary,
    findings,
    hasMore,
    ...(hasMore && nextCursor !== undefined ? { nextCursor } : {}),
    nextAction:
      nextAction ??
      (hasMore
        ? "Repeat the rejected Definition operation with its returned cursor and otherwise identical request."
        : "No further Definition protection page is available; this evaluation is complete."),
  };
}
