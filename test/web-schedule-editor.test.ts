import assert from "node:assert/strict";
import { test } from "node:test";
import { QueueDiagnosticError } from "../src/diagnostic.js";
import {
  parseWebScheduleApplyIntent,
  WebScheduleInteractions,
} from "../src/web-schedule-editor.js";

const interactionId = "a0000000-0000-4000-8000-000000000001";

function relativeIntent() {
  return parseWebScheduleApplyIntent({
    interactionId,
    enable: true,
    schedule: {
      definitionId: "definition-1",
      inputDocument: '{"subject":"unchanged"}',
      timeZone: "America/New_York",
      latePolicy: "skip",
      timing: { mode: "relative", delay: "1.25", unit: "minutes" },
    },
  });
}

test("Schedule editor converts a strict relative delay upward once and preserves exact Trigger JSON", () => {
  const interactions = new WebScheduleInteractions(
    10,
    () => new Date("2028-03-12T06:59:30.001Z"),
  );
  const first = interactions.bind(relativeIntent());
  const replay = interactions.bind(relativeIntent());

  assert.equal(first, replay);
  assert.equal(first.document.at, "2028-03-12T07:01:00.000Z");
  assert.equal(first.relativeConversion?.convertedAt, first.document.at);
  assert.equal(first.relativeConversion?.rounding, "up_to_whole_minute");
  assert.deepEqual(first.document.triggerInput, { subject: "unchanged" });
  assert.equal(first.document.timeZone, "America/New_York");
});

test("Schedule editor keeps every accepted positive delay in a future whole minute", () => {
  const interaction = new WebScheduleInteractions(
    10,
    () => new Date("2028-03-12T07:00:00.000Z"),
  ).bind(
    parseWebScheduleApplyIntent({
      ...relativeIntent(),
      schedule: {
        ...relativeIntent().schedule,
        timing: {
          mode: "relative",
          delay: "0.000000000000000000001",
          unit: "minutes",
        },
      },
    }),
  );

  assert.equal(interaction.document.at, "2028-03-12T07:01:00.000Z");
});

test("Schedule editor rejects unknown shapes, natural language, invalid zones, and changed interaction replay", () => {
  assert.throws(
    () =>
      parseWebScheduleApplyIntent({
        ...relativeIntent(),
        operation: "schedule enable",
      }),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "WEB_SCHEDULE_APPLY_INTENT_INVALID",
  );
  assert.throws(
    () =>
      parseWebScheduleApplyIntent({
        ...relativeIntent(),
        schedule: {
          ...relativeIntent().schedule,
          timing: { mode: "relative", delay: "tomorrow", unit: "minutes" },
        },
      }),
    QueueDiagnosticError,
  );
  const interactions = new WebScheduleInteractions(10);
  interactions.bind(relativeIntent());
  assert.throws(
    () =>
      interactions.bind({
        ...relativeIntent(),
        enable: false,
      }),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "WEB_SCHEDULE_APPLY_INTENT_CONFLICT",
  );
});

test("Schedule editor canonicalizes cron and validates IANA zones through the Schedule contract", () => {
  const interactions = new WebScheduleInteractions(10);
  const cron = interactions.bind(
    parseWebScheduleApplyIntent({
      interactionId,
      enable: false,
      schedule: {
        definitionId: "definition-1",
        inputDocument: "null",
        timeZone: "US/Eastern",
        latePolicy: "fire_once",
        timing: { mode: "cron", cron: "0,30 9-17 * * 1-5" },
      },
    }),
  );
  assert.equal(cron.document.timeZone, "America/New_York");
  assert.equal(
    cron.document.cron,
    "0,30 9,10,11,12,13,14,15,16,17 * * 1,2,3,4,5",
  );
  assert.throws(
    () =>
      new WebScheduleInteractions(10).bind(
        parseWebScheduleApplyIntent({
          interactionId,
          enable: false,
          schedule: {
            definitionId: "definition-1",
            inputDocument: "null",
            timeZone: "Not/A_Zone",
            latePolicy: "skip",
            timing: { mode: "at", at: "2030-01-01T00:00:00Z" },
          },
        }),
      ),
    (error: unknown) =>
      error instanceof QueueDiagnosticError &&
      error.diagnostic.code === "SCHEDULE_APPLY_INVALID" &&
      error.diagnostic.evidence.path === "/timeZone",
  );
});
