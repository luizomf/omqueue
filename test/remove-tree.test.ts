import assert from "node:assert/strict";
import { readdir, readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

// Compiled to dist/test/, so the sources sit two levels up.
const testSources = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "..",
  "test",
);

test("test teardowns remove temporary trees with REMOVE_TREE's retries", async () => {
  const offenders: string[] = [];
  for (const name of await readdir(testSources)) {
    if (!name.endsWith(".ts")) continue;
    const source = await readFile(join(testSources, name), "utf8");
    for (const match of source.matchAll(/\brm\([^;]*?\brecursive: true\b/gu)) {
      const line = source.slice(0, match.index).split("\n").length;
      offenders.push(`${name}:${line}`);
    }
  }
  assert.deepEqual(
    offenders,
    [],
    "a recursive rm without REMOVE_TREE can fail teardown with ENOTEMPTY (#215)",
  );
});
