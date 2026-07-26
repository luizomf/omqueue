import { createHash } from "node:crypto";

export type JsonPrimitive = null | boolean | number | string;
export type JsonValue =
  JsonPrimitive | readonly JsonValue[] | { readonly [key: string]: JsonValue };

function canonicalArrayIndex(key: string): number | undefined {
  const value = Number(key);
  return Number.isInteger(value) &&
    value >= 0 &&
    value < 4_294_967_295 &&
    String(value) === key
    ? value
    : undefined;
}

function canonicalObjectKeys(object: Record<string, unknown>): string[] {
  return Object.keys(object).sort((left, right) => {
    const leftIndex = canonicalArrayIndex(left);
    const rightIndex = canonicalArrayIndex(right);
    if (leftIndex !== undefined && rightIndex !== undefined) {
      return leftIndex - rightIndex;
    }
    if (leftIndex !== undefined) return -1;
    if (rightIndex !== undefined) return 1;
    return left < right ? -1 : left > right ? 1 : 0;
  });
}

type CanonicalTask =
  | { readonly kind: "value"; readonly value: unknown; readonly path: string }
  | { readonly kind: "emit"; readonly text: string }
  | { readonly kind: "leave"; readonly value: object };

function canonicalize(root: unknown): string {
  const chunks: string[] = [];
  const ancestors = new Set<object>();
  const tasks: CanonicalTask[] = [{ kind: "value", value: root, path: "/" }];

  while (tasks.length > 0) {
    const task = tasks.pop();
    if (task === undefined) break;
    if (task.kind === "emit") {
      chunks.push(task.text);
      continue;
    }
    if (task.kind === "leave") {
      ancestors.delete(task.value);
      continue;
    }

    const { value, path } = task;
    if (value === null) {
      chunks.push("null");
      continue;
    }
    if (typeof value === "boolean" || typeof value === "string") {
      chunks.push(JSON.stringify(value));
      continue;
    }
    if (typeof value === "number") {
      if (!Number.isFinite(value)) {
        throw new TypeError(`JSON number at ${path} must be finite`);
      }
      chunks.push(JSON.stringify(value));
      continue;
    }
    if (typeof value !== "object") {
      throw new TypeError(`Value at ${path} is not representable as JSON`);
    }
    if (ancestors.has(value)) {
      throw new TypeError(`Value at ${path} contains a JSON cycle`);
    }
    ancestors.add(value);

    if (Array.isArray(value)) {
      chunks.push("[");
      tasks.push({ kind: "leave", value });
      tasks.push({ kind: "emit", text: "]" });
      for (let index = value.length - 1; index >= 0; index -= 1) {
        if (!Object.hasOwn(value, index)) {
          throw new TypeError(`Array at ${path} is sparse`);
        }
        tasks.push({
          kind: "value",
          value: value[index],
          path: `${path}/${index}`,
        });
        if (index > 0) tasks.push({ kind: "emit", text: "," });
      }
      continue;
    }

    const prototype = Object.getPrototypeOf(value) as unknown;
    if (prototype !== Object.prototype && prototype !== null) {
      throw new TypeError(`Object at ${path} is not a plain JSON object`);
    }

    const object = value as Record<string, unknown>;
    const keys = canonicalObjectKeys(object);
    chunks.push("{");
    tasks.push({ kind: "leave", value });
    tasks.push({ kind: "emit", text: "}" });
    for (let index = keys.length - 1; index >= 0; index -= 1) {
      const key = keys[index];
      if (key === undefined) continue;
      tasks.push({
        kind: "value",
        value: object[key],
        path: `${path}/${key}`,
      });
      tasks.push({ kind: "emit", text: `${JSON.stringify(key)}:` });
      if (index > 0) tasks.push({ kind: "emit", text: "," });
    }
  }

  return chunks.join("");
}

/**
 * Canonical OMQueue JSON: no insignificant whitespace; canonical array-index
 * object keys ordered numerically before other keys ordered by JavaScript
 * UTF-16 code units; arrays retain order; strings and finite numbers use
 * JSON.stringify's ECMAScript JSON representation.
 */
export function canonicalJson(value: unknown): string {
  return canonicalize(value);
}

export function canonicalJsonByteLength(value: unknown): number {
  return Buffer.byteLength(canonicalJson(value), "utf8");
}

export function hashCanonicalJson(value: unknown): string {
  return createHash("sha256")
    .update(canonicalJson(value), "utf8")
    .digest("hex");
}

export function hashUtf8(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}
