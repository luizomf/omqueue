export const MAX_LABEL_UTF8_BYTES = 256;

export interface LabelValidationFailure {
  readonly reason: string;
}

export function isWellFormedUnicode(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const codeUnit = value.charCodeAt(index);
    if (codeUnit >= 0xd800 && codeUnit <= 0xdbff) {
      if (index + 1 >= value.length) return false;
      const next = value.charCodeAt(index + 1);
      if (next < 0xdc00 || next > 0xdfff) return false;
      index += 1;
    } else if (codeUnit >= 0xdc00 && codeUnit <= 0xdfff) {
      return false;
    }
  }
  return true;
}

export function labelValidationFailure(
  value: unknown,
): LabelValidationFailure | undefined {
  if (typeof value !== "string") {
    return { reason: "expected a string when present" };
  }
  if (!isWellFormedUnicode(value)) {
    return { reason: "string contains an unpaired surrogate code unit" };
  }
  if (value.includes("\0")) {
    return { reason: "string contains a null byte" };
  }
  if (/^[\p{White_Space}\uFEFF]*$/u.test(value)) {
    return { reason: "expected a nonblank string" };
  }
  const utf8Bytes = Buffer.byteLength(value, "utf8");
  if (utf8Bytes > MAX_LABEL_UTF8_BYTES) {
    return {
      reason: `UTF-8 representation is ${utf8Bytes} bytes; maximum is ${MAX_LABEL_UTF8_BYTES}`,
    };
  }
  return undefined;
}
