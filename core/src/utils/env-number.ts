/**
 * Read a positive whole-number setting from an environment variable.
 *
 * Only plain digits are accepted, plus a `k` suffix (64k = 64000) when
 * `allowK` is set. Anything else (60s, 1.5, 10ms, an empty string) returns
 * undefined so the caller uses its default, instead of `parseInt` silently
 * reading the leading digits.
 */
export function parseEnvNumber(raw: string | undefined, opts: { allowK?: boolean } = {}): number | undefined {
  const m = /^\s*(\d+)(k)?\s*$/i.exec(raw ?? '');
  if (!m || (m[2] && !opts.allowK)) return undefined;
  const n = Number(m[1]) * (m[2] ? 1000 : 1);
  return Number.isSafeInteger(n) && n > 0 ? n : undefined;
}
