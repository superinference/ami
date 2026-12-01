// Split from config.ts by hand extraction (wave).
import { JSONC_PARSE_CACHE_MAX_BYTES, JSONC_PARSE_CACHE_MAX_ENTRIES, stripBom, stripJsoncComments, stripJsoncTrailingCommas } from './config-strip-jsonc-comments';
import { jsonHooks } from './config-fs-hooks';
/** prepared-JSONC-string → the parsed value (pristine; callers get a clone). */
const jsoncParseCache = new Map<string, unknown>();

/**
 * Canonical JSONC parse used by EVERY AMI config loader: strip a leading BOM, strip
 * `//` + block comments, tolerate a trailing comma, then `JSON.parse`. The parse is
 * MEMOIZED by the prepared content (bounded LRU, small inputs only) so re-reading an
 * unchanged file across the project/local/global waterfall (and repeated `/doctor`
 * diagnostic sweeps) parses it once instead of on every pass. The cache always holds
 * the pristine parsed tree and every caller receives a `structuredClone`, so a caller
 * mutating its config (e.g. {@link salvageManagedConfig}) can never corrupt a shared
 * cached value. Routes through {@link jsonHooks.parse} so the test parse-seam still
 * applies. Parity: the reference's `parseJsonc` + `safeParseJSON` LRU memoization.
 */
export function parseJsonc(raw: string): unknown {
  const prepared = stripJsoncTrailingCommas(stripJsoncComments(stripBom(raw)));
  if (prepared.length > JSONC_PARSE_CACHE_MAX_BYTES) {
    return jsonHooks.parse(prepared);
  }
  if (jsoncParseCache.has(prepared)) {
    const cached = jsoncParseCache.get(prepared);
    // LRU bump: re-insert so the most-recently-used key is evicted last.
    jsoncParseCache.delete(prepared);
    jsoncParseCache.set(prepared, cached);
    return structuredClone(cached);
  }
  const parsed = jsonHooks.parse(prepared);
  jsoncParseCache.set(prepared, parsed);
  if (jsoncParseCache.size > JSONC_PARSE_CACHE_MAX_ENTRIES) {
    const oldest = jsoncParseCache.keys().next().value as string;
    jsoncParseCache.delete(oldest);
  }
  return structuredClone(parsed);
}
export function clearJsoncParseCache(): void { jsoncParseCache.clear(); }
