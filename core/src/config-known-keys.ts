// Split from config.ts by hand extraction (wave).
import { escapeRegExp } from './utils/string';
import { levenshteinDistance } from './tools/path-suggest';
import { CONFIG_SCHEMA_URL, PROJECT_CONFIG_ENUMS, PROJECT_CONFIG_FIELD_TYPES, configFieldTypeLabel } from './config-config-diagnostic';
import type { ConfigJSONSchema, ConfigSchemaProperty } from './config-config-diagnostic';
import { configFieldTypeToSchemaNode } from './config-validate-project-config-values';
import { parseJsonc } from './config-parse-jsonc';
import type { ProjectConfig } from './config';

/**
 * The complete set of recognized top-level `ProjectConfig` keys, derived from the two
 * validation tables above (their union is exactly the `ProjectConfig` interface, so this
 * self-updates whenever a new field is added for validation — no hand-maintained list to
 * drift). Used by {@link findUnknownConfigKeys} to surface typos. Parity: the reference
 * warns on unrecognized settings keys rather than silently ignoring them.
 */
export const KNOWN_CONFIG_KEYS: ReadonlySet<string> = new Set<string>([
  ...PROJECT_CONFIG_FIELD_TYPES.map(([k]) => k as string),
  ...PROJECT_CONFIG_ENUMS.map(([k]) => k as string),
  // Fields with a union/custom shape not expressible in the single-type table above are
  // validated bespoke in {@link validateProjectConfigValues} but must still count as
  // recognized keys so they never surface as a spurious unknown-key typo warning.
  'statusLine',
  'strictPluginOnlyCustomization',
  // Editor-only JSON-Schema reference key (parity: the reference's `$schema` support). A
  // config file may carry `"$schema": "<url>"` so an editor offers autocomplete /
  // live validation of the known knobs ({@link getConfigJSONSchema}); it is meta, never
  // an engine knob, so it is recognized (no spurious unknown-key warning) and skipped by
  // {@link validateProjectConfigValues} (which only iterates the typed field tables).
  '$schema',
]);

/**
 * Return the top-level keys of `config` that are NOT recognized {@link KNOWN_CONFIG_KEYS}.
 * A non-empty result signals a likely typo (e.g. `"modle"` for `"model"`) or a stale key;
 * the loader surfaces these as an advisory `unknown-key` diagnostic (the config still
 * loads — unknown keys are ignored, never fatal). Parity: the reference surfaces
 * unrecognized settings so misspellings don't silently take no effect.
 */
export function findUnknownConfigKeys(config: ProjectConfig): string[] {
  return Object.keys(config).filter(k => !KNOWN_CONFIG_KEYS.has(k));
}

/**
 * Best-effort detection of whether the RAW text of a config file sets `key` as a
 * top-level property — even when the file does NOT parse. A fatal syntax error makes
 * {@link loadConfigFileChecked} skip the whole file, so the structured config can no
 * longer be inspected; this operates on the bytes so a user's INTENT survives a
 * broken file. Two tiers:
 *
 *  1. If the text parses to a JSON object, the answer is exact: an own-property check.
 *  2. Otherwise (unparseable / not-an-object) fall back to a property-name scan: `key`
 *     appearing as a JSON member name (`"<key>"` followed by `:`, at the start or after
 *     a `{` / `,` / whitespace). A key that appears only inside a string VALUE does not
 *     match, keeping false positives low.
 *
 * Parity: the reference's `rawSettingsContainsKey` (detect user intent even when settings
 * validation fails — e.g. a configured `cleanupPeriodDays` must not be mistaken for the
 * default just because an unrelated key is malformed).
 */
export function rawConfigContainsKey(raw: string, key: string): boolean {
  if (!raw || raw.trim() === '') return false;
  try {
    const parsed = parseJsonc(raw);
    if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
      return Object.prototype.hasOwnProperty.call(parsed, key);
    }
  } catch {
    // Unparseable — fall through to the raw property-name scan below.
  }
  const escaped = escapeRegExp(key);
  return new RegExp(`(^|[{,\\s])"${escaped}"\\s*:`).test(raw);
}

/**
 * The recognized ({@link KNOWN_CONFIG_KEYS}) top-level keys the RAW text of a config
 * file appears to set, detected via {@link rawConfigContainsKey} so the result is
 * meaningful even for a file that fails to parse. Returned SORTED for a stable
 * diagnostic. Reuses the one canonical key registry (self-updating — a newly-added
 * knob is detected automatically, no parallel list). Used by {@link loadConfigFileChecked}
 * to tell the user which settings a broken file silently lost.
 */
export function detectIntendedConfigKeys(raw: string): string[] {
  if (!raw || raw.trim() === '') return [];
  return [...KNOWN_CONFIG_KEYS].filter(k => rawConfigContainsKey(raw, k)).sort();
}

/**
 * Suggest the nearest recognized {@link KNOWN_CONFIG_KEYS} entry for a likely-typo
 * `key`, or `undefined` when nothing is close enough. Reuses the ONE canonical
 * edit-distance primitive ({@link levenshteinDistance}) — no parallel fuzzy matcher.
 * An exact known key gets no suggestion. Otherwise a suggestion is offered only for
 * a genuine near-miss: a case-insensitive edit distance within `min(3, max(1,
 * ceil(len/3)))` — tolerant enough for a transposition (`"modle"`→`"model"`, dist 2)
 * or a wrong case (`"StatusLine"`→`"statusLine"`, dist 0) yet capped at 3 so an
 * unrelated long key never matches. Parity: the reference's `ValidationErrorsList`
 * "did you mean" hint for an unrecognized settings key — AMI previously surfaced
 * this only for slash-command / `/config` key names, never for config-file keys.
 */
export function suggestKnownConfigKey(key: string): string | undefined {
  if (KNOWN_CONFIG_KEYS.has(key)) return undefined;
  const lower = key.toLowerCase();
  let best: string | undefined;
  let bestDist = Infinity;
  for (const known of KNOWN_CONFIG_KEYS) {
    const d = levenshteinDistance(lower, known.toLowerCase());
    if (d < bestDist) { bestDist = d; best = known; }
  }
  const threshold = Math.min(3, Math.max(1, Math.ceil(key.length / 3)));
  return best !== undefined && bestDist <= threshold ? best : undefined;
}

/**
 * Generate a (draft-07) JSON Schema describing EVERY recognized {@link ProjectConfig}
 * knob, derived from the authoritative {@link PROJECT_CONFIG_FIELD_TYPES} /
 * {@link PROJECT_CONFIG_ENUMS} tables (plus the bespoke union keys in
 * {@link KNOWN_CONFIG_KEYS}) so it self-updates and never drops a key. Enum fields carry
 * their allowed values; union/custom-shape keys (`statusLine`,
 * `strictPluginOnlyCustomization`) are left permissive (no `type`) so a valid value of
 * either shape validates. Non-strict (`additionalProperties: true`) — unknown keys still
 * load (AMI never fails closed on an unrecognized config key; it warns). Parity: the reference
 * Code's `generateSettingsJSONSchema()`. Surfaced via `ami --introspect`.
 */
export function getConfigJSONSchema(): ConfigJSONSchema {
  const properties: Record<string, ConfigSchemaProperty> = {};

  // Deterministic order: sort each source set so the emitted schema is stable across runs.
  for (const [key, type] of [...PROJECT_CONFIG_FIELD_TYPES].sort((a, b) => (a[0] as string).localeCompare(b[0] as string))) {
    const node = configFieldTypeToSchemaNode(type);
    node.description = `Config key "${key as string}" (${configFieldTypeLabel(type)}).`;
    properties[key as string] = node;
  }
  for (const [key, allowed] of [...PROJECT_CONFIG_ENUMS].sort((a, b) => (a[0] as string).localeCompare(b[0] as string))) {
    properties[key as string] = {
      type: 'string',
      enum: [...allowed],
      description: `Config key "${key as string}" — one of ${allowed.map(v => `"${v}"`).join(', ')}.`,
    };
  }
  // Union/custom-shape recognized keys that have no single-type table entry are left
  // permissive (no `type`) so both of their accepted shapes validate — the `$schema`
  // reference key is editor-only meta, not a knob, and is intentionally omitted.
  for (const key of [...KNOWN_CONFIG_KEYS].sort()) {
    if (key === '$schema' || properties[key]) continue;
    properties[key] = { description: `Config key "${key}" (union/custom shape — value validated at load).` };
  }

  return {
    $schema: 'http://json-schema.org/draft-07/schema#',
    $id: CONFIG_SCHEMA_URL,
    title: 'AMI project configuration (.ami/config.json)',
    type: 'object',
    properties,
    additionalProperties: true,
  };
}