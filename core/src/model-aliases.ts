import { catalogAliasTarget, installedModelFactRows, lookupInstalledModelFact } from './model-facts';

// ---------------------------------------------------------------------------
// Model aliases — short, memorable family names accepted anywhere a model id is
// expected (`opus` instead of a full provider id). Every name, and what it resolves
// to, is catalog data: the bridge's `_alias_families` (family → id pattern that
// captures the version) and `_alias_extras` (alias → the family it names, and the
// family to run on outside plan mode). The target of a family is the newest catalog
// row its pattern matches. This is the single alias table: the subagent `model`
// override, validateModel and the CLI/slash paths all resolve through it.
// ---------------------------------------------------------------------------

/** An extra alias: the family it names, and optionally the family to run on outside plan mode. */
export interface AliasExtra {
  family: string;
  outsidePlan?: string;
}

let aliasFamilies = new Map<string, RegExp>();
let aliasExtras = new Map<string, AliasExtra>();

/**
 * Install the alias data from the provider bridge: family patterns (each capturing
 * the version) and extra aliases. An entry whose pattern does not compile, or an extra
 * naming no installed family, is ignored.
 */
export function replaceModelAliases(families: Record<string, string>, extras: Record<string, AliasExtra>): void {
  const compiled = new Map<string, RegExp>();
  for (const [family, pattern] of Object.entries(families)) {
    try {
      // eslint-disable-next-line security/detect-non-literal-regexp -- catalog data, not user input
      compiled.set(family.toLowerCase(), new RegExp(pattern, 'i'));
    } catch { /* an invalid pattern names no model */ }
  }
  aliasFamilies = compiled;
  aliasExtras = new Map(
    Object.entries(extras)
      .filter(([, extra]) => compiled.has(extra.family.toLowerCase()) && (!extra.outsidePlan || compiled.has(extra.outsidePlan.toLowerCase())))
      .map(([alias, extra]) => [alias.toLowerCase(), extra]),
  );
}

/** The bare family aliases, in catalog order. */
export function modelFamilyAliases(): string[] {
  return [...aliasFamilies.keys()];
}

/** Every accepted alias: the families, then the extras (case-insensitive, trimmed). */
export function modelAliases(): string[] {
  return [...aliasFamilies.keys(), ...aliasExtras.keys()];
}

/** An accepted alias name. */
export type ModelAlias = string;

function compareVersions(a: number[], b: number[]): number {
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    const d = (a[i] ?? 0) - (b[i] ?? 0);
    if (d !== 0) return d;
  }
  return 0;
}

/** Every installed row of `family`, with the version its pattern captures. */
function familyRows(pattern: RegExp): Array<{ id: string; version: string }> {
  const rows: Array<{ id: string; version: string }> = [];
  for (const id of installedModelFactRows().keys()) {
    const version = pattern.exec(id)?.[1];
    if (version) rows.push({ id, version });
  }
  return rows;
}

function versionParts(version: string): number[] {
  return version.split(/[-.p]/).map(Number);
}

/** The newest installed row matching a family `pattern`. */
function newestInFamily(pattern: RegExp): string | undefined {
  let best: { id: string; parts: number[] } | undefined;
  for (const { id, version } of familyRows(pattern)) {
    const parts = versionParts(version);
    if (!best || compareVersions(parts, best.parts) > 0) best = { id, parts };
  }
  return best?.id;
}

/**
 * The alias family a model belongs to: the first catalog family whose name is a whole
 * word of the id (`<host>/<maker>-<family>-4-5`, `<maker>-3-5-<family>-20241022`), so
 * any spelling of a family model matches, whatever its prefix, version or date.
 */
export function modelAliasFamily(modelId: string): string | undefined {
  const words = new Set(modelId.toLowerCase().split(/[^a-z0-9]+/));
  for (const family of aliasFamilies.keys()) if (words.has(family)) return family;
  return undefined;
}

/**
 * The target of the alias family whose current model has the lowest output price:
 * the catalog's fast, cheap default among the families. Undefined when no family's
 * target is priced.
 */
export function cheapestAliasTarget(): string | undefined {
  let best: { id: string; price: number } | undefined;
  for (const family of aliasFamilies.keys()) {
    const id = aliasTarget(family);
    const price = id ? lookupInstalledModelFact(id)?.outputPerMillion : undefined;
    if (id && price !== undefined && (!best || price < best.price)) best = { id, price };
  }
  return best?.id;
}

/** The extra alias entry `alias` names, if any. */
export function aliasExtra(alias: string): AliasExtra | undefined {
  return aliasExtras.get(normalizeAlias(alias));
}

/** The family an alias names (itself for a family alias), with its pattern. */
function aliasFamily(alias: string): [string, RegExp] | undefined {
  const key = normalizeAlias(alias);
  const family = aliasFamilies.has(key) ? key : aliasExtras.get(key)?.family.toLowerCase();
  // An extra is kept only when its family is installed, so a named family always has a pattern.
  const pattern = aliasFamilies.get(family ?? '');
  return pattern ? [family as string, pattern] : undefined;
}

/**
 * The model an alias names now: what the installed selection policy picks for its
 * family, else the newest catalog row of that family.
 */
export function aliasTarget(alias: ModelAlias): string | undefined {
  const found = aliasFamily(alias);
  if (!found) return undefined;
  return catalogAliasTarget(found[0]) ?? newestInFamily(found[1]);
}

/**
 * Version-specific SHORT MODEL KEYS — stable, typeable selectors that pin one
 * concrete generation (`opus45` → the `opus` row whose version is 4-5): the family
 * alias followed by the version's digits, one per installed row of each family.
 * Distinct from the bare family aliases, which follow the newest model.
 */
export function modelShortKeys(): Record<string, string> {
  const keys: Record<string, string> = {};
  for (const [family, pattern] of aliasFamilies) {
    const rows = familyRows(pattern).sort((a, b) => compareVersions(versionParts(a.version), versionParts(b.version)));
    for (const { id, version } of rows) keys[`${family}${version.replace(/[^0-9]/g, '')}`] ??= id;
  }
  return keys;
}

/** Normalize an input for alias matching: trimmed + lower-cased. */
export function normalizeAlias(input: string): string {
  return typeof input === 'string' ? input.trim().toLowerCase() : '';
}

/** True when `input` (trimmed, case-insensitive) is a recognized model alias. */
export function isModelAlias(input: string): boolean {
  const key = normalizeAlias(input);
  return aliasFamilies.has(key) || aliasExtras.has(key);
}

/**
 * True when `input` (trimmed, case-insensitive) is a recognized version-specific
 * short model key (e.g. `opus45`, `sonnet46`). Distinct from {@link isModelAlias},
 * which covers the bare family aliases.
 */
export function isModelShortKey(input: string): boolean {
  return Object.prototype.hasOwnProperty.call(modelShortKeys(), normalizeAlias(input));
}

/** True when `input` is a bare family alias (a key of the catalog's `_alias_families`). */
export function isModelFamilyAlias(input: string): boolean {
  return aliasFamilies.has(normalizeAlias(input));
}

/**
 * Resolve a model alias to its canonical family-default model id, or undefined
 * when `input` is not a recognized alias (a full/unknown model id passes through
 * for the caller to handle). Case-insensitive and whitespace-tolerant.
 */
export function resolveModelAlias(input: string): string | undefined {
  const key = normalizeAlias(input);
  if (isModelAlias(key)) return aliasTarget(key);
  // Version-specific short keys (opus45/sonnet46/…) pin a concrete generation.
  return isModelShortKey(key) ? modelShortKeys()[key] : undefined;
}
