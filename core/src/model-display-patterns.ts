// Model display names and comparison facts, derived from the installed catalog — no
// model family is named in code.
import { lookupInstalledModelFact, resolveCatalogModelId } from './model-facts';
import { resolveModelAlias } from './model-registry-model-env-toggles';

let displayWords = new Map<string, string>();

/**
 * Install the display spellings of id words that are not simply capitalised
 * (`gpt` → `GPT-`). A spelling ending in `-` joins the next word (`GPT-6`).
 * Read from the provider bridge's `_display_words`.
 */
export function replaceModelDisplayWords(words: Record<string, string>): void {
  displayWords = new Map(Object.entries(words).map(([k, v]) => [k.toLowerCase(), v]));
}

/** Leading display words a compact label leaves out (catalog data `_compact_drop_words`). */
let compactDropWords = new Set<string>();

/** Install the leading words {@link getCompactModelName} drops. */
export function replaceCompactDropWords(words: readonly string[]): void {
  compactDropWords = new Set(words.map((w) => w.toLowerCase()));
}

/**
 * A narrow-column label: the display name without a leading word the catalog lists as
 * droppable ("Claude Opus 4.8" → "Opus 4.8"), so a panel keeps the part that tells rows
 * apart. A name that would become empty, or an unlisted id, is returned whole.
 */
export function getCompactModelName(modelId: string): string {
  const name = getModelDisplayName(modelId);
  const space = name.indexOf(' ');
  if (space === -1 || !compactDropWords.has(name.slice(0, space).toLowerCase())) return name;
  return name.slice(space + 1);
}

/** Strip the optional `[1m]` long-context suffix; report whether it was present. */
export function splitOneMillionSuffix(id: string): { base: string; is1m: boolean } {
  const is1m = /\[1m\]$/i.test(id);
  return { base: is1m ? id.replace(/\[1m\]$/i, '') : id, is1m };
}

/** Letters, optionally joined by single dashes (`us`, `us-gov`): a region or maker word. */
function isPlainWord(s: string): boolean {
  return s.length > 0 && s.split('-').every((part) => /^[a-z]+$/i.test(part));
}

/** The text ends with a dotted number run (`4`, `4.6`) that starts the word or follows a dash. */
function endsWithNumberRun(s: string): boolean {
  const tail = s.slice(Math.max(s.lastIndexOf(' '), s.lastIndexOf('-')) + 1);
  return tail.length > 0 && tail.split('.').every((part) => /^\d+$/.test(part));
}

/** `id` without its host path, `[region.]<maker>.` prefix, version pin or date snapshot. */
function bareModelId(id: string): string {
  let leaf = id.includes('/') ? id.slice(id.lastIndexOf('/') + 1) : id;
  const segs = leaf.split('.');
  let i = 0;
  while (i < segs.length - 1 && isPlainWord(segs[i]!) && segs.slice(i + 1).join('.').includes('-')) i++;
  leaf = segs.slice(i).join('.');
  return leaf.replace(/@.*$/, '').replace(/-v\d+:\d+$/i, '').replace(/-\d{8}$/, '');
}

/** `claude-opus-4-6` → `Claude Opus 4.6`: words capitalised (or spelled by the data), number runs joined by dots. */
function prettify(bare: string): string {
  const out: string[] = [];
  let glue = false;
  for (const token of bare.split(/[-_]/).filter(Boolean)) {
    const numeric = /^\d+$/.test(token);
    const prev = out[out.length - 1];
    if (numeric && prev !== undefined && !glue && endsWithNumberRun(prev)) {
      out[out.length - 1] = `${prev}.${token}`;
      continue;
    }
    const spelled = displayWords.get(token.toLowerCase());
    const word = spelled ?? (numeric ? token : token.charAt(0).toUpperCase() + token.slice(1));
    // A spelling ending in '-' keeps its dash and the next word joins it (GPT- + 6 → GPT-6).
    if (glue) out[out.length - 1] = prev + word;
    else out.push(word);
    glue = word.endsWith('-');
  }
  return out.map((w) => w.replace(/-$/, '')).join(' ');
}

/**
 * Reverse of `applyModelOverride` (common/provider-config): given a provider-specific
 * override STRING from the settings `modelOverrides` map (e.g. a Bedrock inference-profile
 * ARN) and that map, return the canonical model id it was an override for.
 */
export function resolveOverriddenModel(modelString: string, overrides: Record<string, string> | undefined): string {
  if (!overrides) return modelString;
  for (const [canonicalId, override] of Object.entries(overrides)) {
    if (override === modelString) return canonicalId;
  }
  return modelString;
}

/**
 * Friendly display name for a model the catalog lists ("Claude Opus 4.6", "GPT-6 Luna"),
 * built from the catalog id it resolves to (dated, pinned, region- or host-prefixed
 * spellings name the same row). The `[1m]` suffix renders as " (1M context)". A model
 * the catalog does not list keeps its id.
 */
export function getModelDisplayName(modelId: string, overrides?: Record<string, string>): string {
  const id = resolveOverriddenModel((modelId ?? '').trim(), overrides);
  if (id === '') return '';
  const { base, is1m } = splitOneMillionSuffix(id);
  // A family alias (`opus`) names the model it resolves to.
  const catalogId = resolveCatalogModelId(resolveModelAlias(base) ?? base);
  if (!catalogId) return id;
  const name = prettify(bareModelId(catalogId));
  return is1m ? `${name} (1M context)` : name;
}

function formatTokens(n: number): string {
  return n >= 1_000_000 ? `${+(n / 1_000_000).toFixed(1)}M` : `${Math.round(n / 1000)}K`;
}

/** `$5`, `$1.10`: a per-million price as a picker and an agent read it. */
export function formatPrice(perMillion: number): string {
  return Number.isInteger(perMillion) ? `$${perMillion}` : `$${perMillion.toFixed(2)}`;
}

/** The catalog facts a picker or an agent compares models by: price, context window, reasoning. */
export function getModelFacts(modelId: string): { input?: number; output?: number; context?: number; reasoning: boolean } | undefined {
  const { base } = splitOneMillionSuffix((modelId ?? '').trim());
  const fact = lookupInstalledModelFact(resolveModelAlias(base) ?? base);
  if (!fact) return undefined;
  return {
    input: fact.inputPerMillion,
    output: fact.outputPerMillion,
    context: fact.contextWindow,
    reasoning: fact.capabilities?.reasoning === true,
  };
}

/** One line of catalog facts ("$5 / $25 per M tokens · 1M context · reasoning"), or undefined when unlisted. */
export function formatModelFacts(modelId: string): string | undefined {
  const f = getModelFacts(modelId);
  if (!f) return undefined;
  const parts: string[] = [];
  if (f.input !== undefined && f.output !== undefined) parts.push(`${formatPrice(f.input)} / ${formatPrice(f.output)} per M tokens`);
  if (f.context) parts.push(`${formatTokens(f.context)} context`);
  if (f.reasoning) parts.push('reasoning');
  return parts.length ? parts.join(' · ') : undefined;
}
