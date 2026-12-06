import type { ModelFamily } from './model-registry-model-env-toggles';

/**
 * Ordered display-name patterns, most-specific (versioned) first so a precise
 * version wins over the bare family. Each entry also carries the family tier its
 * description comes from.
 */
export const MODEL_DISPLAY_PATTERNS: ReadonlyArray<{ pattern: RegExp; name: string; family: ModelFamily }> = [
  // the reference — Opus
  { pattern: /opus-?4[._-]?6/i, name: 'Opus 4.6', family: 'opus' },
  { pattern: /opus-?4[._-]?5/i, name: 'Opus 4.5', family: 'opus' },
  { pattern: /opus-?4[._-]?1/i, name: 'Opus 4.1', family: 'opus' },
  { pattern: /claude-?3[._-]?opus/i, name: 'Claude 3 Opus', family: 'opus' },
  { pattern: /opus-?4/i, name: 'Opus 4', family: 'opus' },
  { pattern: /\bopus\b/i, name: 'Opus', family: 'opus' },
  // the reference — Sonnet
  { pattern: /sonnet-?4[._-]?6/i, name: 'Sonnet 4.6', family: 'sonnet' },
  { pattern: /sonnet-?4[._-]?5/i, name: 'Sonnet 4.5', family: 'sonnet' },
  { pattern: /3[._-]?7[._-]?sonnet/i, name: 'Sonnet 3.7', family: 'sonnet' },
  { pattern: /3[._-]?5[._-]?sonnet/i, name: 'Sonnet 3.5', family: 'sonnet' },
  { pattern: /sonnet-?4/i, name: 'Sonnet 4', family: 'sonnet' },
  { pattern: /\bsonnet\b/i, name: 'Sonnet', family: 'sonnet' },
  // the reference — Haiku
  { pattern: /haiku-?4[._-]?5/i, name: 'Haiku 4.5', family: 'haiku' },
  { pattern: /3[._-]?5[._-]?haiku/i, name: 'Haiku 3.5', family: 'haiku' },
  { pattern: /\bhaiku\b/i, name: 'Haiku', family: 'haiku' },
  // OpenAI
  { pattern: /gpt-?6/i, name: 'GPT-6', family: 'gpt' },
  { pattern: /gpt-?5/i, name: 'GPT-5', family: 'gpt' },
  { pattern: /gpt-?4o-?mini/i, name: 'GPT-4o mini', family: 'gpt' },
  { pattern: /gpt-?4o/i, name: 'GPT-4o', family: 'gpt' },
  { pattern: /gpt-?4/i, name: 'GPT-4', family: 'gpt' },
  // Google Gemini
  { pattern: /gemini-?3/i, name: 'Gemini 3', family: 'gemini' },
  { pattern: /gemini-?2[._-]?5[._-]?pro/i, name: 'Gemini 2.5 Pro', family: 'gemini' },
  { pattern: /gemini-?2[._-]?5[._-]?flash/i, name: 'Gemini 2.5 Flash', family: 'gemini' },
];

/** Strip the optional `[1m]` long-context suffix; report whether it was present. */
export function splitOneMillionSuffix(id: string): { base: string; is1m: boolean } {
  const is1m = /\[1m\]$/i.test(id);
  return { base: is1m ? id.replace(/\[1m\]$/i, '') : id, is1m };
}

/** `<family>-<major>[-<minor>]`, so a newly published version is named correctly. */
const CLAUDE_MAJOR = /(opus|sonnet|haiku)[-._]?(\d)(?!\d)/i;
const CLAUDE_MINOR = /^[-._](\d{1,2})(?!\d)/;

export function matchModelPattern(id: string): { name: string; family: ModelFamily } | undefined {
  const major = CLAUDE_MAJOR.exec(id);
  if (major) {
    const family = major[1]!.toLowerCase() as ModelFamily;
    const minor = CLAUDE_MINOR.exec(id.slice(major.index + major[0].length))?.[1];
    const version = minor ? `${major[2]}.${minor}` : major[2]!;
    return { name: `${family[0]!.toUpperCase()}${family.slice(1)} ${version}`, family };
  }
  return MODEL_DISPLAY_PATTERNS.find(e => e.pattern.test(id));
}

/**
 * Reverse of `applyModelOverride` (common/provider-config): given a
 * provider-specific override STRING that was swapped in from the settings
 * `modelOverrides` map (e.g. an opaque Bedrock inference-profile ARN) and that
 * same map, return the CANONICAL first-party model id it was an override for.
 */
export function resolveOverriddenModel(
  modelString: string,
  overrides: Record<string, string> | undefined,
): string {
  if (!overrides) return modelString;
  for (const [canonicalId, override] of Object.entries(overrides)) {
    if (override === modelString) return canonicalId;
  }
  return modelString;
}

/**
 * Friendly, human-readable display name for a model id ("Sonnet 4.6",
 * "GPT-4o"). Recognizes dated snapshots, gateway prefixes, and the `[1m]`
 * long-context suffix (rendered as " (1M context)").
 */
export function getModelDisplayName(modelId: string, overrides?: Record<string, string>): string {
  const id = resolveOverriddenModel((modelId ?? '').trim(), overrides);
  if (id === '') return '';
  const { base, is1m } = splitOneMillionSuffix(id);
  const hit = matchModelPattern(base);
  if (!hit) return id;
  return is1m ? `${hit.name} (1M context)` : hit.name;
}