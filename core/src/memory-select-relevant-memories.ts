// Split from memory.ts (move-only; behavior preserved).
import { logForDiagnosticsNoPII } from './logger';
import type { MemoryEntry, MemoryRelevanceConfig } from './memory-memory-diagnostic';
import { computeRelevanceScore, isSuppressedToolReference, tokenize } from './memory-parse-frontmatter';
import { resolveMemoryRelevanceConfig } from './memory-truncate-entrypoint-content';

/**
 * Emit a PII-free memory recall-shape diagnostic for one recall selection.
 */
export function logMemoryRecallShape(
  candidateCount: number,
  selected: MemoryEntry[],
  queryTokenCount: number,
): void {
  logForDiagnosticsNoPII('info', 'memory_recall', {
    candidates: candidateCount,
    selected: selected.length,
    topAgeDays: selected.length > 0 ? (selected[0]?.ageDays ?? 0) : -1,
    queryTokens: queryTokenCount,
  });
}

/**
 * Select the most relevant memories for a query using BM25 scoring.
 */
export function selectRelevantMemoriesFromPool(
  all: MemoryEntry[],
  query: string,
  maxResults: number = 5,
  opts?: {
    recentTools?: readonly string[];
    alreadySurfaced?: ReadonlySet<string>;
    relevance?: Partial<MemoryRelevanceConfig>;
  },
): MemoryEntry[] {
  let pool = all;

  const surfaced = opts?.alreadySurfaced;
  if (surfaced && surfaced.size > 0) {
    pool = pool.filter(m => !surfaced.has(m.path));
  }

  const recentTools = opts?.recentTools;
  if (recentTools && recentTools.length > 0) {
    pool = pool.filter(m => !isSuppressedToolReference(m, recentTools));
  }

  const candidateCount = pool.length;
  const queryTokens = tokenize(query);

  let selected: MemoryEntry[];
  if (pool.length <= maxResults) {
    selected = pool;
  } else if (queryTokens.length === 0) {
    selected = pool.slice(0, maxResults);
  } else {
    const N = pool.length;
    const docFreq = new Map<string, number>();
    const allMemTexts = pool.map(m => `${m.name || ''} ${m.description || ''} ${m.content}`);
    const allMemTokens = allMemTexts.map(tokenize);
    for (const tokens of allMemTokens) {
      const unique = new Set(tokens);
      for (const t of unique) {
        docFreq.set(t, (docFreq.get(t) || 0) + 1);
      }
    }

    const idfMap = new Map<string, number>();
    for (const qt of queryTokens) {
      const df = docFreq.get(qt) || 0;
      idfMap.set(qt, Math.log((N - df + 0.5) / (df + 0.5) + 1));
    }

    const relevanceCfg: MemoryRelevanceConfig = {
      ...resolveMemoryRelevanceConfig(),
      ...opts?.relevance,
    };
    const scored = pool.map((mem, i) => ({
      mem,
      score: computeRelevanceScore(allMemTokens[i], queryTokens, idfMap, relevanceCfg),
    }));

    scored.sort((a, b) => b.score - a.score);
    selected = scored.slice(0, maxResults).map(s => s.mem);
  }

  logMemoryRecallShape(candidateCount, selected, queryTokens.length);
  return selected;
}