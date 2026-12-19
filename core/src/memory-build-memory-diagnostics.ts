// Split from memory.ts (move-only; behavior preserved).
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { abbreviateHome } from './utils/path';
import { formatRelativeTimeAgo } from './utils/format';
import {
  LOCAL_VARIANTS,
  MAX_ENTRYPOINT_BYTES,
  MAX_ENTRYPOINT_LINES,
  MAX_INSTRUCTION_FILE_SIZE,
  MEMORY_INDEX_FILENAME,
  MAX_MEMORY_CHARACTER_COUNT,
  MAX_PARENT_SCAN_DEPTH,
} from './memory-memory-diagnostic';
import type { LargeMemoryFile, MemoryDiagnostic } from './memory-memory-diagnostic';
import {
  additionalInstructionDirsEnabled,
  errnoCode,
  isExpectedMissing,
  isGitRoot,
} from './memory-truncate-entrypoint-content';
import { isInstructionExcluded } from './memory-strip-surrounding-quotes';

/**
 * Return the stored memory files whose raw content exceeds the recommended
 * {@link MAX_MEMORY_CHARACTER_COUNT} limit.
 */
export function getLargeMemoryFiles(
  memoryDir: string,
  statSync: typeof fs.statSync = fs.statSync,
): LargeMemoryFile[] {
  let files: string[];
  try {
    files = (fs.readdirSync(memoryDir, { recursive: true }) as string[])
      .filter(f => typeof f === 'string' && f.endsWith('.md') && f.split(/[\\/]/)[0] !== 'team');
  } catch {
    return [];
  }
  const large: LargeMemoryFile[] = [];
  for (const file of files) {
    const filePath = path.join(memoryDir, file);
    try {
      if (!statSync(filePath).isFile()) continue;
      const chars = fs.readFileSync(filePath, 'utf-8').length;
      if (chars > MAX_MEMORY_CHARACTER_COUNT) large.push({ path: filePath, chars });
    } catch {
      // Unreadable file — skip (it cannot be a context-bloat source if it can't load).
    }
  }
  large.sort((a, b) => b.chars - a.chars);
  return large;
}

/** An index entry longer than this is no longer a one-line pointer (the guidance says ~150). */
export const MEMORY_INDEX_ENTRY_SOFT_CHARS = 150;
/** The index counts as crowded once it reaches this fraction of its line or byte cap. */
export const MEMORY_INDEX_CROWDED_FRACTION = 0.8;
/** Over-long entries are only reported when there are at least this many and they are a quarter of all. */
const MIN_OVERLONG_ENTRIES = 5;
const OVERLONG_SHARE = 0.25;

/**
 * Health of the auto-memory INDEX (`MEMORY.md`). The index is sent on every turn and
 * entries past its line/byte cap are cut, so a crowded index of long entries costs tokens
 * on every request and eventually hides memories. Two signals, both non-fatal:
 * the index nearing its cap, and most entries being more than a one-line pointer.
 */
export function buildMemoryIndexDiagnostics(
  memoryDir: string,
  statSync: typeof fs.statSync = fs.statSync,
): MemoryDiagnostic[] {
  const file = path.join(memoryDir, MEMORY_INDEX_FILENAME);
  let raw: string;
  try {
    if (!statSync(file).isFile()) return [];
    raw = fs.readFileSync(file, 'utf-8');
  } catch {
    return [];
  }
  const lines = raw.split('\n');
  const bytes = Buffer.byteLength(raw, 'utf-8');
  const entries = lines.filter(l => /^\s*[-*]\s/.test(l));
  const overLong = entries.filter(l => l.length > MEMORY_INDEX_ENTRY_SOFT_CHARS);
  const diags: MemoryDiagnostic[] = [];
  const nearCap =
    bytes >= MAX_ENTRYPOINT_BYTES * MEMORY_INDEX_CROWDED_FRACTION ||
    lines.length >= MAX_ENTRYPOINT_LINES * MEMORY_INDEX_CROWDED_FRACTION;
  if (nearCap && bytes <= MAX_MEMORY_CHARACTER_COUNT) {
    const pct = Math.round((bytes / MAX_ENTRYPOINT_BYTES) * 100);
    diags.push({
      level: 'warn',
      file,
      chars: raw.length,
      message: `${abbreviateHome(file)} is ${bytes.toLocaleString('en-US')} bytes (${pct}% of the ${MAX_ENTRYPOINT_BYTES.toLocaleString('en-US')}-byte cap) and ${lines.length} lines (cap ${MAX_ENTRYPOINT_LINES}) — it is sent on every turn and entries past the cap are cut · shorten entries or merge old ones`,
    });
  }
  if (overLong.length >= MIN_OVERLONG_ENTRIES && overLong.length >= entries.length * OVERLONG_SHARE) {
    const longest = Math.max(...overLong.map(l => l.length));
    diags.push({
      level: 'warn',
      file,
      chars: raw.length,
      message: `${overLong.length} of ${entries.length} entries in ${abbreviateHome(file)} are longer than ~${MEMORY_INDEX_ENTRY_SOFT_CHARS} chars (longest ${longest}) — it is sent on every turn; keep each entry to one short line and put the detail in its topic file`,
    });
  }
  return diags;
}

export interface CollectInstructionFilePathsParams {
  cwd: string;
  excludes: string[];
  additionalInstructionDirs: readonly string[];
  findInstructionFile: (dir: string) => string | null;
  statSync?: typeof fs.statSync;
}

/**
 * Collect the absolute paths of every INSTRUCTION file the loader would read
 * for `cwd` (project chain, optional --add-dir roots, user-global files).
 */
export function collectInstructionFilePaths(params: CollectInstructionFilePathsParams): string[] {
  const { cwd, excludes, additionalInstructionDirs, findInstructionFile } = params;
  const statSync = params.statSync ?? fs.statSync;
  const found = new Set<string>();
  let currentDir = path.resolve(cwd);
  const root = path.parse(currentDir).root;
  let depth = 0;
  while (depth <= MAX_PARENT_SCAN_DEPTH) {
    const project = findInstructionFile(currentDir);
    if (project && !isInstructionExcluded(project, excludes)) found.add(project);
    for (const localFile of LOCAL_VARIANTS) {
      const localPath = path.join(currentDir, localFile);
      if (isInstructionExcluded(localPath, excludes)) continue;
      try {
        if (statSync(localPath).isFile()) found.add(localPath);
      } catch { /* missing/inaccessible — handled as a read diagnostic below if listed */ }
    }
    const parentDir = path.dirname(currentDir);
    if (parentDir === currentDir || currentDir === root) break;
    if (isGitRoot(currentDir)) break;
    currentDir = parentDir;
    depth++;
  }
  if (additionalInstructionDirs.length > 0 && additionalInstructionDirsEnabled()) {
    for (const dir of additionalInstructionDirs) {
      const extra = findInstructionFile(dir);
      if (extra && !isInstructionExcluded(extra, excludes)) found.add(extra);
    }
  }
  for (const base of [path.join(os.homedir(), '.ami'), path.join(os.homedir(), '.claude')]) {
    const g = findInstructionFile(base);
    if (g) found.add(g);
  }
  return [...found];
}

export interface BuildMemoryDiagnosticsParams {
  memoryDir: string;
  instructionFiles: string[];
  statSync?: typeof fs.statSync;
  isAutoManagedMemoryFile: (absPath: string) => boolean;
}

/** Compact mtime label for diagnostics; `undefined` when stat fails. */
export function fileModifiedAgo(
  filePath: string,
  statSync: typeof fs.statSync = fs.statSync,
): string | undefined {
  try {
    return formatRelativeTimeAgo(new Date(statSync(filePath).mtimeMs));
  } catch {
    return undefined;
  }
}

/**
 * Build user-facing memory/instruction-file health diagnostics for `/doctor`.
 */
export function buildMemoryDiagnostics(params: BuildMemoryDiagnosticsParams): MemoryDiagnostic[] {
  const statSync = params.statSync ?? fs.statSync;
  const diags: MemoryDiagnostic[] = [];
  const n = (v: number): string => v.toLocaleString('en-US');

  for (const f of getLargeMemoryFiles(params.memoryDir, statSync)) {
    diags.push({
      level: 'warn',
      file: f.path,
      chars: f.chars,
      message: `Large ${abbreviateHome(f.path)} will impact performance (${n(f.chars)} chars > ${n(MAX_MEMORY_CHARACTER_COUNT)}) · /memory to edit`,
    });
  }

  diags.push(...buildMemoryIndexDiagnostics(params.memoryDir, statSync));

  for (const file of params.instructionFiles) {
    let raw: string;
    try {
      raw = fs.readFileSync(file, 'utf-8');
    } catch (err) {
      if (isExpectedMissing(err)) continue;
      diags.push({
        level: 'warn',
        file,
        message: `Cannot read instruction file ${abbreviateHome(file)} (${errnoCode(err) || 'unknown'}) — it will be skipped`,
      });
      continue;
    }
    const chars = raw.length;
    if (chars > MAX_MEMORY_CHARACTER_COUNT) {
      diags.push({
        level: 'warn',
        file,
        chars,
        message: `Large ${abbreviateHome(file)} will impact performance (${n(chars)} chars > ${n(MAX_MEMORY_CHARACTER_COUNT)}) · /memory to edit`,
      });
    } else if (chars > MAX_INSTRUCTION_FILE_SIZE) {
      diags.push({
        level: 'warn',
        file,
        chars,
        message: `${abbreviateHome(file)} is ${n(chars)} chars and will be truncated to the ${n(MAX_INSTRUCTION_FILE_SIZE)}-byte cap — content past the cap is dropped from context · /memory to edit`,
      });
    }
  }

  for (const d of diags) {
    d.managed = params.isAutoManagedMemoryFile(d.file);
    const ago = fileModifiedAgo(d.file, statSync);
    if (ago !== undefined) d.modifiedAgo = ago;
  }

  return diags;
}