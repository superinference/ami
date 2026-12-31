// Split from tool-utils.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as path from 'path';
import * as fs from 'fs';
import type { ToolResult } from '../types';
import { expandPath, leavesFolder } from '../utils/path';
import { isSpecialFileStat } from '../path-safety';
import { getErrnoCode } from '../utils/errno';
import { _toolUtilsHooks, isRealPathWithinRoots, isSensitivePath, isUNCPath, isWithinWorkspaceRoots, outsideWorkspaceError, resolveDeepestExistingAncestor, resolveSearchPath, validateRequiredString } from './tool-utils-resolve-deepest-existing-ancestor';

export function resolveFilePath(
  filePath: string,
  cwd: string,
  allowedRoots: readonly string[] = [],
  operation?: string,
): { resolved: string; error?: ToolResult } {
  // UNC guard — BEFORE any filesystem access. Merely touching a UNC path on
  // Windows can open an outbound SMB connection that leaks NTLM credentials, so
  // the shared resolver refuses it for EVERY caller (file_edit, index.ts, …), not
  // just the ones that happen to pre-check. the reference blocks UNC in safeResolvePath.
  if (isUNCPath(filePath)) {
    return { resolved: filePath, error: { output: `Error: UNC paths are not allowed (potential NTLM credential leak): ${filePath}`, isError: true } };
  }
  let resolved = path.isAbsolute(filePath)
    ? filePath
    : path.resolve(cwd, filePath);
  if (isSensitivePath(resolved)) {
    return { resolved, error: { output: `Error: access to "${filePath}" is blocked — sensitive system path.`, isError: true } };
  }
  // Containment: cwd OR a permission-granted root. A workspace file may be spelled through a symlinked folder
  // (every macOS temporary folder is), so a spelling outside is judged by where it lands, and that landing is
  // the path handed back: what is opened is what was checked.
  if (!isWithinWorkspaceRoots(resolved, cwd, allowedRoots)) {
    const landing = resolveDeepestExistingAncestor(resolved);
    if (landing.kind !== 'resolved' || !isRealPathWithinRoots(landing.path, cwd, allowedRoots)) {
      return { resolved, error: outsideWorkspaceError(filePath, cwd, allowedRoots, operation) };
    }
    resolved = landing.path;
    if (isSensitivePath(resolved)) {
      return { resolved, error: { output: `Error: access to "${filePath}" is blocked — sensitive system path.`, isError: true } };
    }
  }
  // Special-file (FIFO/socket/char/block device) guard — BEFORE realpathSync,
  // which can block INDEFINITELY on a FIFO waiting for a writer (a DoS a crafted
  // named pipe inside the workspace could trigger just by being validated), and
  // before any readFileSync which would likewise hang. lstat does not follow the
  // final symlink and never blocks. A non-existent target throws ENOENT here and
  // is skipped — the realpath/ancestor logic below governs new-file writes. Reuses
  // the single shared isSpecialFileStat predicate (path-safety), no re-impl.
  try {
    if (isSpecialFileStat(fs.lstatSync(resolved))) {
      return { resolved, error: { output: `Error: path "${filePath}" is a special file (FIFO/socket/device) — refused.`, isError: true } };
    }
  } catch { /* target does not exist yet — governed by the ancestor walk below */ }
  try {
    const real = fs.realpathSync(resolved);
    if (!isRealPathWithinRoots(real, cwd, allowedRoots)) {
      return { resolved, error: { output: `Error: path "${filePath}" resolves outside the workspace via symlink.`, isError: true } };
    }
    // Special-file guard on the SYMLINK TARGET. The lstat pre-guard above only
    // inspects the link entry itself (lstat does not follow the final symlink),
    // so a symlink (or symlink chain) that points at an in-workspace FIFO/socket/
    // char/block device slips past it — and a later readFileSync would follow the
    // link and block INDEFINITELY on the FIFO (a DoS a crafted link could trigger
    // just by being validated). statSync follows the WHOLE symlink chain to its
    // terminal target but — unlike open()/read() — never blocks on a FIFO, so it
    // is safe to classify the target here and refuse before any consumer reads.
    // Reuses the single shared isSpecialFileStat predicate (path-safety), no re-impl.
    try {
      if (isSpecialFileStat(fs.statSync(resolved))) {
        return { resolved, error: { output: `Error: path "${filePath}" is a symlink targeting a special file (FIFO/socket/device) — refused.`, isError: true } };
      }
    } catch { /* target vanished between realpath and stat — treat as absent */ }
  } catch (err) {
    const code = getErrnoCode(err);
    if (code === 'ELOOP') {
      return { resolved, error: { output: `Error: path "${filePath}" contains a symlink loop — refused.`, isError: true } };
    }
    if (code === 'EACCES' || code === 'EIO') {
      return { resolved, error: { output: `Error: cannot verify containment of "${filePath}" (${code}) — refused.`, isError: true } };
    }
    // ENOENT/ENOTDIR — the target does not exist yet. Resolve where a NEW-file
    // write would ACTUALLY land by walking up to the deepest existing ancestor
    // (following parent symlinks), so a dangling-or-live parent symlink that
    // escapes the workspace is still caught (the old code only checked the
    // IMMEDIATE parent — a grandparent symlink slipped through).
    const landing = resolveDeepestExistingAncestor(resolved);
    if (landing.kind === 'dangling') {
      return { resolved, error: { output: `Error: path "${filePath}" is a dangling symlink — refused.`, isError: true } };
    }
    if (landing.kind === 'loop') {
      return { resolved, error: { output: `Error: path "${filePath}" contains a symlink loop — refused.`, isError: true } };
    }
    if (landing.kind === 'unverifiable') {
      return { resolved, error: { output: `Error: cannot verify containment of "${filePath}" (${landing.code}) — refused.`, isError: true } };
    }
    if (!isRealPathWithinRoots(landing.path, cwd, allowedRoots)) {
      return { resolved, error: { output: `Error: path "${filePath}" resolves outside the workspace via symlink.`, isError: true } };
    }
  }
  return { resolved };
}

/**
 * Informed-consent disclosure of a symlinked write target, surfaced at the
 * permission prompt so the user/model is told the REAL path a mutating file op
 * will affect before granting approval. Mirrors the reference's FilePermissionDialog
 * symlink branch (FilePermissionDialog.tsx:L75-89,L162-167): it computes the
 * resolved symlink target for non-read ops and shows one of two consent lines —
 * an explicit "outside working directory" warning when the target escapes cwd, or
 * a plain "Symlink target:" note when an in-cwd symlink redirects to another
 * in-cwd file.
 *
 * AMI already HARD-BLOCKS out-of-workspace symlink writes at execution
 * (resolveFilePath/safeReadFile) — that safety stays. This helper is additive: it
 * surfaces the real target as disclosure at approval time (including for in-cwd
 * symlink redirection, which previously executed silently with no indication the
 * path was a symlink). It never throws and returns `null` whenever there is
 * nothing to disclose (missing path, non-existent target, or not a symlink).
 */
export interface SymlinkDisclosure {
  /** The real path the symlink resolves to (one hop for a dangling link). */
  resolvedPath: string;
  /** True when the resolved target is outside cwd (`relative(cwd, target)` escapes). */
  isOutsideCwd: boolean;
  /** The informed-consent line to render at the permission prompt. */
  message: string;
}

export function describeSymlinkTarget(
  filePath: string,
  cwd: string = process.cwd(),
): SymlinkDisclosure | null {
  if (!filePath) return null;
  const expanded = expandPath(filePath, cwd);
  const absolute = path.isAbsolute(expanded) ? expanded : path.resolve(cwd, expanded);
  let stat: fs.Stats;
  try {
    stat = fs.lstatSync(absolute);
  } catch {
    // Target does not exist yet → nothing to disclose (a NEW-file write is not
    // through a symlink; parent-symlink escapes are still blocked by resolveFilePath).
    return null;
  }
  if (!stat.isSymbolicLink()) return null;
  let resolvedPath: string;
  try {
    resolvedPath = _toolUtilsHooks.realpathSync(absolute);
  } catch {
    // Dangling symlink — resolve a single hop so the user still sees the intended
    // target they are about to create/modify through the link.
    try {
      const link = _toolUtilsHooks.readlinkSync(absolute);
      resolvedPath = path.isAbsolute(link) ? link : path.resolve(path.dirname(absolute), link);
    } catch {
      return null;
    }
  }
  const isOutsideCwd = leavesFolder(cwd, resolvedPath, _toolUtilsHooks.path);
  const message = isOutsideCwd
    ? `This will modify ${resolvedPath} (outside working directory) via a symlink`
    : `Symlink target: ${resolvedPath}`;
  return { resolvedPath, isOutsideCwd, message };
}

export const FILE_ENCODINGS = ['utf-8', 'utf-8-bom', 'utf-16le', 'utf-16be', 'utf-16le-nobom', 'utf-16be-nobom'] as const;

export type FileEncoding = (typeof FILE_ENCODINGS)[number];

/**
 * UTF-16 text written without a byte-order mark: in the probed bytes, most code
 * units have a zero high byte (ASCII-range text) on one side only, and the text
 * decodes with no control characters other than tab, CR and LF. A binary file
 * with scattered zeros fails one of the two checks.
 */
function detectBomlessUtf16(buf: Buffer): FileEncoding | undefined {
  const n = buf.length - (buf.length % 2);
  if (n < 8) return undefined;
  let evenZeros = 0;
  let oddZeros = 0;
  for (let i = 0; i < n; i += 2) {
    if (buf[i] === 0) evenZeros++;
    if (buf[i + 1] === 0) oddZeros++;
  }
  const units = n / 2;
  let encoding: FileEncoding | undefined;
  if (oddZeros >= units * 0.4 && evenZeros <= units * 0.05) encoding = 'utf-16le-nobom';
  else if (evenZeros >= units * 0.4 && oddZeros <= units * 0.05) encoding = 'utf-16be-nobom';
  if (!encoding) return undefined;
  const body = Buffer.from(buf.subarray(0, n));
  if (encoding === 'utf-16be-nobom') body.swap16();
  // eslint-disable-next-line no-control-regex
  return /[\x00-\x08\x0B\x0C\x0E-\x1F]/.test(body.toString('utf16le')) ? undefined : encoding;
}

/**
 * Detect a text file's encoding: from its leading BOM bytes, else UTF-16 without
 * a BOM when the bytes show it (see {@link detectBomlessUtf16}), else UTF-8.
 */
export function detectEncoding(buf: Buffer): FileEncoding {
  if (buf.length >= 3 && buf[0] === 0xEF && buf[1] === 0xBB && buf[2] === 0xBF) return 'utf-8-bom';
  if (buf.length >= 2 && buf[0] === 0xFF && buf[1] === 0xFE) return 'utf-16le';
  if (buf.length >= 2 && buf[0] === 0xFE && buf[1] === 0xFF) return 'utf-16be';
  return detectBomlessUtf16(buf.subarray(0, ENCODING_PROBE_BYTES)) ?? 'utf-8';
}

/** How many leading bytes {@link detectEncoding} looks at for BOM-less UTF-16. */
export const ENCODING_PROBE_BYTES = 4096;

/** The length of the BOM an encoding writes and strips. */
function bomLength(encoding: FileEncoding): number {
  if (encoding === 'utf-8-bom') return 3;
  return encoding === 'utf-16le' || encoding === 'utf-16be' ? 2 : 0;
}

/**
 * Detect an EXISTING file's encoding from its first {@link ENCODING_PROBE_BYTES}
 * bytes via a bounded `readSync`, instead of reading the whole file. Used by
 * write-backs that re-encode content (file_edit's {@link writeFileAtomicSync}
 * path). Returns `'utf-8'` for an empty, absent or unreadable file.
 */
export const BOM_PROBE_BYTES = ENCODING_PROBE_BYTES;

export function detectFileEncoding(resolvedPath: string): FileEncoding {
  let fd: number | undefined;
  try {
    fd = fs.openSync(resolvedPath, 'r');
    const buf = Buffer.alloc(BOM_PROBE_BYTES);
    const bytesRead = fs.readSync(fd, buf, 0, BOM_PROBE_BYTES, 0);
    return detectEncoding(buf.subarray(0, bytesRead));
  } catch {
    return 'utf-8';
  } finally {
    if (fd !== undefined) {
      try { fs.closeSync(fd); } catch { /* fd already gone */ }
    }
  }
}

/** Decode a buffer to text, stripping any BOM and honoring UTF-16 byte order. */
export function decodeBuffer(buf: Buffer): { text: string; encoding: FileEncoding } {
  const encoding = detectEncoding(buf);
  const body = buf.subarray(bomLength(encoding));
  if (encoding === 'utf-16le' || encoding === 'utf-16le-nobom') return { text: body.toString('utf16le'), encoding };
  if (encoding === 'utf-16be' || encoding === 'utf-16be-nobom') {
    const swapped = Buffer.from(body.subarray(0, body.length - (body.length % 2)));
    swapped.swap16();
    return { text: swapped.toString('utf16le'), encoding };
  }
  return { text: body.toString('utf-8'), encoding };
}

/**
 * Check whether a buffer contains non-UTF-8 high bytes that indicate
 * a legacy encoding (Shift-JIS, GBK, Windows-1252, ISO-8859-x).
 * Editing such files as UTF-8 would silently corrupt them.
 */
export function isNonUtfEncoding(buf: Buffer): boolean {
  const enc = detectEncoding(buf);
  // A UTF-16 body with an odd byte count ends in half a code unit; decoding drops that byte and a write-back
  // would silently lose it.
  if (enc.startsWith('utf-16') && (buf.length - bomLength(enc)) % 2 !== 0) return true;
  if (enc !== 'utf-8') return false;
  // Writing the file back re-encodes it as UTF-8, so even ONE invalid byte (a lone Latin-1 "é") anywhere in
  // the file would be replaced by U+FFFD and silently lose data. Validate the whole buffer, strictly.
  try {
    new TextDecoder('utf-8', { fatal: true }).decode(buf);
    return false;
  } catch {
    return true;
  }
}

/** Re-encode text to a buffer in the given encoding, re-prepending any BOM. */
export function encodeText(text: string, encoding: FileEncoding): Buffer {
  if (encoding === 'utf-8-bom') return Buffer.concat([Buffer.from([0xEF, 0xBB, 0xBF]), Buffer.from(text, 'utf-8')]);
  if (encoding === 'utf-16le') return Buffer.concat([Buffer.from([0xFF, 0xFE]), Buffer.from(text, 'utf16le')]);
  if (encoding === 'utf-16le-nobom') return Buffer.from(text, 'utf16le');
  if (encoding === 'utf-16be' || encoding === 'utf-16be-nobom') {
    const body = Buffer.from(text, 'utf16le');
    body.swap16();
    return encoding === 'utf-16be' ? Buffer.concat([Buffer.from([0xFE, 0xFF]), body]) : body;
  }
  return Buffer.from(text, 'utf-8');
}

/**
 * Fail-loud guard for search tools: confirm the resolved target is readable.
 * Returns an isError ToolResult when the path is missing or unreadable, else
 * null. This lets grep/glob distinguish "genuinely zero matches" from "the
 * search could not run" — otherwise an agent that greps a mistyped or
 * permission-denied path gets "No matches found" and wrongly concludes the
 * symbol is absent.
 */
export function assertReadableTarget(resolved: string): ToolResult | null {
  try {
    fs.accessSync(resolved, fs.constants.R_OK);
    return null;
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return { output: `Error: search failed — cannot read "${resolved}": ${msg}`, isError: true };
  }
}

/**
 * Validate a required pattern string and resolve a search path in one call.
 * Returns { pattern, resolved } on success, or { error } on validation failure.
 */
export function validatePatternAndPath(
  pattern: unknown,
  searchPath: string | undefined,
  cwd: string,
  allowedRoots: readonly string[] = [],
  operation?: string,
): { pattern: string; resolved: string; error?: undefined } | { error: ToolResult; pattern?: undefined; resolved?: undefined } {
  const invalid = validateRequiredString(pattern, 'pattern');
  if (invalid) return { error: invalid };
  const { resolved, error: pathError } = resolveSearchPath(searchPath, cwd, allowedRoots, operation);
  if (pathError) return { error: { output: pathError, isError: true } };
  return { pattern: pattern as string, resolved };
}

/**
 * Pluralize `word` for a count (mirrors the reference's `plural()` helper in
 * `utils/stringUtils.ts`). The single canonical implementation shared by the
 * code-intelligence tools (`search_symbols`, `lsp`) so count headers read
 * `1 symbol` / `2 symbols` without each tool re-declaring the same helper.
 */
export function plural(n: number, word: string, pluralWord = `${word}s`): string {
  return n === 1 ? word : pluralWord;
}

/**
 * Parse an optional non-negative integer tool-input knob (e.g. `limit`,
 * `offset`). Returns `{ value }` with the parsed integer (or `fallback` when the
 * key is absent/undefined), or `{ error }` — mirroring extractQuery's shape —
 * when present but not a finite non-negative integer, so a bad paging knob
 * surfaces a validation error instead of being silently coerced.
 */
export function extractNonNegativeInt(
  raw: unknown,
  name: string,
  fallback: number,
): { value: number; error?: undefined } | { error: ToolResult; value?: undefined } {
  if (raw === undefined || raw === null) return { value: fallback };
  if (typeof raw !== 'number' || !Number.isInteger(raw) || raw < 0) {
    return {
      error: {
        output: `Invalid "${name}": expected a non-negative integer, got ${JSON.stringify(raw)}.`,
        isError: true,
      },
    };
  }
  return { value: raw };
}

/**
 * Extract and validate a required 'query' string from tool input.
 * Returns { query } on success, or { error } on validation failure.
 */
export function extractQuery(input: Record<string, unknown>): { query: string; error?: undefined } | { error: ToolResult; query?: undefined } {
  const invalid = validateRequiredString(input.query, 'query');
  if (invalid) return { error: invalid };
  return { query: input.query as string };
}

