// Split from permissions-bash-rule-matching.ts (move-only).
import * as path from 'path';
import { DEFAULT_MAX_PATTERN_LENGTH } from './safe-regex';
import { patternWithRoot } from './permissions-strip-output-redirections';
import { userHomeDir } from './utils/path';

/**
 * Split a glob into literal segments around its UNESCAPED `*` wildcards, honouring the same escapes as
 * {@link globToRegexSource} (`\\*` is a literal asterisk, `\\\\` a literal backslash, a lone backslash stays one).
 */
function globSegments(pattern: string): string[] {
  const segs: string[] = [''];
  for (let i = 0; i < pattern.length; i++) {
    const ch = pattern[i]!;
    if (ch === '\\') {
      const next = pattern[i + 1];
      if (next === '*') { segs[segs.length - 1] += '*'; i++; continue; }
      if (next === '\\') { segs[segs.length - 1] += '\\'; i++; continue; }
      segs[segs.length - 1] += '\\';
      continue;
    }
    if (ch === '*') { segs.push(''); continue; }
    segs[segs.length - 1] += ch;
  }
  return segs;
}

/**
 * Match without a regular expression: anchored first/last segments plus a leftmost scan for the middle ones.
 * `*` spans anything (newlines included). Linear in the value for any number of wildcards, where the equivalent
 * `^a.*b.*c…$` regex backtracks polynomially and froze the engine on a long command with a many-wildcard rule.
 */
function globTest(pattern: string, value: string, caseInsensitive: boolean): boolean {
  const segs = globSegments(pattern);
  const v = caseInsensitive ? value.toLowerCase() : value;
  const segsCmp = caseInsensitive ? segs.map((x) => x.toLowerCase()) : segs;
  const stars = segs.length - 1;
  if (stars === 0) return v === segsCmp[0];
  // A sole trailing ` *` also matches the bare prefix (legacy `git:*` semantics; see globToRegexSource).
  if (stars === 1 && pattern.endsWith(' *') && segsCmp[1] === '' && segsCmp[0]!.endsWith(' ')) {
    const prefix = segsCmp[0]!.slice(0, -1);
    return v === prefix || v.startsWith(prefix + ' ');
  }
  const first = segsCmp[0]!;
  const last = segsCmp[stars]!;
  if (v.length < first.length + last.length || !v.startsWith(first) || !v.endsWith(last)) return false;
  const end = v.length - last.length;
  let pos = first.length;
  for (let i = 1; i < stars; i++) {
    const seg = segsCmp[i]!;
    if (!seg) continue;
    const at = v.indexOf(seg, pos);
    if (at < 0 || at + seg.length > end) return false;
    pos = at + seg.length;
  }
  return true;
}

/**
 * Match a glob-like pattern (only `*` is special, expanding to any run of
 * characters; every other metachar is escaped) against a value. This is the
 * canonical wildcard matcher reused by MCP-server allowlists, permission rules
 * and the HTTP-hook URL allowlist — do not re-implement it per site.
 *
 * `caseInsensitive` (default false) adds the regex `i` flag, mirroring the reference's
 * `matchWildcardPattern(pattern, command, caseInsensitive)` (shellRuleMatching.ts
 * L90-L94/L150). It is used for case-insensitive filesystems (macOS/Windows) where
 * a path deny/allow rule should match regardless of letter-case.
 */
export function wildcardMatch(pattern: string, value: string, caseInsensitive = false): boolean {
  return matchPattern(pattern, value, caseInsensitive);
}

export function matchPattern(pattern: string, value: string, caseInsensitive = false): boolean {
  if (pattern.includes('\x00') || value.includes('\x00')) return false;
  // Length cap (shared with the untrusted-regex pre-validator): a permission/
  // hook matcher comes from settings, a plugin's hooks.json, or a model-supplied
  // plan-mode rule. Each `*` expands to `.*`, so a pathologically long matcher
  // compiles into a correspondingly huge regex whose `^.*…$` scan over a crafted
  // value is a ReDoS vector on the single engine thread. A matcher far longer
  // than any legitimate command/URL/path is refused (never matches) up front,
  // before it can be compiled or run — mirroring the length cap in
  // {@link findUnsafePatternReason}. The literal `*` match-all above is exempt.
  if (pattern.length > DEFAULT_MAX_PATTERN_LENGTH) return false;
  if (pattern === '*') return true;
  if (caseInsensitive
    ? pattern.toLowerCase() === value.toLowerCase()
    : pattern === value) return true;

  return globTest(pattern, value, caseInsensitive);
}

/**
 * Match a ROOTED file-rule pattern (`//…`, `~/…`, `/…`) against an absolute
 * candidate path after resolving the pattern against its root via
 * {@link patternWithRoot}. Returns `null` for a root-agnostic (bare / `./`) pattern
 * so the caller falls back to AMI's existing raw-glob matcher — this keeps
 * bare-pattern behavior byte-for-byte unchanged and makes the rooted-form resolution
 * purely ADDITIVE (it can only make a rooted rule that previously could not match
 * start matching the file it names).
 *
 * A trailing `/**` is treated gitignore-style: it matches BOTH the directory itself
 * and everything inside it (parity with the reference stripping `/**` before handing the
 * pattern to the `ignore` library, which matches a bare `dir` against `dir` and
 * `dir/anything`).
 */
export function matchRootedFileRulePattern(
  pattern: string,
  absPath: string,
  opts: { sourceRoot?: string; home?: string; caseInsensitive?: boolean } = {},
): boolean | null {
  const { relativePattern, root } = patternWithRoot(
    pattern,
    opts.sourceRoot ?? process.cwd(),
    opts.home ?? userHomeDir(),
  );
  if (root === null) return null; // root-agnostic — caller uses the raw matcher
  const ci = opts.caseInsensitive ?? false;
  const absPattern = path.posix.join(root.replace(/\\/g, '/'), relativePattern);
  const candidate = absPath.replace(/\\/g, '/');
  if (absPattern.endsWith('/**')) {
    const base = absPattern.slice(0, -3);
    if (ci ? candidate.toLowerCase() === base.toLowerCase() : candidate === base) return true;
  }
  return matchPattern(absPattern, candidate, ci);
}
