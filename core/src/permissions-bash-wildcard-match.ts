// Split from permissions-bash-rule-matching.ts (move-only).
import * as path from 'path';
import * as os from 'os';
import { globToRegexSource } from './glob-to-regex';
import { memoizeWithLRU } from './utils/memoize';
import { DEFAULT_MAX_PATTERN_LENGTH } from './safe-regex';
import { patternWithRoot } from './permissions-strip-output-redirections';

/**
 * Compile+cache a glob pattern's regex, bounded via the shared LRU memoizer so a
 * long-lived process matching many distinct rules can never grow this cache
 * without bound (dotAll `s`: `*` also spans embedded newlines, so a rule like
 * `*rm -rf*` still matches a multi-line command and a deny cannot be bypassed by
 * splitting the command across lines — the reference's dotAll wildcard matching).
 */
const _compilePattern = memoizeWithLRU(
  // The cache key is prefixed with `i` (case-insensitive) or `s` (case-sensitive)
  // so the two flavours of the same pattern don't collide in the LRU.
  (key: string): RegExp => new RegExp(`^${globToRegexSource(key.slice(1))}$`, key[0] === 'i' ? 'si' : 's'),
  (key: string) => key,
  1000,
);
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

  return _compilePattern((caseInsensitive ? 'i' : 's') + pattern).test(value);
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
    opts.home ?? os.homedir(),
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
