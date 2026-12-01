// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { parseBashAST, extractDeclaredAssignments, PARSE_ABORTED } from './bash-parser';
import { CODE_LOADING_VARIABLES as PINNED_CODE_LOADING_VARIABLES } from '../env-protection';
import { stripInvisibleUnicode } from './bash-security-strip-invisible-unicode';
import { splitShellSegments } from './bash-security-strip-heredoc-bodies';
import { POLICY_SOURCE_VARIABLES, tokenizeSegmentArgs } from './bash-security-extract-input-redirection-paths';
import { stripSafeWrappers } from './bash-security-safe-wrappers';

// ---------------------------------------------------------------------------
// Code-loading & policy-source variable protection
// ---------------------------------------------------------------------------

// Canonical code-loading variable set lives in env-protection.ts (the single
// source of truth consumed by the settings-env trust filter). The bash-command
// guard reuses that exact set — exported here as an array for the introspection
// payload — so a variable that can inject code into child processes (dynamic
// linker families, shell-init hooks, AND per-language module loaders such as
// PYTHONPATH/NODE_PATH/CLASSPATH/RUBYLIB/GOFLAGS/RUSTFLAGS/PERL5LIB/PERLLIB) is
// blocked identically whether it is set from a settings `env` block or inline in
// a bash command. Previously this guard enumerated only the 12 linker/shell vars,
// letting `export PYTHONPATH=/evil && python x.py` slip past the command check.
export const CODE_LOADING_VARIABLES: readonly string[] = [...PINNED_CODE_LOADING_VARIABLES];

const PINNED_VARIABLES_UPPER = new Set(
  [...CODE_LOADING_VARIABLES, ...POLICY_SOURCE_VARIABLES].map(v => v.toUpperCase()),
);

export function detectCodeLoadingEnvSet(command: string): { blocked: boolean; variable?: string } {
  const patterns = [
    /\bexport\s+([A-Za-z_]\w*)=/g,
    /\bdeclare\s+-x\s+([A-Za-z_]\w*)=/g,
    /\bunset\s+([A-Za-z_]\w*)/g,
    /\benv\s+(?:-\S+\s+)*([A-Za-z_]\w*)=/g, // eslint-disable-line security/detect-unsafe-regex -- \S and \s are disjoint, each iteration advances
    /(?:^|(?<=\s|;|&&|\|\|))([A-Za-z_]\w*)=\S+\s+\S/g, // eslint-disable-line security/detect-unsafe-regex -- lookbehind is constant-length per alternative, linear
  ];

  for (const re of patterns) {
    re.lastIndex = 0;
    let m;
    while ((m = re.exec(command)) !== null) {
      const varName = m[1];
      if (varName && PINNED_VARIABLES_UPPER.has(varName.toUpperCase())) {
        return { blocked: true, variable: varName };
      }
    }
  }

  // Structural pass: the regex above misses declaration keywords other than
  // `export`/`declare -x`/`unset` — a pinned variable set via `readonly`,
  // `local`, `typeset`, or `declare` (without `-x`) would otherwise slip through
  // (e.g. `readonly LD_PRELOAD=/evil.so`). Recover them from the parsed AST's
  // declaration commands so every declaration form is covered uniformly.
  const ast = parseBashAST(command);
  if (ast && ast !== PARSE_ABORTED) {
    for (const { variable } of extractDeclaredAssignments(ast)) {
      if (PINNED_VARIABLES_UPPER.has(variable.toUpperCase())) {
        return { blocked: true, variable };
      }
    }
  }
  return { blocked: false };
}

/**
 * Detect `declare`/`typeset`/`local` assignments whose flags or subscripts
 * change assignment semantics into a code-execution primitive — the bash
 * builtins' arithmetic-evaluation escape hatch (mirrors the reference's
 * walkArgument declaration-command guard, utils/bash/ast.ts:609-654).
 *
 *   - `-i` (integer): `declare -i X='a[$(cmd)]'` arithmetically evaluates the
 *     RHS at assignment time, running `$(cmd)` EVEN from a single-quoted
 *     raw_string. AMI's `$()`/backtick detectors skip single-quoted content,
 *     so this slips past them.
 *   - `-a` / `-A` (array): subscript arithmetic on assignment — same eval.
 *   - `-n` (nameref): `declare -n X=Y; $X` dereferences to $Y's value; argv
 *     shows `Y` while bash runs whatever $Y holds — a static-model bypass.
 *   - A bare positional assignment carrying a subscript (`declare 'x[$(id)]=1'`)
 *     implicitly creates an array element, arithmetically evaluating the
 *     subscript and running `$(id)` with NO flag at all.
 *
 * Scoped to declare/typeset/local only: `export -n` means "remove the export
 * attribute" (not nameref), and export/readonly reject `[` in identifiers
 * before any evaluation, so they carry none of these primitives.
 */
export function detectDangerousDeclare(command: string): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);
  for (const seg of splitShellSegments(stripped)) {
    const tokens = tokenizeSegmentArgs(stripSafeWrappers(seg.trim()).trim());
    let i = 0;
    while (i < tokens.length && /^[A-Za-z_]\w*=/.test(tokens[i]!)) i++; // skip env assignments
    const base = (tokens[i] ?? '').replace(/^.*\//, '');
    if (base !== 'declare' && base !== 'typeset' && base !== 'local') continue;
    for (const arg of tokens.slice(i + 1)) {
      // -n (nameref) / -i (integer) / -a / -A (array) flags, possibly combined
      // (e.g. `-ai`). -r/-x/-g/-p/-f/-F are inert and do not match.
      if (/^-[a-zA-Z]*[niaA]/.test(arg)) {
        return { blocked: true, reason: `declare flag ${arg} changes assignment semantics (nameref/integer/array subscript) and can arithmetically evaluate command substitutions at assignment time` };
      }
      // Bare positional assignment carrying an array subscript.
      if (arg[0] !== '-' && /^[^=]*\[/.test(arg)) {
        return { blocked: true, reason: `declare positional '${arg}' contains an array subscript — bash evaluates $(cmd) inside subscripts at assignment time` };
      }
    }
  }
  return { blocked: false };
}
