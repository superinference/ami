// Split from permissions-bash-rule-matching.ts (move-only).
import { deobfuscateEnvExpansion } from './tools/command-normalize';
import { canonicalizePowerShellCommandName } from './tools/powershell-security';
import {
  ENV_VAR_ASSIGN_RE,
  MAX_SUBCOMMANDS_FOR_SECURITY_CHECK,
  extractCommandSubstitutions,
  normalizeCommandForMatching,
  splitCompoundCommand,
} from './permissions-strip-output-redirections';
import { commandHasRulePrefix, stripSingleQuotedSpans } from './permissions-policy-memo';
import { permissionRuleExtractPrefix } from './permissions-get-skill-scope-rule';
import { matchPattern } from './permissions-bash-wildcard-match';
import { MAX_COMMAND_PARSE_DEPTH } from './permissions-get-paths-for-permission-check';
import { splitCommandSubstitutions } from './tools/bash-command-substitution';
import { SAFE_ENV_VARS, stripEnvVarPrefix } from './permissions-bash-rule-validation';

function matchBashSub(pattern: string, sub: string, ruleAction: 'allow' | 'deny' | 'ask'): boolean {
  // Allow rules strip only SAFE_ENV_VARS (an unsafe env prefix must break the
  // match → prompt); deny/ask rules strip ALL env vars so no prefix can hide a
  // denied command.
  const strippedRaw = stripEnvVarPrefix(sub, /* safeEnvOnly */ ruleAction === 'allow');
  // the reference `cmd:*` prefix convention (validated + stored but previously unmatched):
  // a `prefix:*` rule grants/denies the command prefix plus any arguments. Checked
  // ahead of the glob match because `:` is otherwise a literal glob character.
  const rulePrefix = permissionRuleExtractPrefix(pattern);
  if (rulePrefix !== null && commandHasRulePrefix(strippedRaw, rulePrefix)) return true;
  if (matchPattern(pattern, strippedRaw)) return true;
  // Env-prefix-scoped rule parity: the reference deliberately KEEPS leading `VAR=...`
  // assignments in the matchable command prefix (`GOEXPERIMENT=synctest go test`,
  // `PYTHONPATH=/tmp python3`) so an allow/deny rule can be scoped to a command
  // TOGETHER WITH its specific env prefix (utils/bash/commands.ts L478-484). AMI
  // otherwise strips env vars before matching, which makes a rule that names a
  // SAFE_ENV_VARS prefix (e.g. `Bash(GOEXPERIMENT=synctest go test:*)`) unmatchable
  // — `GOEXPERIMENT` is stripped from the command, so the prefix never lines up.
  // When the RULE pattern ITSELF carries a leading env-var assignment, also match it
  // against the command's RAW (unstripped) form. Additive + safe: only a rule that
  // literally names the env prefix benefits — a bare `go test:*` rule still sees only
  // the stripped command (the raw `GOEXPERIMENT=… go test` would NOT satisfy a bare
  // `go test` prefix), so this never broadens an un-scoped allow.
  if (ENV_VAR_ASSIGN_RE.test(pattern.trimStart())) {
    const rawSub = sub.trim();
    if (rulePrefix !== null && commandHasRulePrefix(rawSub, rulePrefix)) return true;
    if (matchPattern(pattern, rawSub)) return true;
  }
  // PowerShell cross-alias rule matching (Windows only — AMI's bash tool runs
  // PowerShell on Windows): a rule written for one spelling of a cmdlet also
  // matches the command's OTHER spellings of the same canonical cmdlet, so a
  // deny on `Remove-Item` blocks `rm`/`del`/`ri` and a rule on `rm` blocks
  // `Remove-Item`. Deny/ask strip a module prefix (fail-safe over-match); allow
  // keeps it (allow must never over-match a differently-scoped cmdlet). The
  // compare is case-insensitive, mirroring Windows + the reference's PowerShell
  // filterRulesByContentsMatchingInput. Gated off POSIX so a Linux `rm`/`echo`
  // is never canonicalized into a PowerShell cmdlet (which would fail OPEN on an
  // allow rule or wrongly fire a PowerShell-named deny).
  if (process.platform === 'win32') {
    const canonCmd = canonicalizePowerShellCommandName(strippedRaw, /* stripModule */ true);
    const canonPat = canonicalizePowerShellCommandName(pattern, /* stripModule */ ruleAction !== 'allow');
    if ((canonCmd !== strippedRaw || canonPat !== pattern) &&
        matchPattern(canonPat, canonCmd, /* caseInsensitive */ true)) {
      return true;
    }
  }
  if (ruleAction === 'allow') return false;
  // Strip env prefix FIRST (handles quoted values like FOO="a b"), THEN collapse
  // obfuscation and drop quote/backtick characters from the remaining command.
  const deob = deobfuscateEnvExpansion(strippedRaw).replace(/["'`]/g, '');
  if (deob === strippedRaw) return false;
  // A deny/ask `prefix:*` rule must also catch the de-obfuscated form so a denied
  // prefix cannot be hidden behind quote/expansion obfuscation.
  if (rulePrefix !== null && commandHasRulePrefix(deob, rulePrefix)) return true;
  return matchPattern(pattern, deob);
}

export function matchBashPattern(pattern: string, command: string, ruleAction: 'allow' | 'deny' | 'ask'): boolean {
  // Heredoc bodies are stripped BEFORE line-continuation joining (see
  // {@link normalizeCommandForMatching}) so a continuation inside a heredoc body
  // can never shift the closing delimiter and hide a real post-heredoc statement
  // from the sub-command matcher — the ordering guarantee an `allow` rule relies on.
  const normalized = normalizeCommandForMatching(command);
  const subCommands = splitCompoundCommand(normalized);

  // Fail-closed on compound-command fanout above the cap: an allow rule must NOT
  // auto-approve a pathologically wide chain (it falls through to a prompt).
  // Deny/ask matching deliberately keeps scanning so a denied command cannot be
  // hidden by padding a chain past the cap (CC-643).
  if (ruleAction === 'allow' && subCommands.length > MAX_SUBCOMMANDS_FOR_SECURITY_CHECK) {
    return false;
  }

  let baseMatch: boolean;
  if (subCommands.length <= 1) {
    // Use the single sub-command (which has been unwrapped from control
    // structures) rather than the original normalized string, so that
    // e.g. "for f in *.ts; do cat $f; done" matches a "cat *" rule.
    const effective = subCommands.length === 1 ? subCommands[0] : normalized;
    baseMatch = matchBashSub(pattern, effective, ruleAction);
  } else if (ruleAction === 'allow') {
    baseMatch = subCommands.every(sub => matchBashSub(pattern, sub, 'allow'));
  } else {
    // deny / ask: any sub-command match triggers
    baseMatch = subCommands.some(sub => matchBashSub(pattern, sub, ruleAction));
  }
  if (baseMatch) return true;

  // M1: deny/ask rules ALSO decompose `$(...)` / backtick command substitutions
  // (recursively) and match each extracted inner command, so a denied command
  // cannot hide inside a substitution (e.g. `echo $(rm -rf x)`). Allow matching
  // stays STRICT above — decomposition can only ADD denies, never broaden allows.
  if (ruleAction === 'allow') return false;
  for (const inner of substitutionCommands(command, normalized)) {
    for (const sub of splitCompoundCommand(inner)) {
      if (matchBashSub(pattern, sub, ruleAction)) return true;
    }
  }
  return false;
}

/**
 * The commands the substitutions of `command` run, nested ones included. Matching normalizes the command first,
 * which drops here-doc bodies, but bash expands `$(…)` and backticks in an unquoted body; so the command as written
 * is split with the here-doc-aware splitter, whose quoted bodies stay text. When it cannot split the command with
 * certainty, every substitution in the raw text counts, quoted bodies included: a deny rule errs toward firing.
 */
function substitutionCommands(command: string, normalized: string): string[] {
  const found = new Set(extractCommandSubstitutions(normalized));
  const walk = (cmd: string, depth: number): void => {
    if (depth > MAX_COMMAND_PARSE_DEPTH) return;
    const split = splitCommandSubstitutions(cmd);
    if (!split) {
      for (const inner of extractCommandSubstitutions(cmd)) found.add(inner);
      return;
    }
    for (const inner of split.inner) {
      if (inner === cmd || found.has(inner)) continue;
      found.add(inner);
      walk(inner, depth + 1);
    }
  };
  if (command.includes('<<')) walk(command, 0);
  return [...found];
}

/** True when a single argument token carries a VARIABLE expansion whose value
 *  an allow rule never vetted: a reference `$NAME` / `${NAME}` / `$env:NAME`
 *  whose name is not a vetted {@link SAFE_ENV_VARS} entry. Arithmetic `$((…))`
 *  and special/positional params (`$1`, `$@`, `$?`, `$$`) are not value leaks.
 *  Command substitutions (`$(…)` / backtick) are intentionally NOT handled here
 *  — AMI already decomposes substitutions in the deny/ask matcher (and elevates
 *  a destructive inner to a prompt), so folding them in would both regress the
 *  "benign `$(date)` stays allowed" behavior and duplicate that path. */
function argTokenLeaksValue(token: string, vetted?: ReadonlySet<string>): boolean {
  // Named variable expansion: `$NAME`, `${NAME}`, or PowerShell-style `$env:NAME`.
  const re = /\$\{?(?:env:)?([A-Za-z_][A-Za-z0-9_]*)/g;
  let m: RegExpExecArray | null;
  while ((m = re.exec(token)) !== null) {
    const name = m[1]!;
    // A vetted SAFE_ENV_VARS name OR a loop variable bound to a non-leaking
    // word-list (see {@link collectSafeLoopVars}) is not a value leak.
    if (!SAFE_ENV_VARS.has(name) && !(vetted && vetted.has(name))) return true;
  }
  return false;
}

/**
 * Variable names bound by a `for NAME in LIST` whose word-LIST introduces no
 * unvetted value expansion (a glob/literal list such as `*.ts` or `a b c`). Such
 * a loop variable's runtime values come from that already-vetted list — NOT from
 * an unvetted env/secret — so expanding it in a loop-body argument is not a value
 * leak and must not withhold allow-rule auto-approval (the for-loop-with-glob
 * perk: `for f in *.ts; do cat "$f"; done` stays auto-safe, matching the
 * {@link containsShellSubstitution} tolerance of a quoted loop-body `"$f"`).
 *
 * SECURITY: a list that itself leaks (`for f in $SECRET; do echo "$f"; done`)
 * does NOT vet its variable — `$f` would then iterate the secret's words — so the
 * body's `"$f"` still forces an explicit prompt. Bindings are collected in source
 * order so a later loop's list can safely reference an earlier vetted loop var.
 */
function collectSafeLoopVars(command: string): Set<string> {
  const vetted = new Set<string>();
  // `for NAME in LIST` — LIST runs to the next `;`/newline (where `do` follows).
  const forRe = /\bfor\s+([A-Za-z_][A-Za-z0-9_]*)\s+in\s+([^\n;]*)/g;
  let m: RegExpExecArray | null;
  while ((m = forRe.exec(command)) !== null) {
    const name = m[1]!;
    const listTokens = stripSingleQuotedSpans(m[2]!).trim().split(/\s+/).filter(Boolean);
    if (!listTokens.some(t => argTokenLeaksValue(t, vetted))) vetted.add(name);
  }
  return vetted;
}

/**
 * True when ANY argument of ANY sub-command expands a non-vetted variable — i.e.
 * a user `allow` rule on the command would NOT cover what the expansion actually
 * injects. A user who writes `Bash(echo:*)` asserts that running `echo` is safe,
 * not that `echo $ANTHROPIC_API_KEY` (secret exfiltration) or
 * `echo $env:ANTHROPIC_API_KEY` is safe. The permission engine uses this to
 * withhold allow-rule auto-approval for such a command and force an explicit
 * prompt.
 *
 * Mirrors the reference's `argLeaksValue` (PowerShell `readOnlyValidation.ts`),
 * ported to bash variable-expansion syntax: command-word position is exempt (it
 * is what the allow rule names); only ARGUMENTS are inspected. A reference to a
 * vetted {@link SAFE_ENV_VARS} name (`$NODE_ENV`, `$LANG`) is NOT a leak — those
 * are the same names stripped from an allow-rule env prefix, so the two paths
 * agree on what counts as a safe environment passthrough. Command substitutions
 * are handled separately by the deny/ask substitution-decomposition path.
 */
export function bashCommandArgLeaksValue(command: string): boolean {
  // Same heredoc-before-join ordering as {@link matchBashPattern} so a `$SECRET`
  // reference buried past a heredoc body (or a continuation inside one) is split
  // into the correct arg tokens and not masked by delimiter-shift.
  const normalized = normalizeCommandForMatching(command);
  const vettedLoopVars = collectSafeLoopVars(normalized);
  for (const sub of splitCompoundCommand(normalized)) {
    const stripped = stripSingleQuotedSpans(sub).trim();
    if (!stripped) continue;
    const tokens = stripped.split(/\s+/);
    for (let i = 1; i < tokens.length; i++) {
      if (argTokenLeaksValue(tokens[i]!, vettedLoopVars)) return true;
    }
  }
  return false;
}
