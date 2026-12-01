// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { parseBashAST, extractCommands, CommandNode, PARSE_ABORTED, ParseBudget, analyzeCommandStructure } from './bash-parser';
import { CHECK_IDS, PASS, fail } from './bash-security-strip-invisible-unicode';
import type { SecurityCheckResult } from './bash-security-strip-invisible-unicode';
import { checkSedExpression, extractSedExpressions, sedExpressionTooComplex, splitShellSegments } from './bash-security-strip-heredoc-bodies';
import { hasUnbalancedQuotes } from './bash-security-get-glob-base-directory';
import { tokenizeSegmentArgs } from './bash-security-extract-input-redirection-paths';
import { stripSafeWrappers } from './bash-security-safe-wrappers';

const UNICODE_WS_RE =
  new RegExp("[\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000\uFEFF]");

const ZSH_DANGEROUS_COMMANDS = new Set([
  'zmodload', 'emulate',
  'sysopen', 'sysread', 'syswrite', 'sysseek',
  'zpty', 'ztcp', 'zsocket', 'mapfile',
  'zf_rm', 'zf_mv', 'zf_ln', 'zf_chmod', 'zf_chown', 'zf_mkdir', 'zf_rmdir', 'zf_chgrp',
]);

const ZSH_PRECOMMAND_MODIFIERS = new Set(['command', 'builtin', 'noglob', 'nocorrect']);

export function validateUnicodeWhitespace(command: string): SecurityCheckResult {
  if (UNICODE_WS_RE.test(command)) {
    return fail(CHECK_IDS.UNICODE_WHITESPACE, 'Command contains Unicode whitespace characters that could cause parsing inconsistencies');
  }
  return PASS;
}

export function validateZshDangerousCommands(command: string): SecurityCheckResult {
  const trimmed = command.trim();
  const tokens = trimmed.split(/\s+/);
  let baseCmd = '';
  for (const token of tokens) {
    if (/^[A-Za-z_]\w*=/.test(token)) continue;
    if (ZSH_PRECOMMAND_MODIFIERS.has(token)) continue;
    baseCmd = token;
    break;
  }

  if (ZSH_DANGEROUS_COMMANDS.has(baseCmd)) {
    return fail(CHECK_IDS.ZSH_DANGEROUS_COMMANDS, `Command uses Zsh-specific '${baseCmd}' which can bypass security checks`);
  }

  if (baseCmd === 'fc' && /\s-\S*e/.test(trimmed)) {
    return fail(CHECK_IDS.ZSH_DANGEROUS_COMMANDS, "Command uses 'fc -e' which can execute arbitrary commands via editor");
  }

  return PASS;
}

/** First non-assignment token of a segment (after safe wrappers), path-stripped. */
export function segmentBaseCommand(seg: string): string {
  const tokens = stripSafeWrappers(seg.trim()).trim().split(/\s+/);
  for (const t of tokens) {
    if (!t) continue;
    if (/^[A-Za-z_]\w*=/.test(t)) continue;
    return t.replace(/^.*\//, '');
  }
  return '';
}

/**
 * Approval-affordance clause appended to every SED_DANGEROUS block message.
 *
 * AMI's sed messages are more SPECIFIC than the reference's generic "sed command
 * requires approval (contains potentially dangerous operations)" (reference:
 * BashTool/sedValidation.ts checkSedConstraints), but they historically omitted
 * the one thing the reference's wording carries: an AFFORDANCE telling the user the
 * restriction is a gate with a path forward, not a dead end. the reference frames the
 * block as actionable/overridable ('requires approval'); AMI surfaces these as a
 * bare `Error: …` (bash.ts) with no hint of how to proceed. This clause closes
 * that gap WITHOUT losing AMI's specificity — it is appended to every sed block
 * so the model/user always sees a concrete next step. It is truthful: sed
 * write/execute operations ARE gated (not silently allowed), and the dedicated
 * file-editing tool is the real, supported way to perform a file write.
 */
const SED_APPROVAL_AFFORDANCE =
  ' — sed write/execute operations are gated for safety, not permanently blocked:'
  + ' use the dedicated file-editing tool for file writes, or re-run the sed without the'
  + ' write/execute operation to proceed.';

/**
 * Build a SED_DANGEROUS failure whose message carries the approval affordance
 * ({@link SED_APPROVAL_AFFORDANCE}). Single source for the affordance so every
 * sed block — current and future — stays consistent and no site can drift back
 * to a bare, dead-end message.
 */
function sedBlock(message: string): SecurityCheckResult {
  return fail(CHECK_IDS.SED_DANGEROUS, message + SED_APPROVAL_AFFORDANCE);
}

/** Full dangerous-sed inspection of ONE segment whose base command is sed. */
function checkSedSegment(seg: string): SecurityCheckResult {
  const trimmed = seg.trim();
  const sedArgs = trimmed.replace(/^.*?\bsed\b\s*/, '');

  // Fail closed on malformed quoting. AMI extracts sed expressions with
  // quote-delimited regexes; an unbalanced quote makes that extraction
  // unreliable (a `w FILE` / `e` command can hide in the mis-tokenized tail), so
  // a sed segment whose quotes do not balance cannot be statically proven safe
  // and is rejected rather than auto-approved. Parity with the reference's
  // tryParseShellCommand throw → deny / hasFileArgs→true-on-parse-failure
  // (sedValidation.ts L247-260).
  if (hasUnbalancedQuotes(sedArgs)) {
    return sedBlock('sed command has unbalanced quoting and cannot be statically verified as safe');
  }

  // Block non-ASCII characters in sed expressions (potential injection)
  if (/[^\x00-\x7F]/.test(sedArgs)) {
    return sedBlock('sed expression contains non-ASCII characters');
  }

  // Combined/adjacent dangerous flag forms: -ew, -eW, -ee, -we — the -e script
  // flag fused with a write/execute command, which word-boundary checks miss.
  if (/(?:^|\s)-[a-zA-Z]*e[wWe]/.test(trimmed) || /(?:^|\s)-[a-zA-Z]*w[eE]/.test(trimmed)) {
    return sedBlock('sed combines the -e script flag with a write/execute command');
  }

  const expressions = extractSedExpressions(trimmed);
  // When no quoted/`-e=` expression is present, fall back to scanning the raw
  // args (covers unquoted scripts).
  const toCheck = expressions.length > 0 ? expressions : [sedArgs];
  for (const expr of toCheck) {
    const reason = checkSedExpression(expr);
    if (reason) return sedBlock(reason);
    const complex = sedExpressionTooComplex(expr);
    if (complex) return sedBlock(complex);
  }

  // 'y' (transliterate) with potential follow-up commands
  if (/(?:^|[;'"])y[\/|#]/.test(sedArgs)) {
    return sedBlock("sed 'y' (transliterate) command can be chained with dangerous operations");
  }

  // Negation operator '!' which can invert address matching
  if (/!\s*[dewWrRqQ]/.test(sedArgs)) {
    return sedBlock("sed negation operator '!' with command can bypass address restrictions");
  }

  // Tilde addresses (GNU sed extension)
  if (/~/.test(sedArgs) && !/s[\/|#@,].*~/.test(sedArgs)) {
    return sedBlock("sed tilde address is a GNU extension with non-obvious semantics");
  }

  // In-place editing of sensitive paths
  if (/(?:^|\s)-i(?:\s|$|[.'"\\])/.test(trimmed) || /--in-place/.test(trimmed)) {
    const sensitivePatterns = [
      /\/etc\//, /\/root\//, /\.ssh\//, /\.env\b/, /\.bashrc/, /\.profile/,
      /\.zshrc/, /\.bash_profile/, /authorized_keys/, /shadow/, /passwd/,
    ];
    for (const pat of sensitivePatterns) {
      if (pat.test(trimmed)) {
        return sedBlock(`sed in-place edit targets sensitive path matching ${pat.source}`);
      }
    }
  }

  return PASS;
}

export function validateSedDangerous(command: string): SecurityCheckResult {
  // Validate sed in EVERY segment of a compound/piped command, not only when sed
  // is the first word (e.g. `echo hi && sed -e 'w /tmp/evil' file`).
  for (const seg of splitShellSegments(command)) {
    if (segmentBaseCommand(seg) !== 'sed') continue;
    const r = checkSedSegment(seg);
    if (!r.safe) return r;
  }
  return PASS;
}

/**
 * Tokenization-based read-only classification for `sed` commands used by the bash
 * permission classifier's auto-approve gate. A sed invocation is read-only when it
 * only prints to stdout — i.e. it carries NO in-place write flag (`-i` /
 * `--in-place`, the `--in-place=SUFFIX` form, the inline backup form `-i.bak`, or
 * `i` fused into a short-flag cluster such as `-ni`). Each shell segment is
 * tokenized with AMI's quote-aware tokenizer ({@link tokenizeSegmentArgs}) rather
 * than substring-matched, so:
 *   - an in-place flag belonging to a DIFFERENT command in a compound
 *     (`ls -li && sed 's/a/b/' f`) no longer forces the sed to look mutating;
 *   - a quoted `-i` inside the script (`sed 's/-i/X/' f`) is not mistaken for a
 *     flag; and
 *   - a file literally named `-i.txt` after `--` (`sed 's/x/y/' -- -i.txt`) is
 *     treated as a positional, not an in-place flag.
 * Parity with the reference's shell-quote-tokenized isReadOnlySed
 * (BashTool/sedValidation.ts), replacing the previous raw-string `-...i` regex in
 * {@link PermissionManager.classifyBashCommand}.
 *
 * Returns true only when the command actually contains at least one sed invocation
 * AND every sed invocation is stdout-only; returns false otherwise (no sed, any
 * in-place write, or a sed segment whose quoting cannot be tokenized — fail
 * closed). Write/execute sed scripts (`w`/`e`) are rejected upstream by
 * {@link validateBashSecurity}; this is strictly the read-only auto-approve gate.
 */
export function isReadOnlySedCommand(command: string): boolean {
  let sawSed = false;
  for (const seg of splitShellSegments(command)) {
    if (segmentBaseCommand(seg) !== 'sed') continue;
    sawSed = true;
    if (sedSegmentWritesInPlace(seg)) return false;
  }
  return sawSed;
}

/**
 * True when a single `sed` segment carries an in-place write flag. Fails closed
 * (returns true — "writes") on an unbalanced-quote segment that cannot be
 * tokenized reliably, matching {@link checkSedSegment}'s deny-on-unparseable
 * posture.
 */
function sedSegmentWritesInPlace(seg: string): boolean {
  const trimmed = stripSafeWrappers(seg.trim()).trim();
  const sedTail = trimmed.replace(/^.*?\bsed\b\s*/, '');
  if (hasUnbalancedQuotes(sedTail)) return true;
  for (const tok of tokenizeSegmentArgs(sedTail)) {
    if (tok === '--') break; // end of options: remaining tokens are positionals
    if (tok === '-i' || tok === '--in-place') return true;
    if (tok.startsWith('--in-place=')) return true;
    if (tok.startsWith('-i')) return true; // inline backup suffix: -i.bak
    // Fused short-flag cluster containing `i` (e.g. -ni, -nri, -ri).
    if (/^-[A-Za-z]+$/.test(tok) && tok.includes('i')) return true;
  }
  return false;
}

const AST_BLOCKED_COMMANDS = new Set([
  'nc', 'ncat', 'socat', 'telnet',
  // dd — removed: now handled by detectDangerousDd with nuanced if=/of= checks
  'mkfs', 'fdisk', 'parted',
  'iptables', 'ip6tables', 'nft',
  // crontab moved to detectPersistenceCommands — allows `crontab -l` (read-only)
  'useradd', 'userdel', 'usermod', 'groupadd', 'groupdel',
  'mount', 'umount',
  'insmod', 'rmmod', 'modprobe',
]);

export function validateASTCommands(command: string, budget?: ParseBudget): SecurityCheckResult {
  // Fail-closed fallback: the AST parser returns null on syntactically complex /
  // unparseable input, which previously let AST-only-blocked commands (useradd,
  // mkfs, mount, nc, …) pass unchecked when the parse was unavailable. Scan each
  // compound/pipeline segment's resolved base command directly so these stay
  // blocked regardless of parser availability.
  for (const seg of splitShellSegments(command)) {
    const base = segmentBaseCommand(seg);
    if (base && AST_BLOCKED_COMMANDS.has(base)) {
      return fail(CHECK_IDS.AST_HIDDEN_COMMAND, `blocked command '${base}' found in command`);
    }
  }

  const ast = parseBashAST(command, budget);
  // Fail-CLOSED on an aborted parse: the parser ran but exhausted its resource
  // budget (node count / wall-clock timeout) or threw on pathological input.
  // Such a command cannot be statically analyzed, so block it rather than fall
  // through to the permissive "no AST → pass" path (parity: the reference PARSE_ABORTED).
  if (ast === PARSE_ABORTED) {
    return fail(CHECK_IDS.PARSE_ABORTED, 'Command too complex to statically analyze (parser aborted on resource budget) — blocked');
  }
  if (!ast) return PASS;

  const commands = extractCommands(ast);
  for (const cmd of commands) {
    const base = cmd.replace(/^.*\//, '');
    if (AST_BLOCKED_COMMANDS.has(base)) {
      return fail(CHECK_IDS.AST_HIDDEN_COMMAND, `AST analysis found blocked command '${base}' in compound expression`);
    }
  }

  function checkSubshellDepth(node: CommandNode, depth: number): SecurityCheckResult {
    if (depth > 5) {
      return fail(CHECK_IDS.AST_HIDDEN_COMMAND, 'Excessive subshell nesting depth (>5) — potential obfuscation');
    }
    if (node.children) {
      for (const child of node.children) {
        const childDepth = (child.type === 'subshell' || child.type === 'command_substitution') ? depth + 1 : depth;
        const r = checkSubshellDepth(child, childDepth);
        if (!r.safe) return r;
      }
    }
    return PASS;
  }

  // Short-circuit the subshell-depth walk using the unified command-structure
  // analysis: depth can only exceed the cap when a subshell `(...)` or a command
  // substitution `$(...)`/backtick (the only depth-incrementing AST node kinds)
  // is present. When neither is, the walk is guaranteed to return PASS, so skip
  // it. Behavior-preserving; also makes analyzeCommandStructure a real consumer.
  const structure = analyzeCommandStructure(command, ast);
  if (structure.compoundStructure.hasSubshell || structure.dangerousPatterns.hasCommandSubstitution) {
    const depthResult = checkSubshellDepth(ast, ast.type === 'subshell' ? 1 : 0);
    if (!depthResult.safe) return depthResult;
  }

  return PASS;
}
