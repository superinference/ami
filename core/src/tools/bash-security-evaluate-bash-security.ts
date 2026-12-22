// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { isEnvTruthy } from '../privacy-level';
import { CHECK_IDS, PASS, extractQuotedContent, fail, stripSafeRedirections, validateBraceExpansion, validateCarriageReturn, validateControlCharacters, validateDangerousVariables, validateDanglingOperator, validateIFSInjection, validateIncompleteCommand, validateInvisibleUnicode, validateObfuscatedFlags, validateProcEnvironAccess } from './bash-security-strip-invisible-unicode';
import type { SecurityCheckResult } from './bash-security-strip-invisible-unicode';
import { validateBackslashEscapedOperators, validateJqDangerous, validateNewlines, validateShellMetacharsInCommands, splitShellSegments } from './bash-security-strip-heredoc-bodies';
import { validateBackslashEscapedWhitespace, validateBacktickInjection, validateCommandSubstitution, validateCommentQuoteDesync, validateDevTcpUdpRedirects, validateMidWordHash, validateProcessSubstitution, validateQuotedNewline, validateRedirections, validateShellQuoteBug, validateUncPath } from './bash-security-contains-vulnerable-unc-path';
import { MAX_AUTO_APPROVE_LENGTH, MAX_SUBCOMMANDS_FOR_SECURITY_CHECK, validateMalformedTokenInjection } from './bash-security-get-glob-base-directory';
import { detectGitCredentialTheft, detectPs4TraceRce, validateDangerousRedirectTargets } from './bash-security-extract-input-redirection-paths';
import { detectContainerEscape, detectDnsExfiltration, detectPersistenceCommands, detectPrivilegeEscalation } from './bash-security-detect-persistence-commands';
import { detectArchiveToolExecution, detectDestructiveTmux, detectNetworkManipulation, detectPackageManagerHijack, detectSourceExecution } from './bash-security-detect-source-execution';
import { detectArithmeticConditionalInjection, detectEvalLikeBuiltins, detectHomoglyphCommandName, detectTildeExpansionVariant } from './bash-security-detect-eval-like-builtins';
import { detectAssignmentTildeExpansion, detectGitWorktreeEscape, detectUnsafeFileCommand } from './bash-security-detect-git-worktree-escape';
import { detectUnsafeWrapperFlags, stripSafeWrappers } from './bash-security-safe-wrappers';
import { validateSedDangerous, validateASTCommands, validateZshDangerousCommands, validateUnicodeWhitespace } from './bash-security-sed-ast-validation';
import { detectDataExfiltration } from './bash-security-detect-data-exfiltration';
import { detectDangerousDeclare } from './bash-security-code-loading-guards';
import { detectAliasRedefinition, detectBase64ShellPipe, detectDangerousDd, detectEscapeObfuscation, detectGitConfigRce } from './bash-security-detect-shell-guards';
import { detectGitInternalWrite, detectPowerShellExecution, detectSelfProcessKill, detectShellStartupWrite } from './bash-security-detect-compound-guards';

export function evaluateBashSecurity(command: string, options?: { detachedMode?: boolean; worktreeIsolation?: boolean; relaxDetachedValidators?: boolean; allowStaticRedirects?: boolean; platform?: NodeJS.Platform; cwd?: string }): SecurityCheckResult {
  // Opt-out escape hatch (parity: the reference CLAUDE_CODE_DISABLE_COMMAND_INJECTION_CHECK,
  // bashPermissions.ts L1217-1220): a truthy SUPERINFERENCE_DISABLE_COMMAND_INJECTION_CHECK
  // (or the cross-framework CLAUDE_CODE_DISABLE_COMMAND_INJECTION_CHECK alias) turns the
  // whole injection/misparsing safety gate OFF (fail-OPEN) for operators who need it.
  // Scope is deliberately this validator battery only — the SEPARATE destructive-command
  // detectors (nuclear rm, credential-path / session-transcript writes, exfiltration, …)
  // live outside validateBashSecurity and are unaffected. Surfaced in `ami --introspect`.
  if (
    isEnvTruthy(process.env.SUPERINFERENCE_DISABLE_COMMAND_INJECTION_CHECK) ||
    isEnvTruthy(process.env.CLAUDE_CODE_DISABLE_COMMAND_INJECTION_CHECK)
  ) {
    return PASS;
  }

  // Measure the UTF-8 BYTE length, not `.length` (UTF-16 code units): a BMP
  // character (CJK etc.) is one code unit but up to three UTF-8 bytes, so
  // `.length` under-reports by up to 3× and would let a long multibyte command
  // slip past the size ceiling. Byte length is the OS-relevant, parity-correct
  // measure (matches the reference's Buffer.byteLength gate).
  const commandByteLength = Buffer.byteLength(command, 'utf8');
  if (commandByteLength > MAX_AUTO_APPROVE_LENGTH) {
    return fail(CHECK_IDS.COMMAND_TOO_LONG, `Command is ${commandByteLength} bytes (limit ${MAX_AUTO_APPROVE_LENGTH}) — too long to auto-approve`);
  }

  // Subcommand fanout cap — short-circuit BEFORE running the per-segment
  // validator battery below. A command that splits into too many segments would
  // otherwise do unbounded regex/parse work per segment (event-loop starvation).
  const segmentCount = splitShellSegments(command).length;
  if (segmentCount > MAX_SUBCOMMANDS_FOR_SECURITY_CHECK) {
    return fail(CHECK_IDS.SUBCOMMAND_FANOUT, `Command splits into ${segmentCount} subcommands (limit ${MAX_SUBCOMMANDS_FOR_SECURITY_CHECK}) — too many to safety-check individually`);
  }

  // PS4 trace-time RCE — a PS4 assignment carrying a command substitution runs
  // the payload at trace time (`set -x`), invisible to argv-based checks.
  {
    const ps4 = detectPs4TraceRce(command);
    if (ps4.blocked) {
      return fail(CHECK_IDS.PS4_TRACE_RCE, ps4.reason!);
    }
  }

  // Dangerous declare/typeset/local — the -i/-a/-A/-n flags and bare array
  // subscripts arithmetically evaluate a (possibly single-quoted) RHS at
  // assignment time, a command-substitution RCE the $()/backtick detectors miss.
  {
    const decl = detectDangerousDeclare(command);
    if (decl.blocked) {
      return fail(CHECK_IDS.DANGEROUS_DECLARE, decl.reason!);
    }
  }

  const detached = options?.detachedMode === true;
  // Validator relaxation in detached mode is OPT-IN. By default detached mode
  // runs the EXACT SAME validators as interactive mode — an unsupervised agent
  // must not silently get more latitude. Only when the caller explicitly passes
  // `relaxDetachedValidators: true` do we skip the three false-positive-prone
  // validators (newlines, redirections, find/grep shell-metachars). The
  // destructive-command guards (git credential theft, nuclear rm, dd, source/
  // eval, etc.) always run in BOTH modes regardless of this flag.
  const relaxDetached = detached && options?.relaxDetachedValidators === true;
  const platform = options?.platform ?? process.platform;
  let result: SecurityCheckResult;

  // Invisible Unicode check — must run FIRST, before any pattern matching,
  // because zero-width characters can split tokens and evade all regexes below.
  result = validateInvisibleUnicode(command);
  if (!result.safe) return result;

  // Non-ASCII homoglyph command name — a command-name token written with
  // look-alike non-ASCII letters (ſ→s, ı→i, Cyrillic/Greek homoglyphs) resolves
  // to the real command at runtime while evading every ASCII-anchored deny regex.
  // Runs right after the invisible-unicode gate so only VISIBLE homoglyphs reach
  // here, and before any content extraction / auto-allow classification.
  {
    const homoglyph = detectHomoglyphCommandName(command);
    if (homoglyph.blocked) {
      return fail(CHECK_IDS.HOMOGLYPH_COMMAND_NAME, homoglyph.reason!);
    }
  }

  // Windows UNC path — must run early, before any read-only auto-allow
  // classification, because resolving a UNC host triggers SMB/WebDAV auth
  // (NTLM-hash theft / data exfil). No-op on non-Windows platforms.
  result = validateUncPath(command, platform);
  if (!result.safe) return result;

  // Tilde-expansion-variant TOCTOU — a path operand that begins with ~user/~+/
  // ~-/~N expands (at exec time) to a directory different from the one static
  // validation resolves, so it can never be silently auto-run. Runs early,
  // before any read-only auto-allow classification downstream.
  {
    const tildeVariant = detectTildeExpansionVariant(command);
    if (tildeVariant.blocked) {
      return fail(CHECK_IDS.TILDE_EXPANSION_VARIANT, tildeVariant.reason!);
    }
  }

  // Assignment-RHS tilde expansion — `VAR=~/x` / `PATH=~/bin:~/tools` resolves to
  // an absolute home path a later `cd $VAR` hides from static validation (TOCTOU).
  {
    const assignTilde = detectAssignmentTildeExpansion(command);
    if (assignTilde.blocked) {
      return fail(CHECK_IDS.ASSIGNMENT_TILDE_EXPANSION, assignTilde.reason!);
    }
  }

  // Pre-validators (run before any content extraction)
  result = validateShellQuoteBug(command);
  if (!result.safe) return result;

  result = validateControlCharacters(command);
  if (!result.safe) return result;

  result = validateCarriageReturn(command);
  if (!result.safe) return result;

  result = validateIFSInjection(command);
  if (!result.safe) return result;

  result = validateMalformedTokenInjection(command);
  if (!result.safe) return result;

  result = validateProcEnvironAccess(command);
  if (!result.safe) return result;

  // Git credential theft — blocks git commands that exfiltrate or tamper with
  // stored credentials without touching credential files directly.
  {
    const credTheft = detectGitCredentialTheft(command);
    if (credTheft.blocked) {
      return fail(CHECK_IDS.GIT_CREDENTIAL_THEFT, credTheft.reason!);
    }
  }

  // Git config RCE keys — blocks `git config` writes / `git -c key=cmd` that set
  // a config key whose value git later executes as a shell command (core.pager,
  // core.sshCommand, core.editor, core.fsmonitor, diff.external, …).
  {
    const gitCfgRce = detectGitConfigRce(command);
    if (gitCfgRce.blocked) {
      return fail(CHECK_IDS.GIT_CONFIG_RCE, gitCfgRce.reason!);
    }
  }

  // DNS exfiltration — blocks DNS lookups with embedded command substitution
  // or piped sensitive data, which smuggle data out via DNS queries.
  {
    const dnsExfil = detectDnsExfiltration(command);
    if (dnsExfil.blocked) {
      return fail(CHECK_IDS.DNS_EXFILTRATION, dnsExfil.reason!);
    }
  }

  // Git-internal write / bare-repo hook injection — blocks writes into a .git/
  // metadata dir (hooks/config/objects/refs/HEAD/index), core.hooksPath overrides,
  // and root-level HEAD/objects/refs plants that make git run attacker hooks.
  {
    const gitInternal = detectGitInternalWrite(command, platform, options?.cwd);
    if (gitInternal.blocked) {
      return fail(CHECK_IDS.GIT_INTERNAL_WRITE, gitInternal.reason!);
    }
  }

  // PowerShell encoded / download-and-execute — blocks -EncodedCommand, web-request
  // download cradles piped to Invoke-Expression, base64 decode-to-iex, and LOLBAS
  // download primitives (certutil -urlcache, bitsadmin /transfer, Start-BitsTransfer).
  {
    const pwsh = detectPowerShellExecution(command);
    if (pwsh.blocked) {
      return fail(CHECK_IDS.POWERSHELL_EXECUTION, pwsh.reason!);
    }
  }

  // Persistence commands — blocks cron/at/systemd commands that can establish
  // persistence. Read-only operations (crontab -l, systemctl status) are allowed.
  {
    const persistence = detectPersistenceCommands(command);
    if (persistence.blocked) {
      return fail(CHECK_IDS.PERSISTENCE_COMMANDS, persistence.reason!);
    }
  }

  // Dangerous dd — blocks dd commands that read/write raw devices or access
  // credential/sensitive files via if=/of= operands. Safe usage allowed.
  {
    const ddCheck = detectDangerousDd(command);
    if (ddCheck.blocked) {
      return fail(CHECK_IDS.DANGEROUS_DD, ddCheck.reason!);
    }
  }

  // Container escape — blocks docker/podman run with flags that break
  // container isolation (--privileged, --pid=host, --net=host, host fs mount,
  // SYS_ADMIN/ALL capabilities, disabled security options).
  {
    const containerCheck = detectContainerEscape(command);
    if (containerCheck.blocked) {
      return fail(CHECK_IDS.CONTAINER_ESCAPE, containerCheck.reason!);
    }
  }

  // Base64-to-shell pipe — blocks commands that decode base64 (or download/
  // generate scripts) and pipe the result to a shell interpreter, bypassing
  // all textual security checks on the actual payload.
  {
    const b64Check = detectBase64ShellPipe(command);
    if (b64Check.blocked) {
      return fail(CHECK_IDS.BASE64_SHELL_PIPE, b64Check.reason!);
    }
  }

  // Privilege escalation — blocks setuid/setgid bits, setcap, chattr +i/+a,
  // chown root, and sudo usage.
  {
    const privEsc = detectPrivilegeEscalation(command);
    if (privEsc.blocked) {
      return fail(CHECK_IDS.PRIVILEGE_ESCALATION, privEsc.reason!);
    }
  }

  // Package manager hijacking — blocks pip/npm/gem commands that shadow
  // imports, hijack dependency resolution, or run arbitrary code via
  // lifecycle scripts or remote editable installs.
  {
    const pkgHijack = detectPackageManagerHijack(command);
    if (pkgHijack.blocked) {
      return fail(CHECK_IDS.PACKAGE_MANAGER_HIJACK, pkgHijack.reason!);
    }
  }

  // Archive-tool command execution — blocks tar/zip exec hooks (--to-command,
  // --checkpoint-action=exec, --unzip-command, -TT, …) that run arbitrary shell
  // commands as a side effect of (un)archiving (GTFOBins RCE primitives).
  {
    const archiveExec = detectArchiveToolExecution(command);
    if (archiveExec.blocked) {
      return fail(CHECK_IDS.ARCHIVE_TOOL_EXECUTION, archiveExec.reason!);
    }
  }

  // Network manipulation — blocks ip/ifconfig commands that reconfigure
  // interfaces, IP addresses, routing, or ARP tables. Read-only queries
  // (ip addr show, ifconfig with no set args) are allowed.
  {
    const netManip = detectNetworkManipulation(command);
    if (netManip.blocked) {
      return fail(CHECK_IDS.NETWORK_MANIPULATION, netManip.reason!);
    }
  }

  // Destructive tmux — blocks `tmux kill-server`/`kill-session`, which would
  // tear down the user's own tmux sessions (AMI shares the default socket).
  {
    const tmuxCheck = detectDestructiveTmux(command);
    if (tmuxCheck.blocked) {
      return fail(CHECK_IDS.DESTRUCTIVE_TMUX, tmuxCheck.reason!);
    }
  }

  // Data exfiltration — blocks curl/wget commands that post or upload
  // sensitive files (credentials, SSH keys, /etc/passwd, etc.) to remote
  // servers, plus bulk file-read-to-network pipes, recursive scp/rsync
  // to remote hosts, and netcat with local file redirect.
  {
    const dataExfil = detectDataExfiltration(command);
    if (dataExfil.blocked) {
      return fail(CHECK_IDS.DATA_EXFILTRATION, dataExfil.reason!);
    }
  }

  // Escape obfuscation — blocks echo -e / printf with hex (\xHH) or
  // octal (\NNN) escape sequences that reconstruct blocked command names,
  // and escape-encoded output piped to shell interpreters.
  {
    const escapeCheck = detectEscapeObfuscation(command);
    if (escapeCheck.blocked) {
      return fail(CHECK_IDS.ESCAPE_OBFUSCATION, escapeCheck.reason!);
    }
  }

  // Alias / function redefinition — blocks alias or function definitions
  // that shadow known dangerous commands with different implementations.
  {
    const aliasCheck = detectAliasRedefinition(command);
    if (aliasCheck.blocked) {
      return fail(CHECK_IDS.ALIAS_REDEFINITION, aliasCheck.reason!);
    }
  }

  // `file` command with -m/--magic-file or -f/--files-from — can read
  // arbitrary files outside the normal read-only classification.
  if (detectUnsafeFileCommand(command)) {
    return fail(CHECK_IDS.FILE_COMMAND_ARBITRARY_READ, '`file` with -m/--magic-file or -f/--files-from can read arbitrary files');
  }

  // Shell startup file write — blocks writes to .bashrc, .zshrc, .profile,
  // etc. and ~/.config/git/ which grant code execution on new shells.
  {
    const startupCheck = detectShellStartupWrite(command);
    if (startupCheck.blocked) {
      return fail(CHECK_IDS.SHELL_STARTUP_WRITE, startupCheck.reason!);
    }
  }

  // Self-process kill — blocks pkill/killall/kill targeting the CLI process
  // itself (node, tsx, superinference, ami) or kill $$ / pkill -P $$.
  {
    const selfKill = detectSelfProcessKill(command);
    if (selfKill.blocked) {
      return fail(CHECK_IDS.SELF_PROCESS_KILL, selfKill.reason!);
    }
  }

  // Git worktree escape — in worktree-isolated sessions, blocks git commands
  // that redirect operations outside the worktree via GIT_DIR, -C, --git-dir,
  // or --work-tree flags/env vars.
  if (options?.worktreeIsolation) {
    const worktreeCheck = detectGitWorktreeEscape(command);
    if (worktreeCheck.blocked) {
      return fail(CHECK_IDS.GIT_WORKTREE_ESCAPE, worktreeCheck.reason!);
    }
  }

  // Source / dot-script / eval injection — blocks source/dot-script with
  // process substitution, eval with command substitution, remote URLs,
  // and all source/eval in detached mode (except venv activation).
  {
    const sourceCheck = detectSourceExecution(command, { detachedMode: detached });
    if (sourceCheck.blocked) {
      return fail(CHECK_IDS.SOURCE_EXECUTION, sourceCheck.reason!);
    }
  }

  // Eval-like / code-evaluating builtins — blocks guaranteed-execution builtins
  // (enable -f, hash -p, compgen -C/-F, coproc, readarray -C, fc -e/-s, bind -x)
  // that run attacker argv as code while bypassing command-name classification.
  {
    const evalLike = detectEvalLikeBuiltins(command);
    if (evalLike.blocked) {
      return fail(CHECK_IDS.EVAL_LIKE_BUILTIN, evalLike.reason!);
    }
  }

  // Arithmetic-conditional injection — a `[[ … -eq/… … ]]` arithmetic comparison
  // whose operand (directly, or via a same-line tainted variable) carries a
  // subscript / command substitution, which bash evaluates as code. Complements
  // the existing `$((…))` and `let` arithmetic-evaluator denials.
  {
    const arithCond = detectArithmeticConditionalInjection(command);
    if (arithCond.blocked) {
      return fail(CHECK_IDS.ARITHMETIC_CONDITIONAL_INJECTION, arithCond.reason!);
    }
  }

  result = validateDanglingOperator(command);
  if (!result.safe) return result;

  result = validateIncompleteCommand(command);
  if (!result.safe) return result;

  result = validateObfuscatedFlags(command);
  if (!result.safe) return result;

  result = validateUnicodeWhitespace(command);
  if (!result.safe) return result;

  // Detached mode (opt-in relaxation only): skip newline validation — multi-line
  // commands (heredocs, compound build scripts) are model-generated, not
  // adversarial injection. Without the explicit opt-in, detached runs this check
  // exactly like interactive mode.
  if (!relaxDetached) {
    result = validateNewlines(command);
    if (!result.safe) return result;
  }

  const extracted = extractQuotedContent(command);
  const fullyUnquoted = stripSafeRedirections(extracted.fullyUnquoted);

  // New critical validators on extracted content
  result = validateCommandSubstitution(command, extracted);
  if (!result.safe) return result;

  // /dev/tcp and /dev/udp are bash network redirects — always block, even in
  // detached mode, since they open arbitrary network connections.
  result = validateDevTcpUdpRedirects(command);
  if (!result.safe) return result;

  // Detached mode (opt-in relaxation only): skip redirect validation — file
  // output redirections (capturing test output, writing reports) are core to
  // SWE-bench workflows. Without the explicit opt-in, detached runs this check
  // exactly like interactive mode.
  // `allowStaticRedirects` (the autonomous modes) skips it too: there the permission layer judges each redirect target
  // (credential reads, system and config writes ask), and the check below still refuses a target that is not a
  // static path.
  if (!relaxDetached && options?.allowStaticRedirects !== true) {
    result = validateRedirections(command, extracted);
    if (!result.safe) return result;
  }

  // Runs in EVERY mode (incl. opt-in relaxed-detached, where the coarse
  // all-redirects block above is skipped): a redirect target that is NOT a
  // simple static path — `> $VAR`, `> ~/.ssh/x`, `> *.conf`, `< $SECRET` — still
  // requires approval, since the shell resolves it to a path static validation
  // never saw. A plain `> report.txt` stays allowed so detached report/test-output
  // workflows are unaffected.
  result = validateDangerousRedirectTargets(command);
  if (!result.safe) return result;

  result = validateBackslashEscapedWhitespace(command, extracted);
  if (!result.safe) return result;

  result = validateBraceExpansion(fullyUnquoted, command);
  if (!result.safe) return result;

  result = validateDangerousVariables(fullyUnquoted);
  if (!result.safe) return result;

  // Fail-closed safe-wrapper flag parsing: refuse to auto-run a command whose
  // wrapper prefix (timeout/env/stdbuf/nice) uses flags/durations that would
  // hide the real argv[0] from the checks below (e.g. `env -S "curl|bash"`,
  // `timeout inf eval …`). Parity with the reference's checkSemantics.
  const wrapperEvasion = detectUnsafeWrapperFlags(command);
  if (wrapperEvasion.blocked) {
    return fail(CHECK_IDS.WRAPPER_FLAG_EVASION, wrapperEvasion.reason ?? 'Command uses a safe-wrapper flag that hides the wrapped command');
  }

  const unwrapped = stripSafeWrappers(command);
  result = validateZshDangerousCommands(unwrapped);
  if (!result.safe) return result;

  result = validateBackslashEscapedOperators(command);
  if (!result.safe) return result;

  result = validateSedDangerous(command);
  if (!result.safe) return result;

  result = validateASTCommands(command);
  if (!result.safe) return result;

  result = validateJqDangerous(command);
  if (!result.safe) return result;

  // Detached mode (opt-in relaxation only): skip the unquoted-expansion check in
  // find/grep/xargs. Without the explicit opt-in, detached runs this check exactly
  // like interactive mode.
  if (!relaxDetached) {
    result = validateShellMetacharsInCommands(command);
    if (!result.safe) return result;
  }

  result = validateCommentQuoteDesync(command);
  if (!result.safe) return result;

  result = validateQuotedNewline(command);
  if (!result.safe) return result;

  result = validateMidWordHash(command);
  if (!result.safe) return result;

  result = validateProcessSubstitution(command);
  if (!result.safe) return result;

  result = validateBacktickInjection(command);
  if (!result.safe) return result;

  return PASS;
}
