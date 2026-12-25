// Split from permissions.ts (move-only).
import * as path from 'path';
import { extractCommandPaths, commandTargetsCredentialPath, detectUnsafeHelpCommand, detectArchiveExtractionWithGit, detectSymlinkCreateCompound, detectCdSensitiveDesync, isReadOnlySedCommand, stripHeredocBodies } from './tools/bash-security';
import { isReadOnlyPowerShellCommand } from './tools/powershell-security';
import { analyzeCommandStructure } from './tools/bash-parser';
import type { BashClassification } from './permissions-permission-mode-aliases';
import { GIT_CLEAN_FORCE_RE, SYSTEM_DIRECTORIES, isGitReadOnlyCommandSafe, unwrapShellControlStructures } from './permissions-get-paths-for-permission-check';
import { MAX_SUBCOMMANDS_FOR_SECURITY_CHECK, commandHasCdWriteDesync, countDirectoryChanges, splitCompoundCommand, skipGlobalFlags } from './permissions-strip-output-redirections';
import { DESTRUCTIVE_SQL_PATTERNS, containsShellSubstitution, dockerReadOnlyFlagsSafe, hasUnbalancedQuotes, isJqDangerous, isScriptOneLinerSafe } from './permissions-contains-shell-substitution';
import { extractBaseCommands, allSegmentsKnown, BASH_COMMAND_SPECS } from './permissions-bash-decompose-prefix';
import { DESTRUCTIVE_COMMANDS, DOCKER_SAFE_SUBCOMMANDS, SAFE_COMMANDS, SAFE_COMMAND_FLAGS, SAFE_PREFIXES, UNSAFE_COMMANDS, GH_READ_ONLY_SUBCOMMANDS, isDotnetSafe, isXargsSafe, validateCommandFlags } from './permissions-safe-command-catalog';
import { ghArgsTargetForeignHost } from './permissions-get-paths-for-permission-check';

export function isGhInvocationReadOnly(tokens: string[]): boolean {
  if (tokens[0] !== 'gh') return true; // not a gh invocation — not our concern
  // Collect the leading non-flag words (the command group + subcommand). gh has no
  // value-taking GLOBAL flags before the command group, so a leading flag means an
  // unrecognized form (e.g. `gh --version`) that is not auto-approvable.
  const words: string[] = [];
  let idx = 1;
  for (; idx < tokens.length && words.length < 2; idx++) {
    const t = tokens[idx]!;
    if (t.startsWith('-')) break;
    words.push(t);
  }
  if (words.length < 2) return false; // bare `gh` / `gh <group>` without a subcommand
  const pair = `${words[0]} ${words[1]}`;
  if (!GH_READ_ONLY_SUBCOMMANDS.has(pair)) return false;
  return !ghArgsTargetForeignHost(tokens.slice(1 + words.length));
}

/**
 * Whole-command `gh` read-only guard for the bash classifier — the gh analogue of
 * {@link isGitReadOnlyCommandSafe}. Splits a (possibly compound) command into
 * segments and refuses if ANY `gh` invocation is not a read-only form
 * ({@link isGhInvocationReadOnly}). Non-gh segments are classified by the rest of
 * the classifier (destructive/unsafe guards run before this), so a compound that
 * pairs a safe `gh` read with a write is not whitewashed here.
 */
export function isGhReadOnlyCommandSafe(command: string): boolean {
  const unwrapped = unwrapShellControlStructures(command);
  const segments = unwrapped.split(/\s*(?:\|\||&&|[|;])\s*/).filter(s => s.trim());
  for (const seg of segments) {
    const tokens = seg.trim().split(/\s+/);
    let i = 0;
    while (i < tokens.length && /^[A-Za-z_]\w*=/.test(tokens[i]!)) i++;
    if (tokens[i] === 'gh') {
      if (!isGhInvocationReadOnly(tokens.slice(i))) return false;
    }
  }
  return true;
}

  export function bashToctouEscalation(command: string): string | null {
    const archive = detectArchiveExtractionWithGit(command);
    // Each detector sets a reason whenever it escalates.
    if (archive.escalate) return archive.reason as string;
    const symlink = detectSymlinkCreateCompound(command);
    if (symlink.escalate) return symlink.reason as string;
    const cdDesync = detectCdSensitiveDesync(command);
    if (cdDesync.escalate) return cdDesync.reason as string;
    return null;
  }


  export function classifyBashCommandCore(command: string): BashClassification {
    // Strip shell comment lines — they are no-ops in bash
    const stripped = command.split('\n').filter(l => !l.trim().startsWith('#')).join('\n');
    const trimmed = stripped.trim();
    if (!trimmed) return 'safe';

    // Fail-closed on an UNPARSEABLE command: if a quote is left open a real shell's
    // tokenizer would error, so the naive whitespace/regex splitting below would see
    // a different token stream than the shell actually runs — a parser differential
    // that could hide a dangerous command (e.g. `echo "ls` auto-allowed as a bare
    // `echo`). Classify it `'unsafe'` so it prompts rather than being proven safe.
    // Heredoc bodies are stripped first so a legitimate `'`/`"` inside a heredoc body
    // (not shell syntax) never trips the balance check. Mirrors the reference's
    // tryParseShellCommand → require-permission-on-parse-failure gate.
    if (hasUnbalancedQuotes(stripHeredocBodies(trimmed))) return 'unsafe';

    // Unwrap shell control structures so classification sees the body
    // commands, not the loop/if keywords. The original trimmed is kept
    // for regex checks that need the full command syntax (like rm -rf).
    const unwrapped = unwrapShellControlStructures(trimmed);

    // Fail-closed on pathologically wide compound commands: above the cap we stop
    // analyzing (each segment would run the full validator set) and treat the
    // command as unsafe so it prompts rather than being proven safe (CC-643).
    if (splitCompoundCommand(trimmed).length > MAX_SUBCOMMANDS_FOR_SECURITY_CHECK) {
      return 'unsafe';
    }

    const bases = extractBaseCommands(trimmed);

    // Check destructive first (highest severity wins)
    for (const cmd of bases) {
      // `git clean` is flag-dependent: a `-n`/`--dry-run` preview only LISTS what
      // would be removed (read-only) and must NOT be escalated; only an actual
      // clean (`-f`/`--force`) deletes untracked files. Shares GIT_CLEAN_FORCE_RE
      // with the warning engine so both paths agree (parity: the reference excludes the
      // dry-run from the destructive boundary).
      if (cmd === 'git clean') {
        if (GIT_CLEAN_FORCE_RE.test(trimmed)) return 'destructive';
        continue;
      }
      if (DESTRUCTIVE_COMMANDS.has(cmd)) return 'destructive';
    }

    // Check destructive SQL patterns on the entire command string
    for (const pattern of DESTRUCTIVE_SQL_PATTERNS) {
      if (pattern.test(trimmed)) return 'destructive';
    }

    // Check if "rm" with -rf or -r flags
    if (/\brm\s+.*-[^\s]*r/i.test(trimmed) || /\brm\s+.*-[^\s]*f/i.test(trimmed)) {
      return 'destructive';
    }

    // PowerShell destructive cmdlets (AMI runs PowerShell on Windows). Power-control
    // / disk-format variants are blocked unconditionally by HARDLINE above; these
    // are the recursive/forced deletions that need an explicit-approval prompt.
    if (/\bRemove-Item\b[^\n]*-(Recurse|Force)\b/i.test(trimmed)) return 'destructive';
    if (/\bClear-Content\b/i.test(trimmed)) return 'destructive';

    // Destructive git operations — discard local changes irreversibly
    if (/\bgit\s+(checkout|restore)\s+.*--\s*\./.test(trimmed)) return 'destructive';
    if (/\bgit\s+restore\s+\./.test(trimmed)) return 'destructive';
    if (/\bgit\s+stash\s+drop\b/.test(trimmed)) return 'destructive';
    if (/\bgit\s+stash\s+clear\b/.test(trimmed)) return 'destructive';
    if (/\bgit\s+reset\s+--merge\b/.test(trimmed)) return 'destructive';
    if (/\bgit\s+reset\s+--keep\b/.test(trimmed)) return 'destructive';
    // A force push can overwrite remote history on ANY branch (not only protected
    // ones), so it is a distinct destructive boundary above a normal `git push`
    // (the reference escalates --force/--force-with-lease/-f). A bare `git push` stays
    // merely 'unsafe' below via UNSAFE_COMMANDS.
    if (/\bgit\s+push\b[^\n]*?(?:--force\b|--force-with-lease\b|\s-[A-Za-z]*f\b)/.test(trimmed)) return 'destructive';
    // `git branch -D` / `--delete --force` force-deletes a branch even when it is
    // unmerged — irreversible local work loss. A plain `-d` refuses to drop an
    // unmerged branch and stays 'unsafe' (via the git read-only guard).
    if (/\bgit\s+branch\b[^\n]*(?:\s-[A-Za-z]*D\b|--delete\b[^\n]*--force\b|--force\b[^\n]*--delete\b)/.test(trimmed)) return 'destructive';
    // `kubectl delete` removes live cluster resources irreversibly. The `delete`
    // verb may follow global flags (`kubectl -n ns delete …`); a single bounded
    // character-class scan (no nested quantifier) stays within one segment and
    // requires `delete` to be its own whitespace-led token so a flag VALUE like
    // `-l app=delete` does not false-trigger.
    if (/\bkubectl\b[^;|&\n]*\sdelete\b/.test(trimmed)) return 'destructive';

    // Unsafe help/man/git-help/info forms execute arbitrary code: `man -P <cmd>`
    // (pager exec), `man -l`/`--html`/`--pager=`, `git help --web` (browser), and
    // `info --subnodes | …`. These must never be auto-approved even when man/help
    // sit in SAFE_COMMANDS or an allow rule — man and help are classified by their
    // literal command name, and `help` is often aliased to `man`. Wires the
    // bash-security detector into the classifier (the reference's man/help safeFlags).
    if (detectUnsafeHelpCommand(trimmed)) return 'unsafe';

    // A `cd`/`Set-Location` followed by a file-writing redirection resolves the
    // target against the NEW cwd at runtime — a path-desync the validator can't see.
    // Require manual approval (the reference's cd+write guard).
    if (commandHasCdWriteDesync(trimmed)) return 'unsafe';

    // More than one directory change in a single command defeats cwd-relative path
    // validation (the validator can't track which cwd each later statement runs in).
    // Require approval (the reference's multi-cd guard).
    if (countDirectoryChanges(trimmed) > 1) return 'unsafe';

    // xargs anywhere in the command (even behind a pipe like `ls | xargs …`) must
    // target a read-only command. Validate it up-front so a safe leading command
    // can't short-circuit the classifier to 'safe' before the xargs target is
    // checked (parser-differential RCE: `ls | xargs -I echo ./evil.sh`).
    if (bases.includes('xargs') && !isXargsSafe(unwrapped)) return 'unsafe';

    // Flag-aware checks for commands that are safe/destructive depending on flags
    if (/\bsed\s+.*-[^\s]*i/.test(trimmed)) return 'unsafe'; // sed -i modifies files in place
    if (/\bfind\s+.*-delete\b/.test(trimmed)) return 'destructive';
    if (/\bfind\s+.*-(?:exec|ok)(dir)?\s+rm\b/.test(trimmed)) return 'destructive';
    if (/\bxargs\s+.*\brm\b/.test(trimmed)) return 'destructive';
    if (/\bxargs\s+.*\bmv\b/.test(trimmed)) return 'unsafe';
    if (/\bmake\s+(clean|install|distclean|uninstall)\b/.test(trimmed)) return 'unsafe';

    // Script one-liner safety: python3 -c, node -e, ruby -e, perl -e
    // Must come before UNSAFE_COMMANDS so safe one-liners aren't blocked
    const scriptMatch = trimmed.match(/^(python3?|node|ruby|perl)\s+(-[ce])\s+['"]?(.*?)['"]?\s*$/);
    if (scriptMatch) {
      const [, lang, , code] = scriptMatch;
      if (isScriptOneLinerSafe(lang!, code!)) return 'safe';
      return 'unsafe';
    }

    // Check unsafe
    for (const cmd of bases) {
      if (UNSAFE_COMMANDS.has(cmd)) return 'unsafe';
    }

    // Docker: only read-only subcommands are safe. Reject ANY `$`-substitution
    // first — the validator sees the literal `$VAR`/`$(cmd)` text but the shell
    // expands it at runtime, a parser differential that can smuggle a non-read
    // subcommand or secret past this check (the reference's isDockerSafe `$` rejection).
    if (/\bdocker\s+/.test(trimmed)) {
      if (containsShellSubstitution(unwrapped)) return 'unsafe';
      // Skip leading global flags (and the values they consume, e.g. `-H <host>`,
      // `--context <ctx>`) to reach the REAL subcommand, so `docker -D ps` reads
      // `ps` instead of `-D`. Mirrors the reference's spec-driven flag-value skipping.
      const dockerTokens = trimmed.split(/\s+/).filter(Boolean);
      const dIdx = dockerTokens.indexOf('docker');
      const subIdx = dIdx >= 0 ? skipGlobalFlags(dockerTokens, dIdx + 1, BASH_COMMAND_SPECS['docker']) : -1;
      const dockerSub = subIdx >= 0 && subIdx < dockerTokens.length ? dockerTokens[subIdx] : undefined;
      if (dockerSub && DOCKER_SAFE_SUBCOMMANDS.has(dockerSub)) {
        // A safe subcommand is only auto-allowed when its FLAGS are also known-safe
        // (`docker logs`/`docker inspect` carry typed flags; an unrecognized flag
        // must prompt rather than be silently granted).
        if (!dockerReadOnlyFlagsSafe(dockerSub, dockerTokens.slice(subIdx + 1))) return 'unsafe';
        return 'safe';
      }
      return 'unsafe';
    }

    // Check safe prefixes (e.g., "git status", "npm test")
    for (const cmd of bases) {
      if (SAFE_PREFIXES.has(cmd)) {
        // A git read-only prefix can still smuggle a write (ref creation via
        // `git branch/tag <name>`, remote mutation, `--output` file write) or a
        // sandbox escape (`cd /attacker && git ...` runs planted .git/hooks).
        // Validate the full command before auto-allowing.
        if (cmd.startsWith('git ') && !isGitReadOnlyCommandSafe(unwrapped)) return 'unsafe';
        // A `gh` read-only prefix can still exfiltrate via a foreign HOST/OWNER/REPO
        // spec (`gh pr list --repo evil.host/owner/repo`) or smuggle a write in a
        // compound. Revalidate the full command before auto-allowing (gh analogue of
        // the git guard above). Mirrors the reference's ghIsDangerousCallback.
        if (cmd.startsWith('gh ') && !isGhReadOnlyCommandSafe(unwrapped)) return 'unsafe';
        // Reject `$`-substitution in ANY auto-allowed compound/external read
        // command (git, gh, npm, go, cargo, make, …) — the validator sees the
        // literal `$VAR`/`$(cmd)` text but the shell expands it at runtime, a
        // parser differential that can smuggle a non-read subcommand or leak a
        // secret via an error message past this check. Mirrors the reference's blanket
        // `$`-rejection on auto-allowed external commands (isGitSafe/isDockerSafe
        // and the PowerShell readOnlyValidation variable-expansion guard).
        if (containsShellSubstitution(unwrapped)) return 'unsafe';
        if (allSegmentsKnown(unwrapped)) return 'safe';
        break;
      }
    }

    // Check single-word safe commands with flag validation
    for (const cmd of bases) {
      if (SAFE_COMMANDS.has(cmd)) {
        const tokens = unwrapped.split(/\s+/);
        const cmdIdx = tokens.indexOf(cmd);
        const args = cmdIdx >= 0 ? tokens.slice(cmdIdx + 1) : [];

        if (!validateCommandFlags(cmd, args)) return 'unsafe';

        // `date`: a bare positional like `010203042024` SETS the system clock.
        // Only a format string (leading '+') is read-only — any other positional
        // (or -s/--set/-f) must prompt. Mirrors the reference's date dangerous-callback.
        if (cmd === 'date') {
          for (const a of args) {
            if (a.startsWith('-')) {
              if (/^(-s|--set|-f)$/.test(a)) return 'unsafe';
              continue;
            }
            const bare = a.replace(/^["']/, ''); // tolerate a quoted "+..." format
            if (!bare.startsWith('+')) return 'unsafe'; // clock-setting positional
          }
        }

        // jq/yq: additional dangerous-construct check
        if ((cmd === 'jq' || cmd === 'yq') && isJqDangerous(args)) return 'unsafe';

        // `hostname`: a bare positional SETS the system hostname (`hostname newname`).
        // Only flag-driven reads (`hostname -f`, `-i`, …) are safe. Mirrors the reference's
        // hostname positional-argument guard.
        if (cmd === 'hostname') {
          for (const a of args) {
            if (!a.startsWith('-')) return 'unsafe'; // a positional sets the hostname
          }
        }

        // `tput`: capability names are positionals. Only read-only capabilities are
        // safe; the dangerous ones (reset/init/clear/mc5/pfloc/… and the `-S` stdin
        // batch flag) alter terminal state or run arbitrary sequences. Strict: any
        // capability not on the allowlist prompts. Mirrors the reference's tput guard.
        if (cmd === 'tput') {
          const allowedCaps = SAFE_COMMAND_FLAGS['tput']!.allowed;
          for (const a of args) {
            if (a === '-S') return 'unsafe'; // batch-from-stdin: unbounded capabilities
            if (a.startsWith('-')) continue; // `-T<term>` etc. handled by flag validation
            if (!allowedCaps.has(a)) return 'unsafe'; // unlisted capability
          }
        }

        // `lsof`: `+` options write/augment state — notably `+m`/`+m<path>` emits a
        // mount-supplement file. Only `-` read flags are safe. Mirrors the reference's lsof
        // `+`-option rejection.
        if (cmd === 'lsof') {
          for (const a of args) {
            if (a.startsWith('+')) return 'unsafe';
          }
        }

        // xargs: must target a safe command
        if (cmd === 'xargs' && !isXargsSafe(unwrapped)) return 'unsafe';

        // `dotnet`: only its read-only top-level SDK queries (--version/--info/
        // --list-runtimes/--list-sdks) are auto-safe. A bare `dotnet` (help) or any
        // subcommand (build/run/test/…) must prompt. Mirrors the reference's isDotnetSafe.
        if (cmd === 'dotnet' && !isDotnetSafe(args)) return 'unsafe';

        // Block shell substitutions ($VAR, $(cmd)) but allow glob patterns
        if (containsShellSubstitution(unwrapped)) return 'unsafe';

        if (allSegmentsKnown(unwrapped)) return 'safe';
        break;
      }
    }

    // sed without an in-place write flag is read-only (prints to stdout). Uses a
    // per-segment, quote-aware tokenized check so a `-...i` flag belonging to a
    // different command in a compound, or a quoted `-i` inside the sed script, no
    // longer forces a misclassification (parity: the reference's tokenized isReadOnlySed).
    if (isReadOnlySedCommand(trimmed)) return 'safe';
    // find is read-only only without any command-running primary
    // (-delete, -exec, -execdir, -ok, -okdir).
    if (/\bfind\b/.test(trimmed) && !/(^|\s)-delete\b/.test(trimmed) && !/(^|\s)-exec(dir)?\b/.test(trimmed) && !/(^|\s)-ok(dir)?\b/.test(trimmed)) return 'safe';

    // Check if extracted paths target system directories
    const cmdPaths = extractCommandPaths(trimmed);
    for (const p of cmdPaths) {
      for (const sysDir of SYSTEM_DIRECTORIES) {
        const resolved = path.resolve(p);
        if (resolved === sysDir || resolved.startsWith(sysDir + path.sep)) {
          return 'destructive';
        }
      }
    }

    // PowerShell read-only cmdlets (Get-ChildItem, Get-Content, Select-String, …)
    // are the Windows equivalents of the POSIX SAFE_COMMANDS reads above. A
    // command composed solely of allowlisted read-only cmdlets with no dangerous
    // construct is auto-allowed, mirroring the reference's CMDLET_ALLOWLIST /
    // isReadOnlyCommand. Placed last so every destructive/unsafe guard above
    // (incl. the system-directory and credential-path nets) wins first.
    if (isReadOnlyPowerShellCommand(trimmed)) return 'safe';

    // Unknown commands default to unsafe
    return 'unsafe';
  }
export function classifyBashCommand(command: string): BashClassification {
  const result = classifyBashCommandCore(command);
  if (result === 'safe' && commandTargetsCredentialPath(command.trim())) return 'unsafe';
  if (result === 'safe') {
    const compound = analyzeCommandStructure(command).compoundStructure;
    if (compound.hasSubshell || compound.hasCommandGroup) return 'unsafe';
  }
  return result;
}
