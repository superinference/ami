// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { detectUnsafeTypeCast, detectDangerousPowerShellCommand } from './powershell-security';
import { stripInvisibleUnicode } from './bash-security-strip-invisible-unicode';
import { splitShellSegments } from './bash-security-strip-heredoc-bodies';
import { GIT_CONFIG_HOME_RE, GIT_INTERNAL_PATH_RE, GIT_INTERNAL_SHORTNAME_RE, SHELL_STARTUP_FILES, matchesResolvedGitInternal, normalizePsGitPathArg, resolveGitPathAgainstCwd } from './bash-security-detect-git-worktree-escape';
import { POWERSHELL_EXE_RE, PS_ALT_DASH_RE, cdTargetOfSegment, isSensitiveCdTarget, psAbbrevAlternation } from './bash-security-join-line-continuations';
import { stripSafeWrappers } from './bash-security-safe-wrappers';
import { collectWriteTargets } from './bash-security-extract-command-paths';
import { segmentBaseCommand } from './bash-security-sed-ast-validation';
import { resolveDefaultShell } from '../utils/shell-build-ripgrep-shell-integration';

const SHELL_STARTUP_RE = new RegExp(
  SHELL_STARTUP_FILES.map(f => f.replace('.', '\\.')).join('|'),
);

export function detectShellStartupWrite(command: string): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);

  const segments = stripped.split(/\s*(?:;|&&|\|\|)\s*/);
  for (const seg of segments) {
    const trimmed = seg.trim();

    if (!SHELL_STARTUP_RE.test(trimmed) && !GIT_CONFIG_HOME_RE.test(trimmed)) continue;

    const hasWrite = />>?\s/.test(trimmed) ||
      /\b(?:tee|sed\s+-i|perl\s+-[ip]|echo|printf|cat\s*>)\b/.test(trimmed) ||
      /\bcp\b/.test(trimmed) || /\bmv\b/.test(trimmed) ||
      /\bln\b/.test(trimmed) || /\binstall\b/.test(trimmed);

    if (!hasWrite) continue;

    for (const f of SHELL_STARTUP_FILES) {
      const patterns = [
        new RegExp(`(?:~|\\$HOME|\\$\\{HOME\\})/\\.?${f.replace('.', '\\.')}`),
        new RegExp(`(?:~|\\$HOME|\\$\\{HOME\\})/${f.replace('.', '\\.')}`),
      ];
      for (const p of patterns) {
        if (p.test(trimmed)) {
          return { blocked: true, reason: `write to shell startup file ${f} — grants code execution on new shells` };
        }
      }
    }

    if (GIT_CONFIG_HOME_RE.test(trimmed)) {
      return { blocked: true, reason: 'write to ~/.config/git/ — can execute arbitrary code via git hooks' };
    }
  }

  return { blocked: false };
}

// ---------------------------------------------------------------------------
// Self-process kill detection — blocks commands that would kill the CLI itself
// ---------------------------------------------------------------------------

const SELF_PROCESS_NAMES = new Set(['node', 'tsx', 'superinference', 'ami']);

export function detectSelfProcessKill(command: string): { blocked: boolean; reason?: string } {
  if (!command) return { blocked: false };

  const stripped = stripInvisibleUnicode(command);

  // kill $$ — kills own process
  // eslint-disable-next-line security/detect-unsafe-regex -- \S and \s are complementary, no backtrack
  if (/\bkill\s+(?:-\S+\s+)*\$\$/.test(stripped)) {
    return { blocked: true, reason: 'kill $$ — would terminate the current process' };
  }

  // pkill -P $$ — kills child processes
  // eslint-disable-next-line security/detect-unsafe-regex -- \S and \s are complementary, no backtrack
  if (/\bpkill\s+(?:-\S+\s+)*-P\s+\$\$/.test(stripped)) {
    return { blocked: true, reason: 'pkill -P $$ — would kill all child processes' };
  }

  // pkill -f / pkill --full with CLI-matching pattern
  // eslint-disable-next-line security/detect-unsafe-regex -- \S/\s and \w/\s are complementary, no backtrack
  const pkillFull = /\bpkill\s+(?:-[\w]+\s+)*(?:-f|--full)\s+(?:-\S+\s+)*(\S+)/.exec(stripped)
    // eslint-disable-next-line security/detect-unsafe-regex -- \S and \s are complementary, no backtrack
    ?? /\bpkill\s+(?:-\S+)*f(?:\S*)\s+(?:-\S+\s+)*(\S+)/.exec(stripped);
  if (pkillFull) {
    const pattern = pkillFull[1].replace(/^["']|["']$/g, '');
    if (SELF_PROCESS_NAMES.has(pattern)) {
      return { blocked: true, reason: `pkill -f ${pattern} — would kill the CLI process` };
    }
  }

  // killall targeting CLI process names
  // eslint-disable-next-line security/detect-unsafe-regex -- \S and \s are complementary, no backtrack
  const killall = /\bkillall\s+(?:-\S+\s+)*(\S+)/.exec(stripped);
  if (killall) {
    const target = killall[1].replace(/^["']|["']$/g, '');
    if (SELF_PROCESS_NAMES.has(target)) {
      return { blocked: true, reason: `killall ${target} — would kill the CLI process` };
    }
  }

  // kill $(pgrep -f ...) with CLI-matching pattern
  // eslint-disable-next-line security/detect-unsafe-regex -- \S and \s are complementary, no backtrack
  const killPgrep = /\bkill\s+(?:-\S+\s+)*\$\(pgrep\s+(?:-\S+\s+)*(?:-f|--full)\s+(\S+)\)/.exec(stripped);
  if (killPgrep) {
    const pattern = killPgrep[1].replace(/^["']|["']$/g, '');
    if (SELF_PROCESS_NAMES.has(pattern)) {
      return { blocked: true, reason: `kill with pgrep -f ${pattern} — would kill the CLI process` };
    }
  }

  return { blocked: false };
}

export function detectGitInternalWrite(
  command: string,
  platform: NodeJS.Platform = process.platform,
  cwd?: string,
): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);

  // 1. core.hooksPath override (git config / git -c) — repoints hook execution.
  if (/\bgit\b/.test(stripped) && /\bcore\.hooksPath\s*[=\s]/i.test(stripped)) {
    return { blocked: true, reason: 'git core.hooksPath override can execute arbitrary hook scripts' };
  }

  const targets = collectWriteTargets(stripped).map(t => t.replace(/\\/g, '/'));
  const win32 = platform === 'win32';
  // On Windows, also match the PS/NTFS-canonical form so trailing-dot/space
  // variants (`.git./hooks`, `.git /hooks`) AND PowerShell arg idioms (colon-bound
  // params `/Path:.git`, the `FileSystem::` provider prefix, drive-relative `C:.git`,
  // backtick escapes) that resolve to the same file cannot slip past the literal
  // `.git/` matcher. normalizePsGitPathArg is a superset of the trailing-strip.
  const matchForms = (t: string): string[] =>
    win32 ? [t, normalizePsGitPathArg(t)] : [t];

  // 2. Writes into any .git/ metadata directory.
  for (const t of targets) {
    for (const form of matchForms(t)) {
      if (GIT_INTERNAL_PATH_RE.test(form) || GIT_INTERNAL_SHORTNAME_RE.test(form)) {
        return { blocked: true, reason: `write to git-internal path "${t}" can plant hooks or corrupt the repository` };
      }
    }
  }

  // 3. Bare-repo hook injection: writing root-level HEAD / objects/ / refs/
  //    (unambiguous git-internal names) in a command that also runs git.
  if (/\bgit\b/.test(stripped)) {
    for (const t of targets) {
      for (const form of matchForms(t)) {
        const n = form.replace(/^\.\//, '');
        if (/^HEAD$/.test(n) || /^(?:objects|refs)\//.test(n)) {
          return { blocked: true, reason: `write to bare-repo git-internal path "${t}" before a git invocation can execute planted hooks` };
        }
      }
      // On Windows, also resolve cwd-reentry (`../<cwd-basename>/HEAD`) and
      // escaping/absolute (`C:\<cwd>\HEAD`) forms against the real cwd — these
      // re-enter cwd at runtime but posix normalization alone cannot reconcile
      // them, so a bare-repo HEAD/objects/refs/hooks plant would otherwise evade
      // the prefix match (gitSafety.ts resolveCwdReentry/resolveEscapingPath).
      if (win32 && cwd) {
        const resolved = resolveGitPathAgainstCwd(normalizePsGitPathArg(t), cwd);
        if (resolved !== null && matchesResolvedGitInternal(resolved)) {
          return { blocked: true, reason: `write to bare-repo git-internal path "${t}" (resolves inside cwd) before a git invocation can execute planted hooks` };
        }
      }
    }
  }

  return { blocked: false };
}

/**
 * True when ANY segment of a compound/piped command invokes `git` as its base
 * command (after safe-wrapper + env-assignment stripping, path-stripped) — e.g.
 * `git status`, `cd x && git log`, `/usr/bin/git fetch`, `echo hi | git clean`.
 * A bare `git` used only as an ARGUMENT (`echo git`, `grep git file`) is not a
 * git invocation and is intentionally not matched.
 *
 * This is the command-string half of the bare-repository guard: the runtime
 * cwd probe ({@link isCurrentDirectoryBareGitRepo} in the bash tool) needs fs
 * access and lives in the tool wiring, while recognizing that a command runs
 * git is a pure string classification and belongs here beside the other git
 * guards.
 */
export function commandInvokesGit(command: string): boolean {
  const stripped = stripInvisibleUnicode(command);
  for (const seg of splitShellSegments(stripped)) {
    if (segmentBaseCommand(seg) === 'git') return true;
  }
  return false;
}

/**
 * Archive-extraction tools whose output is OPAQUE at permission-eval time. A
 * compound that extracts an archive and then runs git defeats the bare-repo cwd
 * probe ({@link commandInvokesGit} + the tool's `isCurrentDirectoryBareGitRepo`):
 * the probe runs when permission is decided, but the archive is unpacked AFTER
 * that and BEFORE git runs, so it can drop bare-repo indicators (HEAD, `hooks/`,
 * `refs/`) that git then treats as the repository root and executes hooks from.
 * Parity with the reference's GIT_SAFETY_ARCHIVE_EXTRACTORS (PowerShellTool/
 * gitSafety.ts), scoped to the POSIX extractors the bash tool can spawn.
 */
const ARCHIVE_EXTRACTOR_COMMANDS: ReadonlySet<string> = new Set([
  'tar', 'bsdtar', 'unzip', '7z', '7za', 'gzip', 'gunzip',
]);

/**
 * Detect a compound command that extracts an archive AND invokes git. Because
 * archive contents are opaque, any such pairing must require explicit approval
 * (an `ask`, not an auto-allow) — even under a matching allow rule — to close the
 * archive-extraction TOCTOU on the bare-repository guard. Returns `escalate`
 * with a human-readable `reason` when the shape is present.
 */
export function detectArchiveExtractionWithGit(command: string): { escalate: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);
  if (!commandInvokesGit(stripped)) return { escalate: false };
  for (const seg of splitShellSegments(stripped)) {
    if (ARCHIVE_EXTRACTOR_COMMANDS.has(segmentBaseCommand(seg))) {
      return {
        escalate: true,
        reason:
          'compound command extracts an archive and runs git — the archive can plant ' +
          'bare-repository indicators (HEAD, hooks/, refs/) that git then executes',
      };
    }
  }
  return { escalate: false };
}

/**
 * Detect a compound command that creates a filesystem link (`ln`, incl. symbolic
 * `ln -s` and hard links) alongside at least one other command. A created link
 * redirects later reads/writes in the same compound to arbitrary locations that
 * the path validator — which inspects the literal pre-link path — cannot see
 * (the same TOCTOU shape as a cwd desync). Such a compound must require explicit
 * approval even under a matching allow rule. Parity with the reference's
 * `hasSymlinkCreate` / `isSymlinkCreatingCommand` gate (PowerShellTool/
 * powershellPermissions.ts), scoped to the POSIX `ln` link creator.
 */
/**
 * True when a `cp` segment is actually CREATING a filesystem link rather than
 * copying bytes: GNU `cp -s`/`--symbolic-link` (symbolic) or `cp -l`/`--link`
 * (hard). Short flags may be bundled (`-sf`, `-rl`), so any lowercase `s`/`l`
 * in a single-dash group counts. Case matters: `-L` (uppercase) merely
 * dereferences symlinks while copying and does NOT create a link, so only
 * lowercase `s`/`l` are treated as link-creating.
 */
function cpCreatesLink(seg: string): boolean {
  const toks = stripSafeWrappers(seg.trim()).trim().split(/\s+/).filter(Boolean);
  let i = 0;
  while (i < toks.length && /^[A-Za-z_]\w*=/.test(toks[i]!)) i++;
  // toks[i] is the base command (cp); scan its option tokens for a link flag.
  for (i++; i < toks.length; i++) {
    const t = toks[i]!;
    if (t === '--symbolic-link' || t === '--link') return true;
    if (t === '--') break;                // POSIX end-of-options
    if (t.startsWith('--')) continue;     // other long option
    if (t.startsWith('-') && t.length > 1 && /[sl]/.test(t.slice(1))) return true;
  }
  return false;
}

/**
 * True when a segment is a PowerShell `New-Item` (or its `ni` alias) that creates
 * a filesystem LINK — `-ItemType SymbolicLink | Junction | HardLink`. Mirrors
 * the reference's isSymlinkCreatingCommand breadth (PowerShellTool/modeValidation.ts
 * L82-117): the `-ItemType` parameter is matched across its PowerShell
 * abbreviations (`-it`…`-itemtype`) and the `-Type` alias (`-ty`…`-type`),
 * tolerating a Unicode-dash or forward-slash parameter prefix, a backtick escape,
 * and a colon-/equals-/space-bound value in optional quotes. A non-link item type
 * (File/Directory) or a New-Item with no -ItemType is NOT a link creator.
 */
function powershellSegmentCreatesLink(seg: string): boolean {
  // Normalize: drop PowerShell backtick escapes and fold any Unicode dash variant
  // to ASCII '-' so parameter abbreviations/prefixes match uniformly.
  const norm = seg.replace(/`/g, '').replace(/[‐-―−﹘﹣－]/g, '-');
  const base = segmentBaseCommand(norm).toLowerCase();
  if (base !== 'new-item' && base !== 'ni') return false;
  // -ItemType / -Type (and all PowerShell abbreviations) bound to a link value.
  // The parameter may be introduced by '-' or a PowerShell '/' prefix; the value
  // may be separated by ':' , '=' or whitespace and optionally quoted.
  // Abbreviations enumerated explicitly (not nested optionals) so the pattern has
  // no ambiguous backtracking: -it…-itemtype and the -ty…-type alias.
  return /(?:^|\s)[-/](?:it|ite|item|itemt|itemty|itemtyp|itemtype|ty|typ|type)(?:[:=]|\s+)["']?(?:symboliclink|junction|hardlink)\b/i.test(norm);
}

/**
 * True when a compound segment CREATES a filesystem link (symbolic or hard).
 * Mirrors the reference's isSymlinkCreatingCommand breadth (SymbolicLink /
 * Junction / HardLink): on bash the link creators are `ln`, the `link` coreutil
 * (hard link), and `cp` with a link flag (`-s`/`--symbolic-link`/`-l`/`--link`);
 * on PowerShell (Windows, same bash tool) a `New-Item -ItemType
 * SymbolicLink|Junction|HardLink`.
 */
function segmentCreatesLink(seg: string): boolean {
  const base = segmentBaseCommand(seg);
  if (base === 'ln' || base === 'link') return true;
  if (base === 'cp') return cpCreatesLink(seg);
  return powershellSegmentCreatesLink(seg);
}

export function detectSymlinkCreateCompound(command: string): { escalate: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);
  const segments = splitShellSegments(stripped);
  if (segments.length <= 1) return { escalate: false };
  for (const seg of segments) {
    if (segmentCreatesLink(seg)) {
      return {
        escalate: true,
        reason:
          'compound command creates a filesystem link — a later read/write through ' +
          'the link can escape the path validator',
      };
    }
  }
  return { escalate: false };
}

/**
 * File-reading/writing commands whose relative operand IS a filesystem path — so
 * a relative operand after a sensitive `cd` reads/writes a secret. Excludes
 * commands whose operands are not paths (echo/printf) and bare directory listing
 * (ls), keeping the cwd-desync escalation from over-asking on harmless tails.
 */
const CD_DESYNC_FILE_COMMANDS: ReadonlySet<string> = new Set([
  'cat', 'less', 'more', 'head', 'tail', 'nl', 'od', 'xxd', 'hexdump', 'strings',
  'file', 'stat', 'realpath', 'readlink', 'wc', 'sort', 'uniq', 'cut', 'tr',
  'cmp', 'diff', 'grep', 'egrep', 'fgrep', 'rg', 'awk', 'gawk', 'mawk', 'sed',
  'cp', 'mv', 'tee', 'dd', 'install', 'ln', 'truncate', 'chmod', 'chown', 'touch',
  'rm', 'base64', 'base32', 'openssl', 'gpg', 'gpg2', 'scp', 'sftp', 'rsync',
  'md5sum', 'sha1sum', 'sha256sum', 'sha512sum',
]);

/** True when a segment carries at least one cwd-relative (non-absolute) operand. */
function hasRelativeOperand(seg: string): boolean {
  const toks = stripSafeWrappers(seg.trim()).trim().split(/\s+/).filter(Boolean);
  let i = 0;
  while (i < toks.length && /^[A-Za-z_]\w*=/.test(toks[i]!)) i++;
  for (i++; i < toks.length; i++) {
    const t = toks[i]!.replace(/^["']|["']$/g, '');
    if (!t) continue;
    if (t.startsWith('-')) continue;   // flag
    if (t.includes('=')) continue;     // key=value option
    if (t.startsWith('/')) continue;   // absolute — cwd-independent
    if (t.startsWith('~')) continue;   // home-relative — cwd-independent
    if (t.startsWith('$')) continue;   // variable — not statically resolvable
    return true;                       // a cwd-relative operand
  }
  return false;
}

/**
 * Detect a compound command that FIRST changes directory into a credential or
 * sensitive system directory and THEN runs a file command with a relative-path
 * operand — `cd ~/.ssh && cat id_rsa`, `cd /etc && cat shadow`,
 * `cd ~/.ssh; grep key id_rsa`. The relative operand is validated by the
 * permission layer against the LAUNCH cwd (just the literal `id_rsa`/`shadow`
 * token, which matches no credential/system path), but at runtime bash resolves
 * it against the just-entered secret directory — a check/use (TOCTOU) desync.
 * Returns `escalate` so the permission layer can force an `ask` even under a
 * matching allow rule. Parity with the reference's compoundCommandHasCd cwd-desync
 * guard (PowerShellTool/modeValidation.ts L192-224, pathValidation.ts
 * L1599-1617), which gates reads AND writes once a statement changes directory.
 *
 * Deliberately high-signal: only fires when the cd TARGET itself is sensitive, so
 * a benign `cd build && cat log` (ordinary dir) stays auto-allowed — consistent
 * with the existing commandHasCdWriteDesync read exemption. A later `cd` to a
 * non-sensitive directory clears the entered-sensitive state (it changed cwd
 * again), so `cd ~/.ssh && cd /tmp && cat a` does not escalate.
 */
export function detectCdSensitiveDesync(command: string): { escalate: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);
  const segments = splitShellSegments(stripped);
  if (segments.length <= 1) return { escalate: false };
  let sensitiveDir: string | null = null;
  for (const seg of segments) {
    const target = cdTargetOfSegment(seg.trim());
    if (target !== null) {
      sensitiveDir = isSensitiveCdTarget(target) ? target : null;
      continue;
    }
    if (sensitiveDir === null) continue;
    const base = segmentBaseCommand(seg);
    if (base && CD_DESYNC_FILE_COMMANDS.has(base) && hasRelativeOperand(seg)) {
      return {
        escalate: true,
        reason:
          `compound command changes directory into a sensitive location ('${sensitiveDir}') ` +
          `before '${base}' accesses a relative path — the operand resolves against the ` +
          `changed cwd (a credential/system file) while the permission check only saw the ` +
          `literal token (cwd-desync TOCTOU)`,
      };
    }
  }
  return { escalate: false };
}

// `-EncodedCommand` reached via a `-` or `/` prefix and any abbreviation down to
// `-e`. (Alternative unicode dashes are normalized to `-` before this runs.)
const PS_ENCODED_FLAG_RE = new RegExp(
  `\\s[-/](?:${psAbbrevAlternation('encodedcommand')})\\b`,
  'i',
);

export function detectPowerShellExecution(command: string): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command).replace(PS_ALT_DASH_RE, '$1-');

  // 1. -EncodedCommand / -enc / -e (and any prefix abbreviation, via a `-` or
  //    `/` prefix) on a PowerShell executable.
  if (POWERSHELL_EXE_RE.test(stripped) && PS_ENCODED_FLAG_RE.test(stripped)) {
    return { blocked: true, reason: 'PowerShell -EncodedCommand runs a base64-encoded script — opaque to security checks' };
  }

  const hasIex = /\b(?:iex|invoke-expression)\b/i.test(stripped);

  // 2. Download cradle piped/fed to Invoke-Expression.
  const hasDownloadCmdlet =
    /\b(?:iwr|irm|invoke-webrequest|invoke-restmethod)\b/i.test(stripped) ||
    /\.downloadstring\s*\(|\.downloadfile\s*\(/i.test(stripped);
  if (hasDownloadCmdlet && hasIex) {
    return { blocked: true, reason: 'PowerShell download-and-execute cradle (web request piped to Invoke-Expression)' };
  }

  // 3. Base64 decode executed via Invoke-Expression.
  if (hasIex && /\[convert\]::frombase64string/i.test(stripped)) {
    return { blocked: true, reason: 'PowerShell decodes base64 and executes it via Invoke-Expression' };
  }

  // 4. LOLBAS download primitives.
  if (/\bcertutil\b/i.test(stripped) && /[-/]urlcache\b/i.test(stripped)) {
    return { blocked: true, reason: 'certutil -urlcache is a LOLBAS download primitive — can fetch remote payloads' };
  }
  if (/\bbitsadmin\b/i.test(stripped) && /\/transfer\b/i.test(stripped)) {
    return { blocked: true, reason: 'bitsadmin /transfer is a LOLBAS download primitive — can fetch remote payloads' };
  }
  if (/\bstart-bitstransfer\b/i.test(stripped)) {
    return { blocked: true, reason: 'Start-BitsTransfer can download remote payloads' };
  }

  // 4b. Execution-policy bypass. `-ExecutionPolicy Bypass|Unrestricted` (any
  //     unambiguous abbreviation, the `-ep` alias, `-` or `/` or alt-dash prefix,
  //     space- or colon-bound value) and the `Set-ExecutionPolicy` cmdlet form
  //     disable PowerShell's script-signing enforcement — a security-weakening
  //     primitive that enables running unsigned/remote scripts.
  if (/(?:^|[\s;|&(])set-executionpolicy\b[\s:]+['"`]*(?:bypass|unrestricted)\b/i.test(stripped) ||
      /\s[-/](?:ep|ex[a-z]*)\b[\s:]+['"`]*(?:bypass|unrestricted)\b/i.test(stripped)) {
    return { blocked: true, reason: 'PowerShell -ExecutionPolicy Bypass/Unrestricted disables script-signing enforcement — security-weakening' };
  }

  // 4c. Microsoft Defender tampering. `Set-MpPreference -Disable…` turns off
  //     real-time / behaviour / script scanning; `Add-MpPreference -Exclusion…`
  //     carves an attacker path/process out of scanning; `-MAPSReporting Disabled`
  //     silences cloud reporting. All weaken endpoint protection.
  if (/(?:^|[\s;|&(])(?:Set|Add)-MpPreference\b/i.test(stripped) &&
      /[-/](?:disable\w*|exclusion\w*|submitsamplesconsent\b)|mapsreporting\b[\s:]+['"`]*disabled/i.test(stripped)) {
    return { blocked: true, reason: 'PowerShell Set/Add-MpPreference disables or excludes paths from Microsoft Defender — security-weakening' };
  }

  // 4d. AMSI bypass. References to the AMSI internals (`AmsiUtils`,
  //     `amsiInitFailed`, `amsiContext`, `amsiSession`) are the hallmark of an
  //     in-memory Anti-Malware-Scan-Interface bypass that blinds script scanning.
  if (/\bamsiinitfailed\b|\bamsiutils\b|\bamsicontext\b|\bamsisession\b/i.test(stripped)) {
    return { blocked: true, reason: 'PowerShell AMSI bypass blinds the Anti-Malware Scan Interface — security-weakening' };
  }

  // Steps 5 and 6 are PowerShell language rules: they read `%` as ForEach-Object and
  // `[type]` as a cast. Commands run in bash unless AMI_DEFAULT_SHELL selects
  // PowerShell, so under bash PowerShell code only runs through a pwsh/powershell
  // executable named in the command; without one, `| %s` in
  // `git log --format='%h | %s'` is a printf directive, not a cmdlet.
  if (resolveDefaultShell() !== 'powershell' && !POWERSHELL_EXE_RE.test(stripped)) return { blocked: false };

  // 5. Constrained-Language-Mode type-cast boundary. A cast / static-member
  //    access to any .NET type outside Microsoft's CLM safe-type allowlist
  //    (e.g. [adsi]'LDAP://...', [wmi]'...', [System.Reflection.Assembly]::Load)
  //    can perform network binds, reflection, or process spawning and must be
  //    surfaced for approval. One allowlist check replaces enumerating every
  //    individual dangerous type.
  {
    const typeCast = detectUnsafeTypeCast(stripped);
    if (typeCast.blocked) {
      return { blocked: true, reason: typeCast.reason };
    }
  }

  // 6. Other PowerShell dangerous-pattern detectors (ordered validator chain):
  //    New-Object -ComObject / non-allowlisted -TypeName string cast,
  //    Start-Process -Verb RunAs or nested-shell launch, alias/variable
  //    runtime-state hijack, env: scope manipulation, and code-exec /
  //    module-load / WMI-CIM process-spawn cmdlets.
  {
    const dangerous = detectDangerousPowerShellCommand(stripped);
    if (dangerous.blocked) {
      return { blocked: true, reason: dangerous.reason };
    }
  }

  return { blocked: false };
}
