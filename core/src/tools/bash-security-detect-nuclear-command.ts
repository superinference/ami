// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { normalizeCommand, deobfuscateEnvExpansion } from './command-normalize';
import { stripInvisibleUnicode } from './bash-security-strip-invisible-unicode';
import { DD_WIPE_RE, DISK_WIPE_RE, FORK_BOMB_RE, HOME_EXPANSIONS, IAC_DESTROY_RE, NUCLEAR_RM_MOUNT_PREFIXES, RM_RF_RE, WINDOWS_DRIVE_ROOT_RE, WINDOWS_SYSTEM_CHILD_RE, extractQuotedArg, extractRmTargets, isCredentialPath, stripCommandPrefix, stripQuotes } from './bash-security-get-glob-base-directory';
import type { NuclearCheckResult } from './bash-security-get-glob-base-directory';

// ---------------------------------------------------------------------------
// Nuclear command blocklist — un-bypassable, no flag/mode/env can disable
// ---------------------------------------------------------------------------
// These commands can brick a machine or cause unrecoverable mass data loss.
// Blocked unconditionally, even in --yolo mode.

const NUCLEAR_RM_TARGETS = new Set(['/', '/*', '/home', '/root', '/etc', '/usr', '/var', '/bin', '/sbin', '/lib', '/lib64', '/boot', '/opt', '/sys', '/proc', '/dev', '/Volumes', '/mnt', '/media', '/run/media']);

export function detectNuclearCommand(command: string): NuclearCheckResult {
  if (!command || !command.trim()) return { blocked: false };

  const stripped = stripInvisibleUnicode(command);
  // Collapse quote/expansion/backslash obfuscation (r""m, r$()m, r\m → rm)
  // BEFORE pattern matching, so the un-bypassable blocklist cannot be evaded by
  // splitting a destructive command word.
  const normalized = deobfuscateEnvExpansion(normalizeCommand(stripped));

  if (FORK_BOMB_RE.test(normalized)) {
    return { blocked: true, reason: 'fork bomb detected — would crash the system by spawning infinite processes' };
  }

  // Check each semicolon/&&/||-separated segment independently so that
  // "echo hi; rm -rf /" is caught even though the full string doesn't
  // start with rm.
  const segments = normalized.split(/\s*(?:;|&&|\|\|)\s*/);
  for (const segment of segments) {
    const result = checkSegment(segment);
    if (result.blocked) return result;
  }

  // Check inside `bash -c "..."` / `sh -c "..."` nested commands.
  const nestedResult = checkNestedShellCommands(normalized);
  if (nestedResult.blocked) return nestedResult;

  return { blocked: false };
}

/**
 * Extract and check commands nested inside `bash -c "..."` / `sh -c "..."` and
 * `$(...)` command substitutions. Without this, nuclear payloads inside quoted
 * string arguments or subshells bypass the segment-based check.
 */
function checkNestedShellCommands(command: string): NuclearCheckResult {
  const shellExecRe = /\b(?:ba)?sh\s+-c\s+/g;
  let match;
  while ((match = shellExecRe.exec(command)) !== null) {
    const afterFlag = command.slice(match.index + match[0].length);
    const inner = extractQuotedArg(afterFlag);
    if (!inner) continue;
    const innerSegments = inner.split(/\s*(?:;|&&|\|\|)\s*/);
    for (const seg of innerSegments) {
      const result = checkSegment(seg);
      if (result.blocked) {
        return { blocked: true, reason: `${result.reason} (inside bash -c)` };
      }
    }
  }

  // Check inside $(...) command substitutions
  const subshellRe = /\$\(([^)]+)\)/g;
  let subMatch;
  while ((subMatch = subshellRe.exec(command)) !== null) {
    const inner = subMatch[1];
    const innerSegments = inner.split(/\s*(?:;|&&|\|\|)\s*/);
    for (const seg of innerSegments) {
      const result = checkSegment(seg);
      if (result.blocked) {
        return { blocked: true, reason: `${result.reason} (inside subshell)` };
      }
    }
  }

  return { blocked: false };
}

function checkSegment(segment: string): NuclearCheckResult {
  const bare = stripCommandPrefix(segment);

  if (DD_WIPE_RE.test(bare)) {
    return { blocked: true, reason: 'dd targeting a block device — would wipe the disk' };
  }

  if (DISK_WIPE_RE.test(bare)) {
    return { blocked: true, reason: 'filesystem format/wipe command — would destroy the disk' };
  }

  if (IAC_DESTROY_RE.test(bare)) {
    return { blocked: true, reason: 'IaC destroy command — would tear down cloud infrastructure' };
  }

  if (RM_RF_RE.test(bare)) {
    const targets = extractRmTargets(bare);
    for (const target of targets) {
      const unquoted = stripQuotes(target);
      // Strip a trailing `/*` or `\*` wildcard FIRST so `rm -rf /home/*`,
      // `rm -rf /*`, and `rm -rf C:\*` collapse to their protected root, then
      // strip trailing separators.
      const dewildcard = unquoted.replace(/[\\/]*\*+$/, '');
      const clean = dewildcard.replace(/[/\\]+$/, '') || '/';

      // Windows drive-root / system-child coverage (cross-platform payloads).
      if (WINDOWS_DRIVE_ROOT_RE.test(clean) || WINDOWS_SYSTEM_CHILD_RE.test(clean)) {
        return {
          blocked: true,
          reason: `rm -rf targeting Windows system path ${clean} — would destroy the system`,
          suggestion: 'Use a specific path instead: rm -rf ./specific-directory',
        };
      }

      // Check the dangerous-target set against BOTH the raw text and the
      // canonicalized (`..`/`.`-resolved) path, so `rm -rf /etc/..` (→ `/`) or
      // `rm -rf /usr/local/../..` (→ `/`) cannot evade the literal set via
      // path canonicalization (parity: the reference checks raw + resolved).
      const candidates = new Set<string>([clean]);
      if (clean.startsWith('/')) {
        const resolved = (require('path').posix.normalize(clean) as string).replace(/\/+$/, '') || '/';
        candidates.add(resolved);
      }
      for (const cand of candidates) {
        if (NUCLEAR_RM_TARGETS.has(cand)) {
          return {
            blocked: true,
            reason: `rm -rf targeting ${cand} — would destroy the filesystem`,
            suggestion: 'Use a specific path instead: rm -rf ./specific-directory',
          };
        }
      }
      for (const cand of candidates) {
        for (const prefix of NUCLEAR_RM_MOUNT_PREFIXES) {
          if (cand.startsWith(prefix)) {
            return {
              blocked: true,
              reason: `rm -rf targeting ${cand} — would destroy a mounted volume`,
              suggestion: `Target specific files within the volume instead of the mount root: rm specific-files-within ${cand}/...`,
            };
          }
        }
      }
      if (HOME_EXPANSIONS.test(unquoted)) {
        return {
          blocked: true,
          reason: 'rm -rf targeting home directory — would destroy all user data',
          suggestion: 'Use a specific subdirectory instead: rm -rf ~/specific-directory',
        };
      }
    }
  }

  return { blocked: false };
}
