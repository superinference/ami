// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { decodeHexEscapes, decodeOctalEscapes, extractStringArgs } from './bash-security-detect-source-execution';
import { stripInvisibleUnicode } from './bash-security-strip-invisible-unicode';
import { splitShellSegments } from './bash-security-strip-heredoc-bodies';
import { isCredentialPath } from './bash-security-get-glob-base-directory';
import { GIT_ALIAS_RCE_RE, GIT_EXEC_PATH_RE, GIT_RCE_CONFIG_KEY, GIT_RCE_ENV_RE, tokenizeSegmentArgs } from './bash-security-extract-input-redirection-paths';
import { GIT_PACK_EXEC_RE, PYTHON_VALUE_FLAGS_RE, SHELL_INTERPRETERS_RE } from './bash-security-detect-persistence-commands';
import { getPipeSegments } from './bash-parser';
import { SHELL_STARTUP_FILES } from './bash-security-detect-git-worktree-escape';
import { stripSafeWrappers } from './bash-security-safe-wrappers';
import { collectWriteTargets } from './bash-security-extract-command-paths';

const GIT_RCE_CONFIG_INLINE_RE = new RegExp(`\\bgit\\b[^;|&]*\\s-c\\s+${GIT_RCE_CONFIG_KEY}\\s*=`, 'i');
const GIT_RCE_CONFIG_KEY_RE = new RegExp(GIT_RCE_CONFIG_KEY, 'i');
// Attached-form `-c<key>=<cmd>` (no space between `-c` and the key) — git parses
// `-ccore.pager=sh` exactly like `-c core.pager=sh`, but the space-requiring
// GIT_RCE_CONFIG_INLINE_RE above misses it (a parser differential). Match the
// RCE-bearing key glued directly onto `-c`.
const GIT_RCE_CONFIG_ATTACHED_RE = new RegExp(`\\bgit\\b[^;|&]*\\s-c${GIT_RCE_CONFIG_KEY}\\s*=`, 'i');
// `--config-env=<key>=<ENVVAR>` sets a config key from an environment variable;
// pointing an RCE-bearing key at an env var git then executes is the env-indirect
// form of `-c <key>=<cmd>`.
const GIT_RCE_CONFIG_ENV_RE = new RegExp(`\\bgit\\b[^;|&]*\\s--config-env(?:=|\\s+)${GIT_RCE_CONFIG_KEY}=`, 'i');

/**
 * Block git-config mutations that set a key whose value git later runs as a shell
 * command (core.pager / core.sshCommand / core.editor / core.fsmonitor /
 * core.askpass / sequence.editor / diff.external / uploadpack.packObjectsHook),
 * both via `git config <key> <value>` writes and the inline `git -c <key>=<cmd>`
 * form. Read-only `git config --get/--list` invocations are allowed.
 */
export function detectGitConfigRce(command: string): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);
  if (!/\bgit\b/.test(stripped)) return { blocked: false };

  // Git RCE environment variables (GIT_SSH_COMMAND, GIT_EXTERNAL_DIFF, …) — the
  // value is executed by git as a shell command, bypassing the config matchers.
  if (GIT_RCE_ENV_RE.test(stripped)) {
    const m = stripped.match(GIT_RCE_ENV_RE);
    return { blocked: true, reason: `${m![0].replace(/\s*=$/, '')} env var sets a command git executes — code-execution vector` };
  }

  // Git alias whose value starts with `!` — run through the shell by git.
  if (/\bgit\s+config\b/.test(stripped) || /\bgit\b[^;|&]*\s-c\s+alias\./.test(stripped)) {
    if (GIT_ALIAS_RCE_RE.test(stripped)) {
      return { blocked: true, reason: 'git alias set to a shell command (value begins with `!`) — code-execution vector' };
    }
  }

  // `git --upload-pack=<cmd>` / `--receive-pack=<cmd>` — git runs the value as the
  // pack-transfer helper; for a local transport it executes on this host.
  if (GIT_PACK_EXEC_RE.test(stripped)) {
    return { blocked: true, reason: 'git --upload-pack/--receive-pack can execute an arbitrary command as the pack helper' };
  }

  // Inline `git -c core.pager=<cmd> …` — the value runs immediately. Both the
  // spaced (`-c core.pager=`) and attached (`-ccore.pager=`) forms are RCE.
  if (GIT_RCE_CONFIG_INLINE_RE.test(stripped) || GIT_RCE_CONFIG_ATTACHED_RE.test(stripped)) {
    return { blocked: true, reason: 'git -c <key>=<cmd> can set a config key whose value git executes as a shell command' };
  }

  // `git --config-env=core.pager=ENVVAR …` — sets an RCE-bearing config key from
  // an environment variable whose value git then executes.
  if (GIT_RCE_CONFIG_ENV_RE.test(stripped)) {
    return { blocked: true, reason: 'git --config-env=<key>=<env> can set a config key whose value git executes as a shell command' };
  }

  // `git --exec-path=<dir> …` — git loads its subcommand binaries from <dir>, so
  // an attacker-controlled path yields arbitrary code execution.
  if (GIT_EXEC_PATH_RE.test(stripped)) {
    return { blocked: true, reason: 'git --exec-path=<dir> makes git run its subcommand binaries from an arbitrary directory — code-execution vector' };
  }

  // `git config <key> <value>` writes.
  if (/\bgit\s+config\b/.test(stripped) && GIT_RCE_CONFIG_KEY_RE.test(stripped)) {
    // Read-only invocations never mutate config.
    if (/\s(?:--get|--get-all|--get-regexp|--get-urlmatch|--list|-l)\b/.test(stripped)) {
      return { blocked: false };
    }
    // --unset removes the setting (safe-ish) but still a config mutation we allow.
    if (/\s--unset(?:-all)?\b/.test(stripped)) {
      return { blocked: false };
    }
    const m = stripped.match(new RegExp(`${GIT_RCE_CONFIG_KEY}(\\s*=|\\s+\\S)`, 'i'));
    if (m) {
      return { blocked: true, reason: `git config sets ${m[0].replace(/\s*=.*$|\s+\S.*$/, '')} to an executable value — code-execution vector` };
    }
  }

  return { blocked: false };
}

// ---------------------------------------------------------------------------
// Dangerous dd detector — blocks dd commands that access raw devices or
// read sensitive/credential files via the if=/of= operands.
// ---------------------------------------------------------------------------
// Safe input sources: /dev/zero, /dev/null, /dev/urandom, /dev/random
// Safe output targets: /dev/null
// Everything else under /dev/ is blocked (block devices, memory, etc.).
// Credential/sensitive paths (via isCredentialPath) are always blocked.

const DD_SAFE_INPUT_DEVICES = new Set([
  '/dev/zero',
  '/dev/null',
  '/dev/urandom',
  '/dev/random',
]);

const DD_SAFE_OUTPUT_DEVICES = new Set([
  '/dev/null',
]);

export function detectDangerousDd(command: string): { blocked: boolean; reason?: string } {
  if (!/\bdd\b/.test(command)) return { blocked: false };

  // Extract if= and of= values (handle quoted and unquoted)
  const ifMatch = command.match(/\bif=(?:"([^"]+)"|'([^']+)'|(\S+))/);
  const ofMatch = command.match(/\bof=(?:"([^"]+)"|'([^']+)'|(\S+))/);

  const inputFile = ifMatch ? (ifMatch[1] ?? ifMatch[2] ?? ifMatch[3]) : null;
  const outputFile = ofMatch ? (ofMatch[1] ?? ofMatch[2] ?? ofMatch[3]) : null;

  // Check input file (if= operand)
  if (inputFile) {
    // Block dangerous device reads — any /dev/ path not in the safe set
    if (inputFile.startsWith('/dev/') && !DD_SAFE_INPUT_DEVICES.has(inputFile)) {
      return { blocked: true, reason: `dd reads from device ${inputFile} — could access raw disk or memory data` };
    }
    // Block reads from credential/sensitive paths
    if (isCredentialPath(inputFile)) {
      return { blocked: true, reason: `dd reads from sensitive path ${inputFile}` };
    }
  }

  // Check output file (of= operand)
  if (outputFile) {
    // Block dangerous device writes — any /dev/ path not in the safe set
    if (outputFile.startsWith('/dev/') && !DD_SAFE_OUTPUT_DEVICES.has(outputFile)) {
      return { blocked: true, reason: `dd writes to device ${outputFile} — could overwrite disk or corrupt data` };
    }
    // Block writes to credential/sensitive paths
    if (isCredentialPath(outputFile)) {
      return { blocked: true, reason: `dd writes to sensitive path ${outputFile}` };
    }
  }

  return { blocked: false };
}

/**
 * True when a pipeline segment runs a Python MODULE (`python -m <module>`),
 * recognizing EVERY valid spelling of the module flag — not just the spaced
 * `-m <module>` token the previous textual check matched:
 *   - spaced:  `python -m http.server`
 *   - fused:   `python -mhttp.server`   (a valid Python short-flag cluster)
 *   - equals:  `python -m=evil` / `python --module=evil`
 *   - after other flags, incl. value-taking ones: `python -W ignore -mevil`
 * A module invocation emits attacker-chosen output (the module's stdout) which,
 * piped to a shell, is the same code-to-shell vector as `python -c`; the module
 * name is opaque to textual checks, so the `-m` module boundary — not merely the
 * spaced token — is what must be detected. Closes the fused
 * `python -mhttp.server | sh` / `python -W ignore -mevil | sh` bypass of the
 * prior `-m\b` regex. Tokenized with the shared quote-aware
 * {@link tokenizeSegmentArgs} after {@link stripSafeWrappers}, and scanning stops
 * at the first bare positional (the script file) since Python's `-m` only applies
 * before a script. Parity: the reference tags the `-m` argument as an executable
 * module (utils/bash/registry.ts / specs `isModule`).
 */
function pythonInvokesModule(segment: string): boolean {
  const toks = tokenizeSegmentArgs(stripSafeWrappers(segment.trim()).trim());
  if (toks.length === 0) return false;
  const base = toks[0].replace(/^.*\//, '');
  if (!/^python[23]?$/.test(base)) return false;
  for (let i = 1; i < toks.length; i++) {
    const t = toks[i];
    if (t === '--') break; // end of options: remaining tokens are module/script args
    if (t === '-m' || t === '--module') return i + 1 < toks.length; // spaced: needs a module name
    if (/^-m.+/.test(t) || /^--module=/.test(t)) return true; // fused -mMOD / -m=MOD / --module=MOD
    if (PYTHON_VALUE_FLAGS_RE.test(t)) { i++; continue; } // flag consumes the next token as its value
    if (!t.startsWith('-')) break; // the script/program file — Python's -m no longer applies
    // any other value-less option (-O/-B/-u/-E/-s/…): keep scanning for -m
  }
  return false;
}

export function detectBase64ShellPipe(command: string): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);

  // Split on REAL pipes via the quote-aware, `||`-respecting pipeline splitter
  // (shared getPipeSegments grammar) rather than a naive `split(/\s*\|\s*/)`.
  // The naive split (a) treated a logical-OR `base64 -d x || sh` as a pipe —
  // falsely flagging `sh` as a downstream interpreter — and (b) split on a `|`
  // sitting inside quotes (`echo "a|b" | sh`), both of which this fixes.
  const pipeSegments = getPipeSegments(stripped);

  for (let i = 0; i < pipeSegments.length - 1; i++) {
    const current = pipeSegments[i].trim();
    // Find the right-side segment that is a shell interpreter
    const next = pipeSegments[i + 1].trim();
    const nextCmd = next.split(/\s+/)[0] || '';

    if (!SHELL_INTERPRETERS_RE.test(nextCmd)) continue;

    // Check if the left segment is base64 decode
    if (/\bbase64\b/.test(current) && /(?:\s-d\b|\s--decode\b)/.test(current)) {
      return { blocked: true, reason: 'base64 decode output piped to shell interpreter — encoded command execution bypass' };
    }

    // Check if the left segment is curl (download-and-execute)
    if (/\bcurl\b/.test(current)) {
      return { blocked: true, reason: 'curl output piped to shell interpreter — download-and-execute attack vector' };
    }

    // Check if the left segment is wget (download-and-execute)
    if (/\bwget\b/.test(current)) {
      return { blocked: true, reason: 'wget output piped to shell interpreter — download-and-execute attack vector' };
    }

    // Check if the left segment is python/python3 -c (arbitrary script to shell)
    if (/\bpython[23]?\s+-c\b/.test(current)) {
      return { blocked: true, reason: 'python -c output piped to shell interpreter — arbitrary script-to-shell execution' };
    }

    // Check if the left segment runs a python module (`python -m <module>`) — in
    // any valid spelling (spaced / fused `-mMOD` / `-m=MOD` / after other flags).
    // See {@link pythonInvokesModule}.
    if (pythonInvokesModule(current)) {
      return { blocked: true, reason: 'python -m module output piped to shell interpreter — arbitrary module-to-shell execution' };
    }
  }

  return { blocked: false };
}

// ---------------------------------------------------------------------------
// Escape obfuscation detector — blocks echo -e / printf with hex (\xHH) or
// octal (\NNN) escapes that reconstruct blocked command names, bypassing
// text-based pattern matching.
// ---------------------------------------------------------------------------
// Blocked patterns:
//   echo -e '\x72\x6d' -> "rm"
//   echo -e "\x63\x75\x72\x6c" -> "curl"
//   printf '\162\155' -> "rm" (octal)
//   echo -e '\x72\x6d' | sh (piped to shell)
//   $'\x72\x6d' (ANSI-C hex — backup for existing check)
// Allowed:
//   echo -e '\n\t' (normal formatting escapes)
//   printf '%s\n' "hello" (normal printf)
//   echo -e '\x48\x65\x6c\x6c\x6f' -> "Hello" (not a blocked command)

const ESCAPE_BLOCKED_COMMANDS = new Set([
  'rm', 'curl', 'wget', 'nc', 'ncat', 'dd', 'mkfs', 'fdisk', 'mount', 'sudo', 'chmod', 'chown',
]);

/**
 * Check whether a decoded string contains any of the blocked command names
 * as whole words (\b boundary matching).
 */
function containsBlockedCommand(decoded: string): string | null {
  for (const cmd of ESCAPE_BLOCKED_COMMANDS) {
    // Use word boundary matching so "Hello" doesn't match "rm"
    const re = new RegExp(`\\b${cmd}\\b`);
    if (re.test(decoded)) return cmd;
  }
  return null;
}

export function detectEscapeObfuscation(command: string): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);

  // 1. echo -e with hex (\xHH) or octal (\NNN) escapes
  // Match: echo -e '...' or echo -e "..." (the -e flag enables escape interpretation)
  // Also match: echo -en, echo -ne, echo -eE, etc. (combined flags containing 'e')
  const echoEPattern = /\becho\s+-\S*e\S*\s+(.*)/;
  const echoMatch = echoEPattern.exec(stripped);
  if (echoMatch) {
    const argsPart = echoMatch[1];
    // Check for hex escapes
    if (/\\x[0-9A-Fa-f]{2}/.test(argsPart)) {
      const stringArgs = extractStringArgs(argsPart);
      for (const arg of stringArgs) {
        if (/\\x[0-9A-Fa-f]{2}/.test(arg)) {
          const decoded = decodeHexEscapes(arg);
          const cmd = containsBlockedCommand(decoded);
          if (cmd) {
            return { blocked: true, reason: `echo -e with hex escapes reconstructs blocked command '${cmd}'` };
          }
        }
      }
    }
    // Check for octal escapes (echo -e also interprets \NNN)
    if (/\\[0-7]{1,3}/.test(argsPart)) {
      const stringArgs = extractStringArgs(argsPart);
      for (const arg of stringArgs) {
        // Avoid matching normal escapes like \n (\116 is octal for 'N', but \n is not octal)
        if (/\\[0-7]{1,3}/.test(arg)) {
          const decoded = decodeOctalEscapes(arg);
          const cmd = containsBlockedCommand(decoded);
          if (cmd) {
            return { blocked: true, reason: `echo -e with octal escapes reconstructs blocked command '${cmd}'` };
          }
        }
      }
    }
  }

  // 2. printf with hex (\xHH) or octal (\NNN) escapes in the format string
  const printfPattern = /\bprintf\s+(.*)/;
  const printfMatch = printfPattern.exec(stripped);
  if (printfMatch) {
    const argsPart = printfMatch[1];
    const stringArgs = extractStringArgs(argsPart);
    for (const arg of stringArgs) {
      // Check hex escapes
      if (/\\x[0-9A-Fa-f]{2}/.test(arg)) {
        const decoded = decodeHexEscapes(arg);
        const cmd = containsBlockedCommand(decoded);
        if (cmd) {
          return { blocked: true, reason: `printf with hex escapes reconstructs blocked command '${cmd}'` };
        }
      }
      // Check octal escapes
      if (/\\[0-7]{1,3}/.test(arg)) {
        const decoded = decodeOctalEscapes(arg);
        const cmd = containsBlockedCommand(decoded);
        if (cmd) {
          return { blocked: true, reason: `printf with octal escapes reconstructs blocked command '${cmd}'` };
        }
      }
    }
  }

  // 3. $'\xHH' ANSI-C quote hex sequences — backup for existing ANSI-C check.
  // The existing validateObfuscatedFlags catches $'...' generically, but this
  // specifically decodes the hex payload and checks for blocked commands.
  const ansiCPattern = /\$'([^']*)'/g;
  let ansiMatch;
  while ((ansiMatch = ansiCPattern.exec(stripped)) !== null) {
    const inner = ansiMatch[1];
    if (/\\x[0-9A-Fa-f]{2}/.test(inner)) {
      const decoded = decodeHexEscapes(inner);
      const cmd = containsBlockedCommand(decoded);
      if (cmd) {
        return { blocked: true, reason: `ANSI-C quote with hex escapes reconstructs blocked command '${cmd}'` };
      }
    }
    if (/\\[0-7]{1,3}/.test(inner)) {
      const decoded = decodeOctalEscapes(inner);
      const cmd = containsBlockedCommand(decoded);
      if (cmd) {
        return { blocked: true, reason: `ANSI-C quote with octal escapes reconstructs blocked command '${cmd}'` };
      }
    }
  }

  // 4. echo -e or printf piped to shell interpreter (any escape content is suspicious)
  if (/\b(?:echo\s+-\S*e\S*|printf)\b[^|]*\|\s*(?:ba)?sh\b/.test(stripped)) {
    // Check if there are any hex or octal escapes in the pre-pipe segment
    const pipeIdx = stripped.indexOf('|');
    if (pipeIdx >= 0) {
      const prePipe = stripped.slice(0, pipeIdx);
      if (/\\x[0-9A-Fa-f]{2}|\\[0-7]{3}/.test(prePipe)) {
        return { blocked: true, reason: 'echo -e/printf with escape sequences piped to shell interpreter' };
      }
    }
  }

  return { blocked: false };
}

// ---------------------------------------------------------------------------
// Alias / function redefinition detector — blocks alias or function definitions
// that shadow known dangerous commands with potentially malicious replacements.
// ---------------------------------------------------------------------------
// Blocked:
//   alias rm='echo'        — shadows rm with a different command
//   alias curl=nc           — shadows curl with nc
//   function curl() { ... } — redefines curl as a shell function
//   curl() { ... }          — POSIX form of function redefinition
// Allowed:
//   alias ll='ls -la'       — non-dangerous command aliased
//   alias grep='grep --color=auto' — self-enhancement (same base command)

const DANGEROUS_ALIAS_TARGETS = new Set([
  'rm', 'curl', 'wget', 'nc', 'ncat', 'socat', 'dd', 'mkfs', 'chmod', 'chown',
  'sudo', 'ssh', 'scp', 'python', 'python3', 'node', 'bash', 'sh', 'git',
  'cat', 'cp', 'mv', 'ln', 'mount', 'umount', 'kill', 'pkill',
]);

export function detectAliasRedefinition(command: string): { blocked: boolean; reason?: string } {
  const stripped = stripInvisibleUnicode(command);

  // 1. alias name='...' or alias name="..." or alias name=value
  const aliasPattern = /\balias\s+(\w[\w-]*)=(?:'([^']*)'|"([^"]*)"|\S+)/g;
  let match;
  while ((match = aliasPattern.exec(stripped)) !== null) {
    const aliasName = match[1];
    const value = match[2] ?? match[3] ?? '';

    if (!DANGEROUS_ALIAS_TARGETS.has(aliasName)) continue;

    // Allow self-enhancement: alias grep='grep --color=auto'
    // The value starts with the same command name
    const firstWord = value.trim().split(/\s+/)[0] || '';
    if (firstWord === aliasName) continue;

    return {
      blocked: true,
      reason: `alias '${aliasName}' redefines a known command — potential command shadowing`,
    };
  }

  // 2. function name() { ... } — keyword form
  const funcKeywordPattern = /\bfunction\s+(\w[\w-]*)\s*\(\s*\)/g;
  while ((match = funcKeywordPattern.exec(stripped)) !== null) {
    const funcName = match[1];
    if (DANGEROUS_ALIAS_TARGETS.has(funcName)) {
      return {
        blocked: true,
        reason: `function '${funcName}()' redefines a known command — potential command shadowing`,
      };
    }
  }

  // 3. function name { ... } — bash keyword form without parens
  const funcBashPattern = /\bfunction\s+(\w[\w-]*)\s*\{/g;
  while ((match = funcBashPattern.exec(stripped)) !== null) {
    const funcName = match[1];
    if (DANGEROUS_ALIAS_TARGETS.has(funcName)) {
      return {
        blocked: true,
        reason: `function '${funcName}' redefines a known command — potential command shadowing`,
      };
    }
  }

  // 4. name() { ... } — POSIX form
  const bareFuncPattern = /(?:^|[\s;|&(])(\w[\w-]*)\s*\(\s*\)\s*\{/g;
  while ((match = bareFuncPattern.exec(stripped)) !== null) {
    const funcName = match[1];
    if (DANGEROUS_ALIAS_TARGETS.has(funcName)) {
      return {
        blocked: true,
        reason: `function '${funcName}()' redefines a known command — potential command shadowing`,
      };
    }
  }

  return { blocked: false };
}
