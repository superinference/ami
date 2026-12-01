// Split from permissions.ts (move-only).
import { SRUN_VALUE_FLAGS, WRAPPER_VALUE_FLAGS } from './tools/bash-security';
import { unwrapWrapperChain, collapseCompoundPrefixes } from './tools/command-prefix';
import { getCommandSpec as getArgCommandSpec, buildSpecPrefix, isScopedModulePrefix } from './tools/bash-command-specs';
import { valueFlagsForCommand } from './tools/command-spec-registry';
import { isPowerShellNeverSuggest } from './tools/powershell-security';
import { findMatchingParen, MAX_COMMAND_PARSE_DEPTH, unwrapShellControlStructures } from './permissions-get-paths-for-permission-check';
import { SAFE_COMMANDS, SAFE_PREFIXES } from './permissions-safe-command-catalog';
import {
  ENV_VAR_ASSIGN_RE,
  SUBCOMMAND_SHAPE_RE,
  skipGlobalFlags,
  splitCompoundCommand,
  stripOutputRedirections,
  type BashCommandSpec,
} from './permissions-strip-output-redirections';
import { SAFE_ENV_VARS } from './permissions-bash-rule-validation';
import { isHelpCommand } from './permissions-validate-permission-update';
import { SHELL_WRAPPERS } from './permissions-shell-wrappers';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/**
 * Shell wrappers that execute their arguments as commands.
 * If we see these, we must also classify the inner command.
 */

export function extractBaseCommands(command: string, depth = 0): string[] {
  const commands: string[] = [];

  // Bounded recursion: a pathologically deep wrapper/substitution chain must not
  // blow the stack or hang the permission check (DoS). Mirrors the reference's
  // recursionDepth>10 guard — stop descending past the cap.
  if (depth > MAX_COMMAND_PARSE_DEPTH) return commands;

  // 0. Unwrap shell control structures so for/while/if bodies are classified
  command = unwrapShellControlStructures(command);

  function extractDelimited(
    cmd: string,
    match: (c: string, idx: number, src: string) => { innerStart: number; end: number } | null,
  ): void {
    let i = 0;
    while (i < cmd.length) {
      const m = match(cmd[i], i, cmd);
      if (m) {
        commands.push(...extractBaseCommands(cmd.slice(m.innerStart, m.end), depth + 1));
        i = m.end + 1;
      } else {
        i++;
      }
    }
  }

  // 1. Extract commands from $(...) and `...` substitutions
  extractDelimited(command, (ch, i, src) => {
    if (ch === '$' && i + 1 < src.length && src[i + 1] === '(') {
      const end = findMatchingParen(src, i + 2);
      return end !== -1 ? { innerStart: i + 2, end } : null;
    }
    if (ch === '`') {
      const end = src.indexOf('`', i + 1);
      return end !== -1 ? { innerStart: i + 1, end } : null;
    }
    return null;
  });

  // 2. Extract commands from subshells (...)
  extractDelimited(command, (ch, i, src) => {
    if (ch === '(' && (i === 0 || src[i - 1] !== '$')) {
      const end = findMatchingParen(src, i + 1);
      return end !== -1 ? { innerStart: i + 1, end } : null;
    }
    return null;
  });

  // 3. Split on pipes, semicolons, newlines, && and ||
  const segments = command.split(/\s*(?:\|\||&&|[|;\n])\s*/);

  for (const segment of segments) {
    const trimmed = segment.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;

    const tokens = trimmed.split(/\s+/);
    let i = 0;

    // Skip environment variable assignments
    while (i < tokens.length && /^[A-Za-z_]\w*=/.test(tokens[i]!)) {
      i++;
    }

    if (i >= tokens.length) continue;

    let cmd = tokens[i]!;

    // Unwrap shell wrappers: env cmd, sudo cmd, bash -c "cmd"
    while (SHELL_WRAPPERS.has(cmd) && i + 1 < tokens.length) {
      const wrapper = cmd;
      commands.push(cmd);
      i++;
      // Skip flags (e.g., sudo -u root, bash -c). Windows shells use `/`-prefixed
      // single-letter switches (`cmd /c`, `cmd /k`, and inert ones like `/q`), so
      // treat an exact `/x` (optionally `/x:value`) token as a flag too — without
      // this the loop would stop at `/c` and mis-read it as the wrapped command.
      // A real path operand (`/usr/bin`) is >1 char after the slash and is left
      // untouched (the switch pattern is anchored to a single letter).
      while (i < tokens.length && (tokens[i]!.startsWith('-') || /^\/[a-zA-Z]$/.test(tokens[i]!))) {
        const flag = tokens[i]!;
        i++;
        // Command-payload flags take the rest of the tokens as a command string —
        // parse it: `-c` (bash/zsh/pwsh), `-Command` (powershell/pwsh), and the
        // cmd-style `/c` / `/k`.
        if ((flag === '-c' || /^-command$/i.test(flag) || /^\/[ck]$/i.test(flag)) && i < tokens.length) {
          const innerCmd = tokens.slice(i).join(' ').replace(/^["']|["']$/g, '');
          commands.push(...extractBaseCommands(innerCmd, depth + 1));
          i = tokens.length;
          break;
        }
        // `srun` has value-taking options that consume the NEXT token as a count
        // (`-n 4`, `--ntasks 4`, `-N 2`, `--nodes 2`). The generic flag skip above
        // only drops the `-flag` token itself, so without this the count operand
        // would be mis-read as the wrapped command. Mirrors the reference's srun spec
        // option model so `srun -n 4 rm -rf /` reaches the inner `rm`.
        if (wrapper === 'srun' && SRUN_VALUE_FLAGS.test(flag)
            && i < tokens.length && /^\d/.test(tokens[i]!)) {
          i++;
        }
        // Value-taking wrapper flags (`timeout -s KILL`, `timeout -k 3`, `stdbuf
        // -o L`, `nice -n 5`) consume the NEXT token as their operand. The generic
        // flag skip above drops only the `-flag` token, so without this the operand
        // (`KILL`/`L`/`5`) is mis-read as the wrapped command — e.g. `timeout -s
        // KILL 5 rm -rf /` would classify as `KILL` instead of reaching `rm`.
        // Shared WRAPPER_VALUE_FLAGS table keeps this operand knowledge in one place.
        const wrapperValueFlag = WRAPPER_VALUE_FLAGS[wrapper];
        if (wrapperValueFlag && wrapperValueFlag.test(flag) && i < tokens.length
            && !tokens[i]!.startsWith('-')) {
          i++;
        }
      }
      // Skip a leading duration/priority operand so the WRAPPED command is
      // reached: `timeout 30 ls` -> ls, `nice 10 ls` -> ls (mirrors
      // stripSafeWrappers in bash-security). Without this the base command is
      // mis-detected as the numeric token and classified unsafe (S7).
      if ((wrapper === 'timeout' || wrapper === 'stdbuf') && i < tokens.length && /^[\d.]/.test(tokens[i]!)) {
        i++;
      } else if (wrapper === 'nice' && i < tokens.length && /^\d+$/.test(tokens[i]!)) {
        i++;
      }
      // After unwrapping a shell wrapper (especially env), skip env var
      // assignments (e.g., env PATH=/usr/bin ls -> skip PATH=/usr/bin)
      while (i < tokens.length && /^[A-Za-z_]\w*=/.test(tokens[i]!)) {
        i++;
      }
      if (i < tokens.length) {
        cmd = tokens[i]!;
      }
    }

    if (i < tokens.length) {
      commands.push(cmd);
      if (i + 1 < tokens.length) {
        commands.push(cmd + ' ' + tokens[i + 1]!);
        if (i + 2 < tokens.length) {
          commands.push(cmd + ' ' + tokens[i + 1]! + ' ' + tokens[i + 2]!);
        }
      }
      // Spec-driven subcommand prefix: for a CLI with a known option schema, ALSO
      // emit the `command subcommand` form reached after skipping leading global
      // flags and the values they consume, so `git -C /repo status` yields the
      // `git status` base (not just `git -C /repo`) and matches SAFE_PREFIXES.
      // Added alongside the raw adjacent-token bases above — never replaces them —
      // so existing matches are preserved. Mirrors the reference's findFirstSubcommand
      // spec-driven flag-value skipping (utils/shell/specPrefix.ts).
      const spec = bashSpecFor(cmd);
      if (spec) {
        const sub = skipGlobalFlags(tokens, i + 1, spec);
        if (sub !== i + 1 && sub < tokens.length && !tokens[sub]!.startsWith('-')) {
          commands.push(cmd + ' ' + tokens[sub]!);
          if (sub + 1 < tokens.length && !tokens[sub + 1]!.startsWith('-')) {
            commands.push(cmd + ' ' + tokens[sub]! + ' ' + tokens[sub + 1]!);
          }
        }
      }
    }
  }

  // 4. Detect dangerous redirects to system paths
  if (/>\s*\/etc\/|>\s*\/usr\/|>\s*\/bin\//i.test(command)) {
    commands.push('redirect-to-system-path');
  }

  return commands;
}

export function allSegmentsKnown(command: string): boolean {
  const unwrapped = unwrapShellControlStructures(command);
  const segments = unwrapped.split(/\s*(?:\|\||&&|[|;])\s*/).filter(s => s.trim());
  if (segments.length <= 1) return true;
  for (const seg of segments) {
    const tokens = seg.trim().split(/\s+/);
    let i = 0;
    while (i < tokens.length && /^[A-Za-z_]\w*=/.test(tokens[i]!)) i++;
    if (i >= tokens.length) continue;
    const cmdTokens = tokens.slice(i);
    let found = false;
    for (let j = 1; j <= Math.min(cmdTokens.length, 3); j++) {
      const prefix = cmdTokens.slice(0, j).join(' ');
      if (SAFE_COMMANDS.has(prefix) || SAFE_PREFIXES.has(prefix)) { found = true; break; }
    }
    // Spec-driven retry: if the raw first-N tokens didn't match, skip leading
    // global flags (and their values) for a known-schema CLI and test the
    // flag-skipped `command subcommand` prefix, so `git -C /repo status` matches
    // `git status`. Mirrors the reference's spec-driven prefix extraction.
    if (!found && cmdTokens.length > 0) {
      const spec = bashSpecFor(cmdTokens[0]!);
      if (spec) {
        const sub = skipGlobalFlags(cmdTokens, 1, spec);
        for (let j = 2; j <= 3 && sub + (j - 2) < cmdTokens.length; j++) {
          const prefix = cmdTokens[0]! + ' ' + cmdTokens.slice(sub, sub + (j - 1)).join(' ');
          if (SAFE_PREFIXES.has(prefix)) { found = true; break; }
        }
      }
    }
    if (!found) return false;
  }
  return true;
}

/**
 * Bare single-word prefixes that must NEVER be offered as an "allow always"
 * scope: shells and arg-executing wrappers (a `bash:*` / `env:*` / `sudo:*` rule
 * auto-approves arbitrary code via `-c` or by wrapping any command) plus
 * cross-platform code interpreters (a `node:*` / `python:*` rule would
 * auto-allow arbitrary code execution). Mirrors the reference's BARE_SHELL_PREFIXES +
 * NEVER_SUGGEST / CROSS_PLATFORM_CODE_EXEC denylists.
 */
export const BARE_SHELL_PREFIXES = new Set([
  'sh', 'bash', 'zsh', 'fish', 'csh', 'tcsh', 'ksh', 'dash', 'cmd', 'powershell', 'pwsh',
  // Windows `.exe` shell variants — a cross-platform payload can name the
  // interpreter as `bash.exe` / `powershell.exe` / `cmd.exe`; these must be
  // denied as a grantable prefix exactly like their bare forms (the reference's
  // DANGEROUS_SHELL_PREFIXES lists cmd.exe/powershell.exe/pwsh.exe/bash.exe).
  'cmd.exe', 'powershell.exe', 'pwsh.exe', 'bash.exe', 'sh.exe', 'zsh.exe',
  'fish.exe', 'csh.exe', 'tcsh.exe', 'ksh.exe', 'dash.exe',
  // wrappers that exec their args as a command
  'env', 'xargs', 'nice', 'stdbuf', 'nohup', 'timeout', 'time',
  // privilege escalation
  'sudo', 'doas', 'pkexec',
  // cross-platform code-exec interpreters
  'node', 'deno', 'bun', 'python', 'python3', 'ruby', 'perl', 'php', 'osascript', 'iex',
]);

/**
 * True if `word` names a shell/interpreter/wrapper executable that must never be
 * treated as a permission-granting prefix — matched case-insensitively so
 * Windows-style `Bash.EXE` / `PowerShell.exe` are caught too. Mirrors the reference's
 * DANGEROUS_SHELL_PREFIXES guard (utils/shell/prefix.ts): accepting e.g. `bash`
 * (or a scoped `bash foo`) as a prefix would let any command through the shell
 * and defeat the permission system.
 */
export function isBareShellPrefix(word: string): boolean {
  return BARE_SHELL_PREFIXES.has(word.toLowerCase());
}

/**
 * Commands that take subcommands or depth-scoped flags: a bare single-word
 * `git:*` / `docker:*` rule would auto-allow dangerous subcommands forever
 * (`git push --force`, `docker run`). For these we refuse a bare-root suggestion
 * and require the two-word `command subcommand` form (or fall back to the exact
 * command). Mirrors the reference's DEPTH_RULES + "fig-spec declares subcommands"
 * bare-root guard (staticPrefix.ts L142-156).
 */
export const SUBCOMMAND_AWARE_ROOTS = new Set([
  'git', 'gh', 'docker', 'kubectl', 'az', 'aws', 'gcloud', 'npm', 'pnpm', 'yarn',
  'cargo', 'go', 'pip', 'pip3', 'brew', 'apt', 'apt-get', 'dnf', 'yum', 'pacman',
  'systemctl', 'terraform', 'helm', 'make',
]);

/**
 * Interpreters whose scoped prefix is driven by the structured per-argument spec
 * ({@link buildSpecPrefix}) rather than the generic subcommand-shape walk: a
 * module run (`python -m <module>`) folds the module into the prefix while an
 * inline-code run (`python -c`, `node -e`) stops at the interpreter. Every name
 * here is also a {@link BARE_SHELL_PREFIXES} entry (so the suggestion layer still
 * refuses a bare interpreter prefix); the ONLY form that survives is the scoped
 * module invocation (see {@link isScopedModulePrefix}). Mirrors the reference's
 * interpreter `-c`/`-m` special-casing in prefix extraction (specPrefix.ts).
 */
const INTERPRETER_SPEC_NAMES: ReadonlySet<string> = new Set([
  'python', 'python3', 'node', 'ruby', 'perl',
]);

export const BASH_COMMAND_SPECS: Record<string, BashCommandSpec> = {
  git: { valueFlags: new Set(['-C', '-c', '--git-dir', '--work-tree', '--exec-path', '--namespace']) },
  docker: { valueFlags: new Set(['-H', '--host', '--context', '--config', '-l', '--log-level']), depth: 3 },
  kubectl: {
    valueFlags: new Set(['-n', '--namespace', '--context', '--kubeconfig', '--cluster', '--user', '--server', '--as']),
    depth: 3,
  },
  helm: { valueFlags: new Set(['-n', '--namespace', '--kube-context', '--kubeconfig']), depth: 3 },
  aws: { valueFlags: new Set(['--region', '--profile', '--endpoint-url', '--output', '--cli-read-timeout']), depth: 4 },
  az: { valueFlags: new Set(['--subscription', '--output', '-o']), depth: 4 },
  gcloud: {
    valueFlags: new Set(['--project', '--account', '--configuration', '--format', '--verbosity']),
    depth: 4,
    // the reference's DEPTH_RULES compound keys: `gcloud compute`/`gcloud beta` nest
    // deeper (service → resource → verb) so a 4-word prefix stops short of the
    // real leaf; 6 reaches it.
    subcommandDepth: { compute: 6, beta: 6 },
  },
  // .NET CLI: a meaningful action lives at the 3rd word (`dotnet tool install`,
  // `dotnet nuget push`, `dotnet workload install`) — parity with the reference's
  // DEPTH_RULES[dotnet]=3. No global value-flags worth skipping before the verb.
  dotnet: { valueFlags: new Set(['-v', '--verbosity']), depth: 3 },
  npm: { valueFlags: new Set(['--prefix', '-w', '--workspace', '--registry']) },
  pnpm: { valueFlags: new Set(['--prefix', '-w', '--workspace', '--filter', '-C', '--dir']) },
  yarn: { valueFlags: new Set(['--cwd']) },
  cargo: { valueFlags: new Set(['-Z', '--color', '--config']) },
};

/**
 * Resolve the {@link BashCommandSpec} for a command: the hand-maintained
 * {@link BASH_COMMAND_SPECS} table first, then — for a command the table does not
 * cover — a spec derived from the extensible command-spec registry's built-in
 * value-flags ({@link valueFlagsForCommand}). This is the wiring that lets the
 * registry widen flag-value skipping (and thus SAFE_PREFIXES matching) to more
 * CLIs (e.g. `make -C dir test` → `make test`) without a second hardcoded table.
 */
function bashSpecFor(cmd: string): BashCommandSpec | undefined {
  const existing = BASH_COMMAND_SPECS[cmd];
  if (existing) return existing;
  const valueFlags = valueFlagsForCommand(cmd);
  return valueFlags ? { valueFlags } : undefined;
}

/**
 * Scoped subcommand prefix ("command subcommand", e.g. `git commit`, `npm run`,
 * `kubectl get pods`). Skips leading SAFE_ENV_VARS assignments (returns null on
 * an unsafe env var so matching falls back to the exact command), then — spec
 * driven — skips leading global flags AND the values they consume (`git -C /repo
 * status` → `git status`) before resolving the first real subcommand. Extends to
 * the command's spec `depth` (default 2) so deep CLIs like `docker`/`kubectl`/
 * `aws` yield a usefully-scoped prefix instead of a bare root. Returns null when
 * no subcommand-shaped token follows the command (a flag, path, number or
 * filename), so the caller falls back to the first-word / exact-command rule.
 * Mirrors the reference's getSimpleCommandPrefix + spec-driven flag-value skipping +
 * DEPTH_RULES.
 */
export function getSimpleCommandPrefix(command: string): string | null {
  const tokens = command.trim().split(/\s+/).filter(Boolean);
  if (tokens.length === 0) return null;
  let i = 0;
  while (i < tokens.length && ENV_VAR_ASSIGN_RE.test(tokens[i]!)) {
    if (!SAFE_ENV_VARS.has(tokens[i]!.split('=')[0]!)) return null;
    i++;
  }
  const cmd = tokens[i];
  if (!cmd) return null;
  // Interpreter module/inline-code prefix: `python -m <module>` folds the module
  // into a scoped prefix; `python -c <code>` / `node -e <code>` stop at the
  // interpreter (→ 1 word → null → no scoped rule). Driven by the structured
  // isModule/isCommand/isDangerous attributes on the command spec, not the generic
  // subcommand-shape walk below (a module name like `http.server` is not
  // subcommand-shaped). Mirrors the reference's buildPrefix (utils/shell/specPrefix.ts).
  if (INTERPRETER_SPEC_NAMES.has(cmd.toLowerCase())) {
    const aspec = getArgCommandSpec(cmd.toLowerCase());
    if (aspec) {
      const p = buildSpecPrefix(cmd, tokens.slice(i + 1), aspec);
      return p.split(' ').length >= 2 ? p : null;
    }
  }
  const spec = bashSpecFor(cmd);
  // Skip leading global flags (and any value they consume) to reach the subcommand.
  i = skipGlobalFlags(tokens, i + 1, spec);
  // Resolve the effective depth: a COMPOUND (`command firstSubcommand`) override
  // from the spec's `subcommandDepth` wins over the command's default `depth`, so
  // a deep subcommand tree (`gcloud compute …`) extends to its real leaf while a
  // shallow sibling keeps the default. Mirrors the reference's DEPTH_RULES compound-key
  // lookup (`${command} ${sub}` before the bare `${command}`).
  let depth = spec?.depth ?? 2;
  const firstSub = tokens[i];
  if (firstSub && spec?.subcommandDepth) {
    const override = spec.subcommandDepth[firstSub.toLowerCase()];
    if (override !== undefined) depth = override;
  }
  const parts = [cmd];
  // Collect subcommand-shaped words up to the spec depth; stop at the first flag
  // or non-subcommand-shaped token once collection has begun.
  while (parts.length < depth && i < tokens.length) {
    const tok = tokens[i]!;
    if (tok.startsWith('-') || !SUBCOMMAND_SHAPE_RE.test(tok)) break;
    parts.push(tok);
    i++;
  }
  if (parts.length < 2) return null;
  return parts.join(' ');
}

/**
 * First-word fallback prefix (e.g. `npm`, `cargo`). Skips safe env vars, rejects
 * paths/flags/numbers/filenames and anything in BARE_SHELL_PREFIXES. Mirrors
 * the reference's getFirstWordPrefix.
 */
export function getFirstWordPrefix(command: string): string | null {
  const tokens = command.trim().split(/\s+/).filter(Boolean);
  let i = 0;
  while (i < tokens.length && ENV_VAR_ASSIGN_RE.test(tokens[i]!)) {
    if (!SAFE_ENV_VARS.has(tokens[i]!.split('=')[0]!)) return null;
    i++;
  }
  const cmd = tokens[i];
  if (!cmd) return null;
  if (!SUBCOMMAND_SHAPE_RE.test(cmd)) return null;
  if (isBareShellPrefix(cmd)) return null;
  // Dangerous PowerShell cmdlets/aliases (download/exfil, code-exec, process
  // spawn, scriptblock-arg gate, …): a `invoke-webrequest*` / `foreach-object*`
  // wildcard would defeat the per-command security checks, so never suggest one.
  if (isPowerShellNeverSuggest(cmd)) return null;
  return cmd;
}

export function suggestAllowPrefix(command: string): string | null {
  const cleaned = stripOutputRedirections(command);
  // A simple `--help` command is read-only and safe: offer the FULL command as
  // the allow rule rather than a broad `cmd:*` prefix that would grant arbitrary
  // execution through the same interpreter. Mirrors the reference's isHelpCommand
  // bypass of prefix extraction (utils/bash/commands.ts).
  if (isHelpCommand(cleaned)) return cleaned.trim();
  // Wrapper-aware derivation: for a wrapped command (`nice -n5 git log`,
  // `sudo apt-get install foo`, `timeout 5 npm test`) the wrapper root is itself a
  // BARE_SHELL_PREFIX (`sudo`/`env`/`nice`/…) so the normal path below would refuse
  // to suggest anything. Instead derive the INNER command's prefix and re-compose
  // it with the (bounded, fail-closed) wrapper chain so the grant stays narrowly
  // scoped to the wrapped form. Mirrors the reference's handleWrapper composed prefix.
  const wrapped = unwrapWrapperChain(cleaned);
  if (wrapped) {
    const innerPrefix = suggestAllowPrefix(wrapped.inner);
    return innerPrefix ? [...wrapped.wrappers, innerPrefix].join(' ') : null;
  }
  const two = getSimpleCommandPrefix(cleaned);
  // Guard the two-word path too: `start-process notepad*` would match
  // `start-process notepad.exe & evil`, so a dangerous PowerShell spawner as
  // the ROOT word is never offered even with a scoped subcommand. Likewise a
  // shell/interpreter root (`bash foo`, `powershell.exe x`, `pwsh something`)
  // must never anchor a scoped prefix — it would auto-allow arbitrary execution
  // through the shell (the reference's DANGEROUS_SHELL_PREFIXES applied to extraction).
  if (two) {
    const root = two.split(' ')[0]!;
    // A scoped interpreter MODULE-exec form (`python -m http.server`) runs one
    // named module, not arbitrary code — a narrow, safe grant to offer even though
    // the interpreter root is itself a bare-shell prefix. Let it through the guard.
    if (isScopedModulePrefix(two)) return two;
    return isBareShellPrefix(root) || isPowerShellNeverSuggest(root) ? null : two;
  }
  const one = getFirstWordPrefix(cleaned);
  if (one && !SUBCOMMAND_AWARE_ROOTS.has(one)) return one;
  return null;
}

export function getCompoundCommandPrefixes(
  command: string,
  excludeSubcommand?: (subcommand: string) => boolean,
): string[] {
  const subcommands = splitCompoundCommand(command);
  if (subcommands.length <= 1) {
    const only = suggestAllowPrefix(command.trim());
    return only ? [only] : [];
  }
  const prefixes: string[] = [];
  for (const sub of subcommands) {
    const trimmed = sub.trim();
    if (!trimmed) continue;
    if (excludeSubcommand?.(trimmed)) continue;
    const prefix = suggestAllowPrefix(trimmed);
    if (prefix) prefixes.push(prefix);
  }
  if (prefixes.length === 0) return [];
  // Group by root word + collapse each group via case-insensitive word-aligned
  // LCP, dropping any group whose LCP degenerates to a bare subcommand-aware root
  // (`git fetch`+`git worktree add` → `git`, which would auto-allow `git push
  // --force` forever). This collapse is the single canonical compound-prefix
  // collapser in {@link collapseCompoundPrefixes} (tools/command-prefix.ts); the
  // grouping is CASE-INSENSITIVE so a PowerShell mixed-case chain (`Git add`+`git
  // commit`) still collapses to the one `git` group. Mirrors the reference's
  // getCompoundCommandPrefixesStatic (staticPrefix.ts L246-284).
  return collapseCompoundPrefixes(prefixes, root => SUBCOMMAND_AWARE_ROOTS.has(root));
}
