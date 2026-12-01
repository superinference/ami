// Split from permissions.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { validateTypedCommandFlags } from './permissions-contains-shell-substitution';
import { GIT_CLEAN_FORCE_RE } from './permissions-get-paths-for-permission-check';
import type { DestructivePattern } from './permissions-get-paths-for-permission-check';
import {
  BASE64_ARG_TYPES,
  CHECKSUM_ARG_TYPES,
  FD_ARG_TYPES,
  FLAG_PATTERN,
  GREP_ARG_TYPES,
  PYRIGHT_ARG_TYPES,
} from './permissions-permission-verdict';
import type { SafeCommandFlagDef } from './permissions-permission-verdict';

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/**
 * Commands that are inherently read-only or side-effect-free.
 * These are auto-allowed in 'ask' mode.
 *
 * NOTE: `env` and `printenv` are intentionally excluded — they expose
 * sensitive environment variables (API keys, tokens, etc.).
 */
export const SAFE_COMMANDS = new Set([
  'ls', 'cat', 'head', 'tail', 'wc', 'grep', 'rg', 'echo', 'pwd',
  'which', 'whoami', 'date', 'uname', 'hostname',
  'cd', // directory change — no side effects on the filesystem
  'id', 'df', 'du', 'file', 'stat', 'readlink', 'basename', 'dirname',
  'sort', 'uniq', 'diff', 'tr', 'cut', 'less', 'more',
  'test', 'true', 'false', 'type', 'man', 'help',
  // JSON/YAML processors (flag-validated)
  'jq', 'yq',
  // Command builder (flag-validated, target-restricted)
  'xargs',
  // Network/process inspection (flag-validated)
  'netstat', 'lsof', 'pgrep', 'ss', 'ps',
  // Terminal capabilities (flag-validated)
  'tput',
  // File finders (flag-validated)
  'fd', 'fdfind',
  // Directory tree (flag-validated)
  'tree',
  // Computational / text read-only utilities (side-effect-free)
  'seq', 'expr', 'printf', 'comm', 'cmp', 'numfmt', 'getconf', 'tsort', 'pr', 'fmt',
  // Encoding / checksum read-only utilities (flag-validated). base64 only decodes/
  // encodes to stdout; the *sum commands only read files to compute/verify a hash.
  // Mirrors the reference's base64 / sha256sum / sha1sum / md5sum read-only configs.
  'base64', 'sha256sum', 'sha1sum', 'md5sum',
  // Read-only type checker (flag-validated, --watch blocked). Mirrors the reference's
  // PYRIGHT_READ_ONLY_COMMANDS. `dotnet` is handled specially below (only its
  // read-only top-level flags like --version/--info are auto-allowed).
  'pyright', 'dotnet',
]);

/**
 * `dotnet` top-level flags that are purely read-only SDK queries. Any other
 * invocation (build/run/test/…) must prompt. Mirrors the reference's
 * DOTNET_READ_ONLY_FLAGS / isDotnetSafe.
 */
const DOTNET_READ_ONLY_FLAGS = new Set([
  '--version', '--info', '--list-runtimes', '--list-sdks',
]);

/**
 * Whether a `dotnet` invocation is a read-only SDK query: it has at least one
 * argument AND every argument is a recognised read-only top-level flag. A bare
 * `dotnet` (prints help but is treated as non-read by the reference) and any subcommand
 * (build/run/…) return false. Mirrors the reference's isDotnetSafe.
 */
export function isDotnetSafe(args: string[]): boolean {
  if (args.length === 0) return false;
  return args.every(a => DOTNET_READ_ONLY_FLAGS.has(a.toLowerCase()));
}

export const SAFE_COMMAND_FLAGS: Record<string, SafeCommandFlagDef> = {
  // ── All-flags-safe read-only utilities (U003 allowAllFlags opt-in) ────────────
  // Each command's entire flag surface only reads/formats/inspects — no flag writes
  // or executes. An explicit entry is REQUIRED under the fail-closed default below;
  // allowAllFlags makes that entry accept any flag so inverting the default never
  // regresses these. Commands with a WRITE-capable flag surface (hostname below) get
  // a restrictive allowlist instead.
  ls: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  cat: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  head: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  tail: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  wc: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  echo: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  pwd: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  whoami: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  uname: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  cd: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  id: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  df: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  du: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  stat: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  readlink: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  basename: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  dirname: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  uniq: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  diff: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  tr: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  cut: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  less: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  more: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  test: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  true: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  false: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  type: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  seq: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  expr: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  printf: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  comm: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  cmp: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  numfmt: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  getconf: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  tsort: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  pr: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  fmt: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  // `dotnet`: accept its flag SHAPE here (so a read-only query is not rejected by the
  // fail-closed default); the real restriction to read-only SDK queries is enforced
  // by the isDotnetSafe positional/flag check in classifyBashCommand.
  dotnet: { allowed: new Set([]), blocked: new Set([]), allowAllFlags: true },
  // `hostname`: identification flags (-f/-i/-s/-d/…) are read-only, but `-b`/`--boot`
  // SET the hostname from boot config and `-F`/`--file` SET it from a file — writes
  // that must prompt. Strict allowlist (U003): any flag outside the read set (notably
  // the set flags) falls through to a prompt instead of the old fail-OPEN auto-allow.
  hostname: {
    allowed: new Set([
      '-a', '--alias', '-A', '--all-fqdns', '-d', '--domain',
      '-f', '--fqdn', '--long', '-i', '--ip-address', '-I', '--all-ip-addresses',
      '-s', '--short', '-y', '--yp', '--nis', '-h', '--help', '-V', '--version',
    ]),
    blocked: new Set(['-b', '--boot', '-F', '--file']),
    strict: true,
  },
  jq: {
    allowed: new Set(['-r', '-e', '-c', '-S', '-s', '--raw-output', '--exit-status', '--compact-output', '--sort-keys', '--arg', '--argjson', '--null-input', '-n']),
    blocked: new Set(['-f', '--from-file', '--rawfile', '--slurpfile', '-L', '--library-path']),
  },
  yq: {
    allowed: new Set(['-r', '-e', '-c', '-S', '-s', '--raw-output', '--exit-status', '--compact-output', '--sort-keys', '--arg', '--argjson', '--null-input', '-n']),
    blocked: new Set(['-f', '--from-file', '--rawfile', '--slurpfile', '-L', '--library-path']),
  },
  // `man`: a pager/renderer launcher. `-P <cmd>`/`--pager=<cmd>` runs an arbitrary
  // program as the pager and `-H[browser]`/`--html[=browser]` launches a browser —
  // both are arbitrary-command-execution vectors, so they can never be auto-safe.
  man: { allowed: new Set([]), blocked: new Set(['-P', '--pager', '-H', '--html']) },
  // `help` is frequently aliased to `man` (e.g. oh-my-zsh's common-aliases
  // plugin), whose `-P`/`-l`/`-H` flags run an arbitrary pager/browser or read a
  // local file. Restrict `help` to the bash-builtin help flags only (strict), so
  // an aliased `help -P <cmd>` cannot be auto-approved. Mirrors the reference's `help`
  // safeFlags allowlist (readOnlyValidation.ts L326-332).
  help: { allowed: new Set(['-d', '-m', '-s']), blocked: new Set([]), strict: true },
  // `file`: identification is read-only, but `-C`/`--compile` WRITES a compiled
  // magic database to disk and `-m`/`--magic-file` loads an attacker-controlled
  // magic file; neither is auto-safe (the reference's `file` safeFlags restriction).
  file: { allowed: new Set([]), blocked: new Set(['-C', '--compile', '-m', '--magic-file']) },
  xargs: { allowed: new Set(['-n', '-P', '-I', '-0', '-d', '-t', '-p', '-r', '-L', '--max-procs', '--null']), blocked: new Set(['-i', '-e']) },
  // `ps`: UNIX `-e` (select all) is read-only and SAFE. The dangerous form is the
  // BSD-style environment modifier `e` — a NON-dash letter-only token containing
  // `e` (`ps axe`, `ps auxe`) that prints every process's environment (secrets).
  // The old `blocked:['e']` both over-blocked UNIX `-e` (flag scan maps `-e`→'e')
  // AND missed the dash-less BSD token (never entered the flag branch). A
  // dangerousArgs callback flags only the BSD letter-only `e` token, mirroring
  // the reference's ps additionalCommandIsDangerousCallback (readOnlyValidation.ts L420-429).
  ps: {
    allowed: new Set(['-e', '-f', '-a', '-u', '-x', '--sort', '-o', '--no-headers', '-p']),
    blocked: new Set([]),
    dangerousArgs: (args) => args.some(a => !a.startsWith('-') && /^[a-zA-Z]*e[a-zA-Z]*$/.test(a)),
  },
  tree: { allowed: new Set(['-L', '-d', '-f', '-a', '--dirsfirst', '-I', '--prune', '-P', '--charset', '-i']), blocked: new Set(['-R']) },
  // `-l`/`--list-details` is excluded: fd internally execs `ls` as a subprocess
  // (same pathway as --exec-batch — a PATH-hijack / arbitrary-exec risk), so it is
  // blocked alongside the exec flags. Mirrors the reference's fd -l exclusion.
  fd: { allowed: new Set(['-t', '-e', '-E', '--type', '--extension', '--exclude', '-H', '--hidden', '-I', '--no-ignore', '-g', '-p', '--max-depth', '-d']), blocked: new Set(['-x', '--exec', '-X', '--exec-batch', '-l', '--list-details']), argTypes: FD_ARG_TYPES },
  fdfind: { allowed: new Set(['-t', '-e', '-E', '--type', '--extension', '--exclude', '-H', '--hidden', '-I', '--no-ignore', '-g', '-p', '--max-depth', '-d']), blocked: new Set(['-x', '--exec', '-X', '--exec-batch', '-l', '--list-details']), argTypes: FD_ARG_TYPES },
  // `find` does NOT honor POSIX `--` for its expression primaries — a `--` only
  // ends the list of starting-point paths, so `find . -- -delete` STILL deletes.
  // Keep scanning past `--` (respectsDoubleDash:false) so a write/exec primary
  // cannot be smuggled behind it. Mirrors the reference's per-command respectsDoubleDash.
  find: { allowed: new Set(['-name', '-type', '-maxdepth', '-mindepth', '-path', '-iname', '-size', '-newer', '-print']), blocked: new Set(['-delete', '-exec', '-execdir', '-ok', '-okdir']), respectsDoubleDash: false },
  date: { allowed: new Set(['-u', '--utc', '-d', '--date', '-R', '--rfc-email', '-I', '--iso-8601']), blocked: new Set(['-s', '--set']) },
  netstat: { allowed: new Set(['-t', '-u', '-l', '-n', '-p', '-a', '--tcp', '--udp', '--listening', '--numeric']), blocked: new Set([]) },
  lsof: { allowed: new Set(['-i', '-n', '-P', '-p']), blocked: new Set([]) },
  pgrep: { allowed: new Set(['-l', '-a', '-f', '-x']), blocked: new Set([]) },
  // ripgrep: read-only search. Block preprocessor/exec-adjacent flags that can
  // run an arbitrary command or escape the search sandbox (S7).
  rg: { allowed: new Set(['-i', '-n', '-N', '-w', '-l', '-c', '-v', '-e', '-F', '-o', '-A', '-B', '-C', '-g', '-t', '-T', '-S', '-s', '-U', '-m', '-r', '--json', '--count', '--files', '--files-with-matches', '--no-heading', '--color', '--max-count', '--glob', '--type', '--hidden', '--no-ignore', '--context', '--ignore-case', '--line-number', '--fixed-strings', '--word-regexp']), blocked: new Set(['--pre', '--pre-glob', '--hostname-bin', '--search-zip', '-z']) },
  // which: display/lookup only. Any flag outside this set falls through to a
  // prompt instead of auto-safe (S8).
  which: { allowed: new Set(['-a', '--all', '-s', '--read-alias', '--read-functions', '--skip-alias', '--skip-dot', '--skip-tilde', '-i', '--tty-only', '--version', '-v', '-V']), blocked: new Set([]), strict: true },
  tput: { allowed: new Set(['cols', 'lines', 'colors', 'setaf', 'sgr0']), blocked: new Set([]) },
  ss: { allowed: new Set(['-t', '-u', '-l', '-n', '-p', '-a']), blocked: new Set([]) },
  // sort is read-only EXCEPT `-o/--output FILE`, which writes the sorted result to
  // a file. Block the output flags; other sort flags stay safe (S: strict off).
  sort: { allowed: new Set([]), blocked: new Set(['-o', '--output']) },
  // base64: encode/decode to stdout only. Typed flags (numeric wrap, string input
  // file) + respectsDoubleDash:false because macOS base64 ignores POSIX `--`.
  base64: { allowed: new Set(Object.keys(BASE64_ARG_TYPES)), blocked: new Set([]), strict: true, argTypes: BASE64_ARG_TYPES, respectsDoubleDash: false },
  // Checksum commands: read files + compute/verify a hash. No flag writes.
  sha256sum: { allowed: new Set(Object.keys(CHECKSUM_ARG_TYPES)), blocked: new Set([]), strict: true, argTypes: CHECKSUM_ARG_TYPES },
  sha1sum: { allowed: new Set(Object.keys(CHECKSUM_ARG_TYPES)), blocked: new Set([]), strict: true, argTypes: CHECKSUM_ARG_TYPES },
  md5sum: { allowed: new Set(Object.keys(CHECKSUM_ARG_TYPES)), blocked: new Set([]), strict: true, argTypes: CHECKSUM_ARG_TYPES },
  // grep: read-only search. Strict typed allowlist so any flag outside the known
  // read-only set (e.g. an unrecognised/exec-adjacent flag) falls through to a
  // prompt instead of being silently auto-approved. Mirrors the reference's grep safeFlags.
  grep: { allowed: new Set(Object.keys(GREP_ARG_TYPES)), blocked: new Set([]), strict: true, argTypes: GREP_ARG_TYPES },
  // pyright: read-only type checker. Strict typed allowlist; `--watch`/`-w` is a
  // long-running process (blocked via dangerousArgs). pyright treats `--` as a
  // file path, so keep scanning past it (respectsDoubleDash:false).
  pyright: { allowed: new Set(Object.keys(PYRIGHT_ARG_TYPES)), blocked: new Set([]), strict: true, argTypes: PYRIGHT_ARG_TYPES, respectsDoubleDash: false, dangerousArgs: (args) => args.some(a => a === '--watch' || a === '-w') },
};

/** Safe target commands for xargs — only these can follow xargs. */
const XARGS_SAFE_TARGETS = new Set([
  // `printf`, like `echo`, only writes to stdout (no filesystem mutation), so an
  // `… | xargs printf` pipeline is read-only — parity with the reference's xargs target
  // allowlist (echo/printf/wc/grep/head/tail).
  'echo', 'printf', 'cat', 'ls', 'grep', 'wc', 'head', 'tail', 'basename', 'dirname',
]);

export function validateCommandFlags(cmd: string, args: string[]): boolean {
  const flagDef = SAFE_COMMAND_FLAGS[cmd];
  // U003 fail-closed default: a SAFE command with NO declared flag policy is
  // positional-only — any flag-shaped token falls through to a prompt instead of
  // being silently auto-approved. This inverts the old fail-OPEN (`return true`),
  // where a missing flag table waved every flag through, and mirrors the reference's
  // CommandConfig model (readOnlyValidation.ts L39-56) where a command with empty/
  // missing safeFlags rejects all flags unless it explicitly opts in via
  // `allowAllFlags`. Every current SAFE command declares a policy (an allow/block
  // table, argTypes, or allowAllFlags), so this guards future additions.
  if (!flagDef) return !args.some(a => FLAG_PATTERN.test(a));
  // Custom per-command danger predicate (e.g. ps's BSD `e` environment modifier,
  // a dash-less token the flag scan below never inspects). Runs first so it
  // catches shapes the generic allow/block scan structurally cannot.
  if (flagDef.dangerousArgs && flagDef.dangerousArgs(args)) return false;
  // Commands with a per-flag arg-type map get getopt-accurate token consumption
  // so each flag's VALUE is validated and not mis-read as a positional/target.
  if (flagDef.argTypes) return validateTypedCommandFlags(flagDef, args);
  for (const arg of args) {
    // POSIX `--` end-of-options: every token after it is a positional, not a flag,
    // so stop scanning (unless the command ignores `--`, e.g. find — gap U003).
    if (arg === '--' && flagDef.respectsDoubleDash !== false) break;
    if (arg.startsWith('-')) {
      const flag = arg.replace(/^--?/, '').split('=')[0];
      const dashedFlag = arg.split('=')[0];
      if (flagDef.blocked.has(arg) || flagDef.blocked.has(flag) || flagDef.blocked.has(dashedFlag)) return false;
      // allowAllFlags: the command's whole flag surface is read-only, so any flag
      // that survived the blocked check above is accepted (U003 explicit opt-in).
      if (flagDef.allowAllFlags) continue;
      // strict allowlist: any flag not explicitly allowed is treated as unsafe
      // (falls through to a prompt) rather than silently auto-safe.
      if (flagDef.strict && !flagDef.allowed.has(dashedFlag)) return false;
    }
  }
  return true;
}

/** xargs short flags that CONSUME an argument (their value is either inline —
 *  `-n1` — or the next token — `-I {}`). Getopt-accurate modeling of these is
 *  what prevents a validator-vs-xargs parser differential: a naive scanner that
 *  skips `-I` but then reads `-I`'s VALUE as the target command would validate the
 *  wrong word and wave an unsafe real target (`xargs -I echo rm` → RCE) through. */
const XARGS_ARG_TAKING = new Set(['I', 'i', 'd', 'E', 'e', 'L', 'l', 'n', 'P', 's', 'a']);

/**
 * Check whether xargs is being used with a safe (read-only) target command.
 *
 * Getopt-accurate: walks xargs' own options, correctly consuming each arg-taking
 * flag's value (inline like `-n1`, bundled like `-rI {}`, or the next token like
 * `-I {}`) and honoring a `--` end-of-options marker, so the REAL target command
 * is identified — not a flag's value. Mirrors the reference's xargs read-only
 * validation / bundled arg-taking-flag handling (readOnlyCommandValidation.ts).
 */
export function isXargsSafe(command: string): boolean {
  // Windows data-to-code bridge: `xargs` reads its target arguments from STDIN
  // (file contents / piped output), so a UNC path living INSIDE that data —
  // e.g. `cat list.txt | xargs cat` where list.txt holds `\\attacker\share\x` —
  // triggers an SMB/WebDAV fetch that {@link containsVulnerableUncPath} can never
  // see (the hostile path is in the stream, not the command string). Mirrors
  // the reference's getCommandAllowlist dropping `xargs` entirely on Windows
  // (tools/BashTool/readOnlyValidation.ts L1203-1209): never auto-allow an xargs
  // pipeline on win32 — it falls back to a prompt.
  if (process.platform === 'win32') return false;
  const m = command.match(/\bxargs\b(.*)$/s);
  if (!m) return false;
  const tokens = m[1]!.trim().split(/\s+/).filter(Boolean);
  let k = 0;
  while (k < tokens.length) {
    const t = tokens[k]!;
    if (t === '--') { k++; break; } // end of options — next token is the target
    if (t.startsWith('--')) { k++; continue; } // long opts (value is `=`-attached)
    if (t.startsWith('-')) {
      // Short-flag cluster: scan chars; an arg-taking flag consumes the rest of
      // the token as an inline value, or (if it is the last char) the NEXT token.
      const body = t.slice(1);
      let consumedNext = false;
      for (let c = 0; c < body.length; c++) {
        const ch = body[c]!;
        if (XARGS_ARG_TAKING.has(ch)) {
          if (c === body.length - 1) consumedNext = true; // value is the next token
          break; // rest of the cluster is this flag's inline value
        }
      }
      k += consumedNext ? 2 : 1;
      continue;
    }
    break; // first non-flag token is the target command
  }
  const target = tokens[k];
  if (!target) return false;
  return XARGS_SAFE_TARGETS.has(target);
}

/** Safe read-only docker subcommands. */
export const DOCKER_SAFE_SUBCOMMANDS = new Set([
  'ps', 'images', 'logs', 'inspect', 'stats', 'top', 'port', 'version', 'info',
]);

/** Compound safe prefixes: "command subcommand" pairs that are safe. */
/**
 * GitHub CLI (`gh`) read-only subcommand groups — the `<group> <subcommand>`
 * pairs (the `gh` prefix stripped) that only display/list data. These feed
 * {@link SAFE_PREFIXES} (as `gh <pair>`) so the bash classifier can auto-approve
 * them, and {@link isGhInvocationReadOnly} re-checks the exact pair plus the
 * HOST/OWNER/REPO exfil guard. Mirrors the reference's GH_READ_ONLY_COMMANDS
 * (utils/shell/readOnlyCommandValidation.ts). Write/browser subcommands
 * (`gh pr create`, `gh pr merge`, `gh api`, `… --web`) are deliberately absent so
 * they fall through to a prompt.
 */
export const GH_READ_ONLY_SUBCOMMANDS: ReadonlySet<string> = new Set([
  'pr view', 'pr list', 'pr diff', 'pr checks', 'pr status',
  'issue view', 'issue list', 'issue status',
  'repo view',
  'run list', 'run view',
  'auth status',
  'release list', 'release view',
  'workflow list', 'workflow view',
  'label list',
  'search repos', 'search issues', 'search prs', 'search commits', 'search code',
]);

export const SAFE_PREFIXES = new Set([
  'git status', 'git log', 'git diff', 'git branch', 'git show',
  'git remote', 'git tag', 'git stash list', 'git rev-parse',
  // `git ls-remote` lists refs on a remote — read-only, EXCEPT the --server-option
  // exfil vector gated in isGitInvocationReadOnly. Mirrors the reference's ls-remote config.
  'git ls-remote',
  'npm list', 'npm ls', 'npm view',
  'tsc', 'tsc --noEmit',
  'cargo build', 'cargo check', 'cargo test', 'cargo clippy',
  'go build', 'go test', 'go vet', 'go fmt',
  'make build', 'make test', 'make check', 'make lint',
  // GitHub CLI (`gh`) read-only subcommands — displays/lists only. Each is still
  // revalidated by {@link isGhReadOnlyCommandSafe} in the classifier before
  // auto-approval so the HOST/OWNER/REPO exfil guard ({@link ghArgsTargetForeignHost})
  // can veto a `--repo host/owner/repo` that would reach a foreign host. Mirrors
  // the reference's GH_READ_ONLY_COMMANDS catalog (readOnlyCommandValidation.ts).
  ...[...GH_READ_ONLY_SUBCOMMANDS].map(s => `gh ${s}`),
]);

/**
 * Commands that modify state and should prompt the user.
 */
export const UNSAFE_COMMANDS = new Set([
  'git push', 'git commit', 'git merge', 'git rebase', 'git cherry-pick',
  'npm install', 'npm ci', 'npm update', 'npm uninstall', 'npm publish',
  'pip install', 'pip uninstall',
  'docker-compose',
  'curl', 'wget',
  'ssh', 'scp', 'rsync',
  'chmod', 'chown', 'chgrp',
  'sudo', 'su', 'doas',
  'apt', 'apt-get', 'dnf', 'yum', 'pacman', 'brew',
  'mv', 'cp', 'ln', 'mkdir', 'touch',
  'node', 'python', 'python3', 'ruby', 'perl',
]);

/**
 * Commands that are destructive and always require explicit permission
 * with an extra warning.
 */
export const DESTRUCTIVE_COMMANDS = new Set([
  'rm', 'rmdir',
  'git reset --hard', 'git clean',
  'kill', 'pkill', 'killall',
  'format', 'mkfs',
  'dd',
  'truncate', 'shred',
  'redirect-to-system-path',
]);

/**
 * Env vars that are safe to pass through / strip before allow-rule matching. The
 * allowlist deliberately EXCLUDES PATH, LD_*, DYLD_*, PYTHONPATH, NODE_OPTIONS,
 * HOME, BASH_ENV and endpoint/daemon vars (DOCKER_HOST/KUBECONFIG) — those are an
 * escalation vector. Exported so the trust/safe-mode config scanner reuses the
 * SAME allowlist (one canonical source, no duplication).
 */

/**

/**
 * Ordered bash destructive-command signatures, MOST-SPECIFIC-FIRST so the first
 * match wins (a recursive+force `rm` is reported ahead of a plain recursive one).
 * Purely informational — these drive the human-readable note surfaced in a
 * permission prompt ({@link getDestructiveCommandWarning}); they do NOT change
 * any allow/deny decision (that is owned by {@link PermissionManager.check} /
 * {@link detectHardlineCommand}). Parity with the reference's bash DESTRUCTIVE_PATTERNS
 * plus the PowerShell DESTRUCTIVE_PATTERNS (destructiveCommandWarning.ts).
 */
const DESTRUCTIVE_WARNING_PATTERNS: DestructivePattern[] = [
  // Git — data loss / hard to reverse.
  { pattern: /\bgit\s+reset\s+--hard\b/, warning: 'Note: may discard uncommitted changes' },
  { pattern: /\bgit\s+push\b[^;&|\n]*[ \t](--force|--force-with-lease|-f)\b/, warning: 'Note: may overwrite remote history' },
  { pattern: GIT_CLEAN_FORCE_RE, warning: 'Note: may permanently delete untracked files' },
  { pattern: /\bgit\s+checkout\s+(?:--[ \t])?\.(?=$|[ \t;&|\n])/, warning: 'Note: may discard all working tree changes' },
  { pattern: /\bgit\s+restore\s+(?:--[ \t])?\.(?=$|[ \t;&|\n])/, warning: 'Note: may discard all working tree changes' },
  { pattern: /\bgit\s+stash[ \t]+(drop|clear)\b/, warning: 'Note: may permanently remove stashed changes' },
  { pattern: /\bgit\s+branch\s+(-D[ \t]|--delete\s+--force|--force\s+--delete)\b/, warning: 'Note: may force-delete a branch' },
  // Git — safety bypass.
  { pattern: /\bgit\s+(commit|push|merge)\b[^;&|\n]*--no-verify\b/, warning: 'Note: may skip safety hooks' },
  { pattern: /\bgit\s+commit\b[^;&|\n]*--amend\b/, warning: 'Note: may rewrite the last commit' },
  // File deletion (dangerous target paths are handled separately by the hardline
  // / dangerous-removal guards; this is the informational note).
  { pattern: /(^|[;&|\n]\s*)rm\s+-[a-zA-Z]*[rR][a-zA-Z]*f|(^|[;&|\n]\s*)rm\s+-[a-zA-Z]*f[a-zA-Z]*[rR]/, warning: 'Note: may recursively force-remove files' },
  { pattern: /(^|[;&|\n]\s*)rm\s+-[a-zA-Z]*[rR]/, warning: 'Note: may recursively remove files' },
  { pattern: /(^|[;&|\n]\s*)rm\s+-[a-zA-Z]*f/, warning: 'Note: may force-remove files' },
  { pattern: /(^|[;&|\n]\s*)rmdir\b/, warning: 'Note: may remove directories' },
  // PowerShell deletions: the SPECIFIC, flag-differentiated notes live in the
  // dedicated PowerShell-cmdlet block below (most-specific-first). Earlier this
  // block carried COARSE duplicates (`Remove-Item -(Recurse|Force)` collapsed to
  // one "recursively force-remove" note; a bare `Clear-Content` matched here and
  // shadowed the glob-specific note) — they preceded the fine-grained set and so
  // won the first-match, defeating the very differentiation that set exists for.
  // Removed; the fine-grained block is the single source for PowerShell notes.
  // Secure-deletion / truncation. `shred` is DETERMINISTIC (it always overwrites
  // then removes), so its note uses "will"; `truncate` is conditional ("may",
  // e.g. only shrinks when `-s` reduces the size) — mirrors the reference's will/may
  // certainty distinction in destructiveCommandWarning.ts.
  { pattern: /(^|[;&|\n]\s*)shred\b/, warning: 'Note: will permanently overwrite and delete the target files' },
  { pattern: /(^|[;&|\n]\s*)truncate\b/, warning: 'Note: may shrink or empty the target file' },
  // Process control.
  { pattern: /(^|[;&|\n]\s*)(pkill|killall)\b/, warning: 'Note: may terminate matching processes by name' },
  { pattern: /(^|[;&|\n]\s*)kill\s+-[a-zA-Z]*9\b/, warning: 'Note: may forcibly terminate a process' },
  { pattern: /(^|[;&|\n]\s*)kill\b/, warning: 'Note: may terminate a running process' },
  // Database.
  { pattern: /\b(DROP|TRUNCATE)\s+(TABLE|DATABASE|SCHEMA)\b/i, warning: 'Note: may drop or truncate database objects' },
  { pattern: /\bDELETE\s+FROM\s+\w+[ \t]*(;|"|'|\n|$)/i, warning: 'Note: may delete all rows from a database table' },
  // Infrastructure.
  { pattern: /\bkubectl\s+delete\b/, warning: 'Note: may delete Kubernetes resources' },
  { pattern: /\bterraform\s+destroy\b/, warning: 'Note: may destroy Terraform infrastructure' },
  // PowerShell cmdlets — Windows counterpart of the POSIX destructive notes
  // (parity with the reference's PowerShellTool/destructiveCommandWarning.ts). Each is
  // anchored to a statement start (`^`, `|`, `;`, `&`, newline, or a block/group
  // opener `{`/`(`) so `git rm` / a `-Force` flag on an unrelated later statement
  // does not false-match; the `[^|;&\n}]*` spans stay inside one statement (the
  // `}` stopper ends a script block). Most-specific (recurse + force) first.
  { pattern: /(?:^|[|;&\n({])\s*(?:Remove-Item|ri|rd|rmdir|del|erase)\b[^|;&\n}]*-Recurse\b[^|;&\n}]*-Force\b/i, warning: 'Note: may recursively force-remove files' },
  { pattern: /(?:^|[|;&\n({])\s*(?:Remove-Item|ri|rd|rmdir|del|erase)\b[^|;&\n}]*-Force\b[^|;&\n}]*-Recurse\b/i, warning: 'Note: may recursively force-remove files' },
  { pattern: /(?:^|[|;&\n({])\s*(?:Remove-Item|ri|rd|rmdir|del|erase)\b[^|;&\n}]*-Recurse\b/i, warning: 'Note: may recursively remove files' },
  { pattern: /(?:^|[|;&\n({])\s*(?:Remove-Item|ri|rd|rmdir|del|erase)\b[^|;&\n}]*-Force\b/i, warning: 'Note: may force-remove files' },
  { pattern: /\bClear-Content\b[^|;&\n]*\*/i, warning: 'Note: may clear content of multiple files' },
  // General Clear-Content (single target or no wildcard): still real data loss —
  // it erases the file's contents in place — so it always carries a note; the
  // glob-specific "multiple files" note above wins first when a wildcard is present.
  { pattern: /\bClear-Content\b/i, warning: 'Note: may erase the contents of the target files' },
  { pattern: /\bFormat-Volume\b/i, warning: 'Note: may format a disk volume' },
  { pattern: /\bClear-Disk\b/i, warning: 'Note: may clear a disk' },
  { pattern: /\bClear-RecycleBin\b/i, warning: 'Note: permanently deletes recycled files' },
  { pattern: /\bStop-Computer\b/i, warning: 'Note: will shut down the computer' },
  { pattern: /\bRestart-Computer\b/i, warning: 'Note: will restart the computer' },
];

/**
 * Return a specific, human-readable warning for a potentially destructive bash
 * command (most-specific signature wins), or `null` when none matches. This is
 * purely INFORMATIONAL: it explains WHY a command is destructive in a permission
 * prompt and never gates auto-approval. Mirrors the reference's `getDestructiveCommandWarning`
 * (bash). The allow/deny logic stays in {@link PermissionManager.check}.
 */
export function getDestructiveCommandWarning(command: string): string | null {
  for (const { pattern, warning } of DESTRUCTIVE_WARNING_PATTERNS) {
    if (pattern.test(command)) return warning;
  }
  return null;
}

