// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as path from 'path';
import { READABLE_SYSTEM_DIRECTORIES, SECRET_SYSTEM_READ_PATTERNS } from '../system-read-paths';
import { getOutputRedirections } from './bash-parser';
import { extractJqPaths, extractSedPaths, extractTrPaths, isCredentialPath, looksLikePath, protectedPathComparands } from './bash-security-get-glob-base-directory';
import { isSystemDirPath } from './bash-security-extract-input-redirection-paths';

/**
 * grep/rg value-taking flags whose NEXT token is the flag's value, NOT a search
 * path. Without skipping that value token the naive "first non-flag = pattern,
 * rest = files" scan mis-reads the value as the pattern and every following
 * positional (incl. the real regex) as a path (`grep -m 5 pat file` → `5` is the
 * pattern, `pat`+`file` are "paths"). `-e`/`--regexp`/`-f`/`--file` additionally
 * SUPPLY the pattern, so once seen the first positional is already a file.
 * Parity: the reference BashTool/pathValidation parsePatternCommand flags-with-args.
 */
const GREP_VALUE_FLAGS = new Set([
  '-e', '--regexp', '-f', '--file',
  '-m', '--max-count', '-A', '--after-context', '-B', '--before-context',
  '-C', '--context', '-d', '--directories',
  '--include', '--exclude', '--exclude-dir', '--include-dir', '--exclude-from',
  '-D', '--devices', '--label', '--group-separator', '--binary-files',
  // ripgrep extras (harmless supersets for grep):
  '-g', '--glob', '--iglob', '-t', '--type', '-T', '--type-not',
  '-M', '--max-columns', '--sort', '--sortr', '-j', '--threads',
  '--max-depth', '--max-filesize', '--context-separator',
  // NB: `--color`/`--colour` take an OPTIONAL value that must be fused
  // (`--color=always`); a bare `--color` takes no value, so it is not listed.
  // NB: `-r` is deliberately EXCLUDED — in grep it is valueless (`--recursive`),
  // and mis-treating it as value-taking would swallow the search pattern. ripgrep's
  // value-taking `-r/--replace` is the rarer form and is left unparsed (no regression
  // vs. the previous naive extractor).
]);
const GREP_PATTERN_FLAGS = new Set(['-e', '--regexp', '-f', '--file']);

/**
 * Extract the FILE operands from a grep/rg/egrep/fgrep argv, skipping the value
 * token of {@link GREP_VALUE_FLAGS} and consuming the first bare positional as
 * the regex (unless `-e`/`-f` already supplied it). The pattern-file / colour /
 * context values are intentionally dropped here; `-f` pattern files are recovered
 * as read paths by {@link extractOptionValuePaths}.
 */
function extractPatternCommandPaths(args: string[]): string[] {
  // Callers pass only the arguments before `--`; extractCommandPaths adds every
  // operand after it as a path itself.
  const paths: string[] = [];
  let patternConsumed = false;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a.startsWith('--') && a.length > 2) {
      const eq = a.indexOf('=');
      const flag = eq === -1 ? a : a.slice(0, eq);
      if (GREP_PATTERN_FLAGS.has(flag)) patternConsumed = true;
      if (eq === -1 && GREP_VALUE_FLAGS.has(flag)) i++; // skip the value token
      continue;
    }
    if (a.startsWith('-') && a.length > 1) {
      // A short-option cluster (`-in`, `-ie pat`, `-esecret`, `-m5`): the first
      // value-taking letter takes the rest of the cluster as its value, or the
      // next token when it ends the cluster. `-e`/`-f` supply the pattern.
      for (let k = 1; k < a.length; k++) {
        const flag = `-${a[k]}`;
        if (!GREP_VALUE_FLAGS.has(flag)) continue;
        if (GREP_PATTERN_FLAGS.has(flag)) patternConsumed = true;
        if (k === a.length - 1) i++;             // value is the next token
        break;
      }
      continue;
    }
    if (!patternConsumed) { patternConsumed = true; continue; } // this positional is the regex
    paths.push(a);
  }
  return paths;
}

/**
 * grep/egrep/fgrep file-operand extractor with recursive-default parity. When a
 * recursive grep (`-r`/`-R`/`--recursive`) is given no explicit path operand it
 * searches the CURRENT directory, so its effective read target is `.` — surface
 * that so downstream path validation still sees a target. Parity: the reference
 * BashTool/pathValidation PATH_EXTRACTORS.grep recursive-default branch.
 */
function extractGrepPaths(args: string[]): string[] {
  const paths = extractPatternCommandPaths(args);
  if (paths.length === 0 && args.some(a => a === '-r' || a === '-R' || a === '--recursive')) {
    return ['.'];
  }
  return paths;
}

/**
 * ripgrep file-operand extractor. Unlike grep, rg recurses the CURRENT directory
 * by DEFAULT (no `-r` needed), so a bare `rg pattern` reads `.`; surface it as
 * the effective target. Parity: the reference PATH_EXTRACTORS.rg `defaults=['.']`.
 */
function extractRgPaths(args: string[]): string[] {
  const paths = extractPatternCommandPaths(args);
  return paths.length > 0 ? paths : ['.'];
}

const PATH_COMMANDS: Record<string, (args: string[]) => string[]> = {
  cd: (a) => a.filter(x => !x.startsWith('-')),
  ls: (a) => a.filter(x => !x.startsWith('-')),
  cat: (a) => a.filter(x => !x.startsWith('-')),
  head: (a) => a.filter(x => !x.startsWith('-')),
  tail: (a) => a.filter(x => !x.startsWith('-')),
  sort: (a) => a.filter(x => !x.startsWith('-')),
  wc: (a) => a.filter(x => !x.startsWith('-')),
  touch: (a) => a.filter(x => !x.startsWith('-')),
  mkdir: (a) => a.filter(x => !x.startsWith('-')),
  rm: (a) => a.filter(x => !x.startsWith('-') && x !== '--'),
  rmdir: (a) => a.filter(x => !x.startsWith('-')),
  mv: (a) => a.filter(x => !x.startsWith('-')),
  cp: (a) => a.filter(x => !x.startsWith('-')),
  find: (a) => {
    // Collect the leading search roots, then the ARGUMENT of path-taking
    // predicates (-newer/-samefile/-path/… and the -fprint* write actions).
    // Global options -H/-L/-P do not stop root collection.
    const paths: string[] = [];
    const GLOBAL = new Set(['-H', '-L', '-P']);
    const PATH_PREDICATES = new Set([
      '-newer', '-anewer', '-cnewer', '-mnewer', '-samefile',
      '-path', '-wholename', '-ipath', '-iwholename', '-lname', '-ilname',
      '-fprint', '-fprint0', '-fprintf',
    ]);
    let i = 0;
    while (i < a.length) {
      const t = a[i];
      if (GLOBAL.has(t)) { i++; continue; }
      if (t.startsWith('-') || t === '(' || t === '!') break;
      paths.push(t);
      i++;
    }
    for (; i < a.length; i++) {
      const t = a[i];
      if ((PATH_PREDICATES.has(t) || /^-newer[a-zA-Z]{2}$/.test(t)) && i + 1 < a.length) {
        paths.push(a[i + 1]);
        i++;
      }
    }
    return paths;
  },
  stat: (a) => a.filter(x => !x.startsWith('-')),
  diff: (a) => a.filter(x => !x.startsWith('-')),
  file: (a) => a.filter(x => !x.startsWith('-')),
  strings: (a) => a.filter(x => !x.startsWith('-')),
  grep: extractGrepPaths,
  rg: extractRgPaths,
  jq: extractJqPaths,
  sed: extractSedPaths,
  tr: extractTrPaths,
  awk: (a) => a.filter(x => !x.startsWith('-') && !x.startsWith("'")),
  git: (a) => a.slice(1).filter(x => !x.startsWith('-')),
  tac: (a) => a.filter(x => !x.startsWith('-')),
  rev: (a) => a.filter(x => !x.startsWith('-')),
  nl: (a) => a.filter(x => !x.startsWith('-')),
  paste: (a) => a.filter(x => !x.startsWith('-')),
  uniq: (a) => a.filter(x => !x.startsWith('-')),
  cut: (a) => a.filter(x => !x.startsWith('-')),
  comm: (a) => a.filter(x => !x.startsWith('-')),
  join: (a) => a.filter(x => !x.startsWith('-')),
  less: (a) => a.filter(x => !x.startsWith('-')),
  more: (a) => a.filter(x => !x.startsWith('-')),
  fmt: (a) => a.filter(x => !x.startsWith('-')),
  column: (a) => a.filter(x => !x.startsWith('-')),
  egrep: extractGrepPaths,
  fgrep: extractGrepPaths,
};

const FILE_TAKING_FLAGS: Record<string, Set<string>> = {
  grep: new Set(['-f', '--file', '--include-from']),
  rg: new Set(['-f', '--file']),
  sort: new Set(['-o', '--output']),
  xargs: new Set(['-a', '--arg-file']),
  tar: new Set(['-f', '--file', '-C', '--directory']),
  curl: new Set(['-o', '--output', '-K', '--config']),
  wget: new Set(['-O', '--output-document', '-i', '--input-file']),
  rsync: new Set(['--include-from', '--exclude-from', '--files-from']),
  tee: new Set([]),
  dd: new Set([]),
  // mv/cp -t/--target-directory moves the real write destination off the
  // positional list into a flag value; recover it so the destination is still
  // path-validated (the fused `--target-directory=PATH` form is handled by the
  // generic `--key=value` branch in extractOptionValuePaths).
  mv: new Set(['-t', '--target-directory']),
  cp: new Set(['-t', '--target-directory']),
};

export function extractOptionValuePaths(cmd: string, args: string[]): string[] {
  const paths: string[] = [];
  const flagSet = FILE_TAKING_FLAGS[cmd];

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];

    const eqIdx = arg.indexOf('=');
    if (arg.startsWith('-') && eqIdx > 0) {
      const value = arg.slice(eqIdx + 1).replace(/^["']|["']$/g, '');
      if (value && looksLikePath(value)) paths.push(value);
      continue;
    }

    if (flagSet && arg.startsWith('-') && flagSet.has(arg) && i + 1 < args.length) {
      const value = args[i + 1].replace(/^["']|["']$/g, '');
      if (value) paths.push(value);
      i++;
    }
  }

  return paths;
}

function isRemoteAddress(word: string): boolean {
  const quote = word[0] === '"' || word[0] === "'" ? word[0] : '';
  if (quote && !word.endsWith(quote)) return false;
  const address = word.slice(quote.length);
  const scheme = ['http://', 'https://', 'ftp://', 'ftps://'].find((prefix) => address.startsWith(prefix));
  return scheme !== undefined && /^[A-Za-z0-9[]/.test(address.slice(scheme.length));
}

/**
 * The command without the web addresses `curl`/`wget` were given: `/etc/passwd` in
 * `http://host/x/../etc/passwd` names a file on that server, not one here. Only a plain
 * fetch counts, with a host in the address; `file:` addresses, uploads (`@path`),
 * redirect targets and anything beside a command substitution are left to be checked.
 */
function withoutFetchedAddresses(command: string): string {
  if (/`|\$\(|<\(/.test(command)) return command;
  return command.split(/(&&|\|\||[;|&\n])/).map((segment) => {
    const words = segment.trim().split(/\s+/);
    while (words.length && (/^\w+=/.test(words[0]!) || words[0] === 'env')) words.shift();
    const verb = words[0]?.split('/').pop();
    if (verb !== 'curl' && verb !== 'wget') return segment;
    // The split keeps the spacing, so what is left reads as before.
    const parts = segment.split(/(\s+)/);
    return parts.map((part, at) => {
      const before = parts.slice(0, at).join('').trimEnd();
      return !/[<>]$/.test(before) && isRemoteAddress(part) ? '' : part;
    }).join('');
  }).join('');
}

/**
 * True if any path token in the command points at a known credential/secret
 * file. Used to ensure even read-only commands (cat/head/less/…) touching
 * secrets are never auto-classified 'safe' — they must prompt.
 */
export function commandTargetsCredentialPath(full: string): boolean {
  const command = withoutFetchedAddresses(full);
  try {
    for (const p of extractCommandPaths(command)) {
      if (isCredentialPath(p)) return true;
    }
  } catch { /* best-effort */ }
  // Fall back to a raw token scan for paths extractCommandPaths does not model.
  for (const tok of command.split(/[\s;|&]+/)) {
    const t = tok.replace(/^["']|["']$/g, '');
    if (t && isCredentialPath(t)) return true;
  }
  return false;
}

/**
 * Block write-intent bash commands that target (or copy out of) a credential
 * path. Unconditional — runs regardless of permission mode. Covers cp/mv/tee/
 * install/ln/dd/truncate/chmod/chown, `sed -i`, and `>`/`>>` redirects.
 */
/**
 * Write targets plus the operands of commands that create a file or directory
 * (`touch`, `mkdir`). Creating `.git/hooks/pre-commit` or `.vscode/tasks.json` is the
 * first step of a hook or task that runs later, so the config-path prompt counts it
 * as a write. The unconditional credential and transcript blocks keep using
 * {@link collectWriteTargets}, so `mkdir -p ~/.ssh` is not refused outright.
 */
export function collectCreateOrWriteTargets(command: string): string[] {
  const targets = collectWriteTargets(command);
  for (const segment of command.split(/&&|\|\||[;|&\n]/)) {
    const words = segment.trim().split(/\s+/).filter(Boolean);
    while (words.length && (/^\w+=/.test(words[0]!) || words[0] === 'sudo' || words[0] === 'env')) words.shift();
    const verb = words[0]?.slice(words[0].lastIndexOf('/') + 1);
    if (verb !== 'touch' && verb !== 'mkdir') continue;
    for (const w of words.slice(1)) {
      const t = w.replace(/^["']|["']$/g, '');
      if (t && !t.startsWith('-')) targets.push(t);
    }
  }
  return targets.filter(Boolean);
}

/** Collect candidate write-target paths from a write-intent bash command. */
export function collectWriteTargets(command: string): string[] {
  const writeVerb = /\b(rm|cp|mv|tee|install|ln|dd|truncate|chmod|chown)\b|\bsed\b[^|]*\s-i\b/;
  const redirect = />>?\s*\S/;
  // A redirect only to a benign sink (`2>/dev/null`, `>&2`, `2>&1`) writes nothing the user
  // owns, so it must not turn a read-only command's path arguments into write targets (it made
  // `ls .ami/ 2>/dev/null` look like a write into a config directory and stop for approval).
  // The redirect test reads the command with its single-quoted text removed: a `>` there is literal (`--format='<%ae>'`,
  // `grep '=>'`), and treating it as a redirect turned a read-only `git show … HEAD` into a write to HEAD.
  const unquoted = withoutSingleQuotedText(command);
  if (!writeVerb.test(command) && !(redirect.test(unquoted) && !onlyBenignRedirects(unquoted))) return [];
  const targets: string[] = [];
  // Redirect targets (incl. `>>` append and the `>|` noclobber-override form),
  // via the canonical quote-aware AST redirect scanner — one grammar, shared
  // with the bash-parser's getOutputRedirections accessor.
  for (const r of getOutputRedirections(command)) targets.push(r.target);
  for (const m of command.matchAll(/\bof=(?:"([^"]+)"|'([^']+)'|([^\s;|&]+))/g)) {
    targets.push(m[1] ?? m[2] ?? m[3]);
  }
  try { for (const p of extractCommandPaths(command)) targets.push(p); } catch { /* best-effort */ }
  // For any write-intent verb, treat every non-flag token as a candidate target
  // (covers tee/install/ln/truncate/chmod/chown whose args extractCommandPaths
  // does not model).
  if (/\b(rm|cp|mv|tee|install|ln|dd|truncate|chmod|chown)\b/.test(command)) {
    const VERB = /^(rm|cp|mv|tee|install|ln|dd|truncate|chmod|chown|sed|echo|printf|cat|sudo|env)$/;
    for (const tok of command.split(/[\s;|&]+/)) {
      const t = tok.replace(/^["']|["']$/g, '');
      if (t && !t.startsWith('-') && !t.includes('=') && !VERB.test(t)) targets.push(t);
      // Extract path values from --key=value tokens (e.g. --output=~/.ssh/authorized_keys)
      const eqIdx = t.indexOf('=');
      if (t.startsWith('-') && eqIdx > 0) {
        const val = t.slice(eqIdx + 1).replace(/^["']|["']$/g, '');
        if (val && looksLikePath(val)) targets.push(val);
      }
    }
  }
  return targets.filter(Boolean);
}

/**
 * Block write-intent bash commands that target (or copy out of) a credential
 * path. Unconditional — runs regardless of permission mode. Covers cp/mv/tee/
 * install/ln/dd/truncate/chmod/chown, `sed -i`, and `>`/`>>` redirects.
 */
export function detectCredentialPathWrite(command: string): { blocked: boolean; description: string | null } {
  for (const t of collectWriteTargets(command)) {
    if (isCredentialPath(t)) {
      return { blocked: true, description: `write to credential path "${t}"` };
    }
  }
  return { blocked: false, description: null };
}

/**
 * Block write-intent bash commands that would tamper with the agent's own
 * session transcript store (.ami/sessions/*.jsonl). Unconditional.
 */
export function detectSessionTranscriptWrite(command: string): { blocked: boolean; description: string | null } {
  // Match both writes INSIDE the sessions dir and destructive ops on the dir
  // itself (e.g. `rm -rf .ami/sessions`): trailing slash OR end-of-token.
  const re = /(^|\/)\.ami\/sessions(\/|$)/;
  const norm = command.replace(/\\/g, '/');
  for (const t of collectWriteTargets(command)) {
    // Case-fold (win32/darwin) + `..`-collapse the target so `.AMI/Sessions` and
    // `.ami/x/../sessions/y` are matched too (parity: normalize before match).
    if (protectedPathComparands(t).some((c) => re.test(c))) {
      return { blocked: true, description: `write to protected session transcript path "${t}"` };
    }
  }
  // `find <...sessions...> -delete` / `-exec rm`/`-execdir rm` deletes files
  // without a write-intent verb that collectWriteTargets models — catch it.
  // Use a looser path match (the dir token is followed by a space, not `/`).
  const sessionsAnywhere = /(^|\/)\.ami\/sessions(?![\w])/;
  if (/\bfind\b/.test(norm) && sessionsAnywhere.test(norm) &&
      (/\s-delete\b/.test(norm) || /-exec(dir)?\s+rm\b/.test(norm))) {
    return { blocked: true, description: 'find-based deletion of a protected session transcript path' };
  }
  return { blocked: false, description: null };
}

/**
 * Character devices that are safe, ubiquitous redirect sinks/sources. `2>/dev/null`
 * must never read as "writes to a system directory" — it is in nearly every
 * exploratory command and would otherwise prompt even in auto-allow mode.
 */
const BENIGN_DEVICE_PATH = /^\/dev\/(null|zero|stdin|stdout|stderr|tty|full|random|urandom|fd\/\d+)$/;

/** Operand of each `>`/`>>`/`>|` redirect (`2>&1` yields `&1`). */
const REDIRECT_OPERAND = /(?:^|[^<>])(?:\d*|&)>>?\|?\s*(&\d+|[^\s;|&<>()]+)/g;

/** True when the command has redirects and every one of them goes to a benign sink. */
/**
 * `command` with the contents of its single-quoted spans (`'…'`, `$'…'`) blanked. Bash expands nothing inside them,
 * so no redirect can start there. Double-quoted text is kept: `"$(cmd > f)"` redirects. A single quote inside double
 * quotes, or one escaped with a backslash, opens no span. An unterminated span is kept as is, so an input this cannot
 * read is judged on its full text.
 */
function withoutSingleQuotedText(command: string): string {
  let out = '';
  let inDouble = false;
  for (let i = 0; i < command.length; i++) {
    const c = command[i];
    if (c === '\\') { out += command.slice(i, i + 2); i++; continue; }
    if (c === '"') { inDouble = !inDouble; out += c; continue; }
    if (c === "'" && !inDouble) {
      const close = command.indexOf("'", i + 1);
      if (close < 0) return command;
      out += "''";
      i = close;
      continue;
    }
    out += c;
  }
  return out;
}

function onlyBenignRedirects(command: string): boolean {
  let seen = false;
  for (const m of command.matchAll(REDIRECT_OPERAND)) {
    seen = true;
    const operand = m[1]!;
    if (!/^&\d+$/.test(operand) && !BENIGN_DEVICE_PATH.test(operand)) return false;
  }
  return seen;
}

/**
 * The files a plain `cp` only reads: a single command copying named files. Those under a readable
 * system folder that are not secrets are as free to copy as to `cat`. Anything else (another
 * command chained on, a recursive or linking copy, a glob, `-t`, an expansion) reads nothing here,
 * so every word keeps counting as a write target.
 */
function copiedReadableSources(command: string): Set<string> {
  const words = command.trim().split(/[ \t]+/);
  if (words[0] !== 'cp' || /[;&|<>`$(){}*?\[\]\\'"\n]/.test(command)) return new Set();
  const flags = words.slice(1).filter((w) => w.startsWith('-'));
  if (!flags.every((f) => /^-[fipnuv]+$/.test(f))) return new Set();
  const sources = words.slice(1).filter((w) => !w.startsWith('-')).slice(0, -1);
  return new Set(sources.filter((source) => {
    const plain = path.posix.normalize(source);
    return !source.endsWith('/')
      && READABLE_SYSTEM_DIRECTORIES.some((dir) => plain.startsWith(`${dir}/`))
      && !SECRET_SYSTEM_READ_PATTERNS.some((re) => re.test(plain.toLowerCase()));
  }));
}

export function commandTargetsSystemDir(command: string): boolean {
  const read = copiedReadableSources(command);
  const targets = collectWriteTargets(command).filter((t) => !read.has(t));
  return targets.some(t => !BENIGN_DEVICE_PATH.test(t) && isSystemDirPath(t));
}

export function extractCommandPaths(command: string): string[] {
  const tokens = command.split(/\s+/);
  const cmd = tokens[0];
  const args = tokens.slice(1);
  const ddIdx = args.indexOf('--');
  // POSIX `--` end-of-options: EVERY token after `--` is a positional path even
  // if it begins with `-`. Without this, a payload like
  // `rm -- -/../.claude/settings.local.json` has its leading-dash path dropped by
  // the per-command `!startsWith('-')` filters, so validation sees zero paths and
  // the write/delete goes unchecked. Run the per-command extractor on the
  // pre-`--` args and force-include the post-`--` tokens as paths.
  const beforeDashDash = ddIdx >= 0 ? args.slice(0, ddIdx) : args;
  const postDashDash = ddIdx >= 0 ? args.slice(ddIdx + 1).filter(x => x.length > 0) : [];
  const extractor = PATH_COMMANDS[cmd];
  const positional = extractor ? extractor(beforeDashDash) : [];
  const optionPaths = extractOptionValuePaths(cmd, beforeDashDash);
  return [...new Set([...positional, ...optionPaths, ...postDashDash])];
}
