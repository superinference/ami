// Where a shell command actually RUNS a given program, as opposed to naming it in an
// argument. `git commit -m "Retry at 3 failures"` and `echo "log stopped at 115 lines"`
// mention `at` as text; `at now`, `sudo at now`, `x; at 10:00` and `bash -c "at now"`
// run it. Guards for programs whose names are ordinary words (`at`, `crontab`) use
// this so prose in a quoted argument is not mistaken for an invocation.

/** Words that run the command written after them, possibly with options in between. */
const RUNNERS = new Set([
  'sudo', 'doas', 'su', 'runuser', 'nohup', 'env', 'nice', 'ionice', 'command', 'exec', 'builtin',
  'timeout', 'stdbuf', 'xargs', 'setsid', 'chrt', 'taskset', 'flock', 'chroot', 'unshare', 'nsenter',
  'watch', 'parallel', 'busybox', 'strace', 'ltrace', 'unbuffer', 'script', 'fakeroot', 'proot',
  'firejail', 'torsocks', 'proxychains', 'proxychains4', 'srun',
]);

/** Shell keywords and group openers that may stand before a command in the same segment. */
const PREFIX_KEYWORDS = new Set(['if', 'then', 'else', 'elif', 'do', 'while', 'until', '!', '{', 'time']);

/** Split on unquoted separators: `;`, `&`, `|`, newline, parentheses and backticks. */
function segments(command: string): string[] {
  const out: string[] = [];
  let cur = '';
  let inS = false, inD = false, esc = false;
  for (const c of command) {
    if (esc) { cur += c; esc = false; continue; }
    if (c === '\\' && !inS) { cur += c; esc = true; continue; }
    if (c === "'" && !inD) { inS = !inS; cur += c; continue; }
    if (c === '"' && !inS) { inD = !inD; cur += c; continue; }
    if (!inS && !inD && ';&|\n()`'.includes(c)) { out.push(cur); cur = ''; continue; }
    cur += c;
  }
  out.push(cur);
  return out;
}

/** The text inside each quoted string of a segment: what `sh -c`, `eval` or `ssh` would run. */
function quotedBodies(segment: string): string[] {
  const out: string[] = [];
  let quote = '';
  let body = '';
  let esc = false;
  for (const c of segment) {
    if (!quote) {
      if (esc) { esc = false; continue; }
      if (c === '\\') { esc = true; continue; }
      if (c === "'" || c === '"') { quote = c; body = ''; }
      continue;
    }
    if (quote === '"' && esc) { body += c; esc = false; continue; }
    if (quote === '"' && c === '\\') { body += c; esc = true; continue; }
    if (c === quote) { out.push(body); quote = ''; continue; }
    body += c;
  }
  return out;
}

const programName = (word: string): string => word.replace(/^['"]+|['"]+$/g, '').replace(/^.*\//, '');

/**
 * The argument text of every place `command` runs `name`: as the first word of a
 * segment (after assignments and keywords), anywhere after a runner such as `sudo`
 * or `xargs`, and inside quoted strings, which are searched as commands of their own
 * (each search runs on the text inside a pair of quotes, so it always ends).
 */
export function commandInvocations(command: string, name: string): string[] {
  const found: string[] = [];
  for (const segment of segments(command)) {
    const words = segment.trim().split(/\s+/).filter(Boolean);
    let i = 0;
    while (i < words.length && (PREFIX_KEYWORDS.has(words[i]) || /^[A-Za-z_]\w*=/.test(words[i]))) i++;
    if (i < words.length) {
      const program = programName(words[i]);
      if (program === name) {
        found.push(words.slice(i + 1).join(' '));
      } else if (RUNNERS.has(program)) {
        const at = words.findIndex((w, j) => j > i && programName(w) === name);
        if (at !== -1) found.push(words.slice(at + 1).join(' '));
      }
    }
    for (const body of quotedBodies(segment)) found.push(...commandInvocations(body, name));
  }
  return found;
}
