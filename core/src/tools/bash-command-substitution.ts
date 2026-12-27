/**
 * Splits a bash command into the commands its `$(…)` and backtick substitutions run and the command around them, so
 * each can be checked as a command of its own. The permission layer uses it to judge what a substitution runs (a
 * whole-command check sees `echo $(rm -rf ~)` as an `echo`), and the bash tool uses it to let a substitution through
 * in the autonomous modes once every command in it passes the same checks as a top-level command.
 *
 * Conservative by design: anything it cannot split with certainty returns null, and callers then keep treating the
 * command as unsafe. That covers arithmetic `$((…))` (an array subscript in it can run a command), `case`
 * inside a substitution (its `pattern)` breaks parenthesis counting), a backslash inside backticks (their escaping
 * rules differ), and unbalanced quotes or parentheses.
 *
 * Heredocs are read the way bash reads them: the body starts after the newline that ends the operator's line and
 * runs to the delimiter line. An unquoted delimiter (`<<EOF`) expands `$(…)` and backticks in the body, so those
 * are split out like any other substitution; a quoted one (`<<'EOF'`, `<<"EOF"`, `<<\EOF`) keeps the body literal,
 * so nothing in it is judged as a command. A heredoc it cannot read with certainty (no closing delimiter, a `<<`
 * in a comment or in backticks, arithmetic `((`, `$'…'` quoting, an expansion in the delimiter) returns null.
 */

/** The word a substitution is replaced with in {@link SubstitutionSplit.outer}: plain text no check treats as special. */
export const SUBSTITUTION_PLACEHOLDER = 'AMI_SUBST';

/** At most this many substitutions are split out of one command (nested ones are split when each inner is checked). */
export const MAX_SUBSTITUTIONS = 16;

export interface SubstitutionSplit {
  /** The command with each top-level substitution replaced by {@link SUBSTITUTION_PLACEHOLDER}. */
  outer: string;
  /** The commands the top-level substitutions run, in order. They can hold substitutions of their own. */
  inner: string[];
  /** The same bodies, each with whether it sat inside double quotes, where a quote-skipping scanner does not look. */
  bodies: Array<{ body: string; quoted: boolean }>;
}

/** Does the command contain a `$(` or a backtick outside single quotes? A cheap pre-check for {@link splitCommandSubstitutions}. */
export function hasCommandSubstitution(command: string): boolean {
  return command.includes('$(') || command.includes('`');
}

/** A heredoc whose operator has been read and whose body starts at the next newline. */
export interface PendingHeredoc {
  /** The delimiter word with its quoting removed. */
  delimiter: string;
  /** True when any part of the delimiter was quoted or escaped: the body is then literal. */
  quoted: boolean;
  /** `<<-`: leading tabs are stripped from the body lines and the closing line. */
  stripTabs: boolean;
}

/**
 * Read the heredoc operator starting at `at` (which holds `<<`, not part of `<<<`). Returns the heredoc and the index
 * just past its delimiter word, or null when the delimiter cannot be read with certainty.
 */
export function readHeredocOperator(s: string, at: number): { heredoc: PendingHeredoc; end: number } | null {
  let i = at + 2;
  const stripTabs = s[i] === '-';
  if (stripTabs) i++;
  while (s[i] === ' ' || s[i] === '\t') i++;
  let delimiter = '';
  let quoted = false;
  while (i < s.length && !/[ \t\n|&;()<>]/.test(s[i]!)) {
    const c = s[i]!;
    if (c === "'" || c === '"') {
      const close = s.indexOf(c, i + 1);
      if (close < 0) return null;
      const part = s.slice(i + 1, close);
      if (part.includes('\n')) return null;
      delimiter += part;
      quoted = true;
      i = close + 1;
      continue;
    }
    if (c === '\\') {
      if (i + 1 >= s.length || s[i + 1] === '\n') return null;
      delimiter += s[i + 1];
      quoted = true;
      i += 2;
      continue;
    }
    if (c === '$' || c === '`') return null;
    delimiter += c;
    i++;
  }
  if (delimiter.length === 0) return null;
  return { heredoc: { delimiter, quoted, stripTabs }, end: i };
}

/** Where one heredoc body lies: `[bodyStart, bodyEnd)` holds the body, `end` is just past the delimiter line. */
export interface HeredocBody { bodyStart: number; bodyEnd: number; end: number }

/**
 * Find the body of `heredoc` starting at `start` (just past a newline): the lines up to the delimiter line. Returns
 * null when no line closes it, or when a line starts with the delimiter followed by a shell metacharacter (bash may
 * close the heredoc there, so the extent is uncertain).
 */
export function findHeredocBody(s: string, start: number, heredoc: PendingHeredoc): HeredocBody | null {
  let lineStart = start;
  while (lineStart <= s.length) {
    const nl = s.indexOf('\n', lineStart);
    const lineEnd = nl < 0 ? s.length : nl;
    let line = s.slice(lineStart, lineEnd);
    if (heredoc.stripTabs) line = line.replace(/^\t+/, '');
    if (line === heredoc.delimiter) return { bodyStart: start, bodyEnd: lineStart, end: lineEnd };
    if (line.startsWith(heredoc.delimiter) && /^[)}`|&;(<>]/.test(line.slice(heredoc.delimiter.length))) return null;
    if (nl < 0) return null;
    lineStart = nl + 1;
  }
  return null;
}

/**
 * Walk the body of an unquoted heredoc, calling `onSubstitution` with each `$(…)` / backtick it holds (start index of
 * the body inside the substitution, end index just past it). Quotes are plain text in such a body; a backslash
 * escapes the next character. Returns false when a substitution cannot be scanned with certainty.
 */
function walkHeredocBody(
  s: string,
  body: HeredocBody,
  nesting: number,
  onSubstitution: (bodyStart: number, end: number, backtick: boolean) => boolean,
): boolean {
  let j = body.bodyStart;
  while (j < body.bodyEnd) {
    const c = s[j]!;
    if (c === '\\') { j += 2; continue; }
    if (c === '$' && s[j + 1] === '(') {
      if (s[j + 2] === '(') return false;
      const end = scanParenBody(s, j + 2, nesting + 1);
      if (end < 0 || end > body.bodyEnd) return false;
      if (!onSubstitution(j + 2, end, false)) return false;
      j = end;
      continue;
    }
    if (c === '`') {
      const end = s.indexOf('`', j + 1);
      if (end < 0 || end >= body.bodyEnd) return false;
      if (!onSubstitution(j + 1, end + 1, true)) return false;
      j = end + 1;
      continue;
    }
    j++;
  }
  return true;
}

/**
 * Consume the bodies of the heredocs in `pending`, the first starting at `start` (just past the newline ending the
 * operator line). Returns the index of the newline (or end) after the last delimiter line, or -1 when a body cannot
 * be read with certainty. `onBody` sees each body; for an unquoted one it is walked for substitutions.
 */
function consumeHeredocBodies(
  s: string,
  start: number,
  pending: PendingHeredoc[],
  nesting: number,
  onSubstitution: (bodyStart: number, end: number, backtick: boolean) => boolean,
): number {
  let at = start;
  for (const heredoc of pending) {
    const body = findHeredocBody(s, at, heredoc);
    if (!body) return -1;
    if (!heredoc.quoted && !walkHeredocBody(s, body, nesting, onSubstitution)) return -1;
    at = body.end + 1;
  }
  pending.length = 0;
  return at - 1;
}

/** A `#` at `i` starts a comment when it begins a word outside quotes. */
function startsComment(s: string, i: number): boolean {
  return s[i] === '#' && (i === 0 || /[\s;&|()<>]/.test(s[i - 1]!));
}

/** The `<<` at `i` is a heredoc operator, not a `<<<` herestring. */
function isHeredocOperator(s: string, i: number): boolean {
  return s[i] === '<' && s[i + 1] === '<' && s[i + 2] !== '<' && s[i - 1] !== '<';
}

/**
 * Index just past the `)` closing the substitution whose body starts at `start`, or -1 when the body cannot be
 * scanned with certainty.
 */
/** Substitutions nested deeper than this are not split (the scan recursed once per level and overflowed the stack). */
export const MAX_SUBSTITUTION_NESTING = 1000;

function scanParenBody(s: string, start: number, nesting = 1): number {
  if (nesting > MAX_SUBSTITUTION_NESTING) return -1;
  let depth = 1;
  let i = start;
  const pending: PendingHeredoc[] = [];
  let inComment = false;
  while (i < s.length) {
    const c = s[i]!;
    if (c === '\n') {
      inComment = false;
      if (pending.length > 0) {
        const after = consumeHeredocBodies(s, i + 1, pending, nesting, () => true);
        if (after < 0) return -1;
        i = after;
        continue;
      }
      i++;
      continue;
    }
    if (inComment) {
      if (isHeredocOperator(s, i)) return -1;
      if (c === ')') return -1;
      i++;
      continue;
    }
    if (startsComment(s, i) && s.indexOf('<<', i) >= 0) { inComment = true; i++; continue; }
    if (isHeredocOperator(s, i)) {
      const op = readHeredocOperator(s, i);
      if (!op) return -1;
      pending.push(op.heredoc);
      i = op.end;
      continue;
    }
    if (c === '\\') { i += 2; continue; }
    if (c === "'") {
      const end = s.indexOf("'", i + 1);
      if (end < 0) return -1;
      i = end + 1;
      continue;
    }
    if (c === '"') {
      // A double-quoted string inside the body: skip it, descending into any `$(` it holds.
      i++;
      while (i < s.length && s[i] !== '"') {
        if (s[i] === '\\') { i += 2; continue; }
        if (s[i] === '`') return -1;
        if (s[i] === '$' && s[i + 1] === '(') {
          if (s[i + 2] === '(') return -1;
          const end = scanParenBody(s, i + 2, nesting + 1);
          if (end < 0) return -1;
          i = end;
          continue;
        }
        i++;
      }
      if (i >= s.length) return -1;
      i++;
      continue;
    }
    if (c === '`') {
      const end = s.indexOf('`', i + 1);
      if (end < 0) return -1;
      if (s.slice(i + 1, end).includes('<<')) return -1;
      i = end + 1;
      continue;
    }
    if (c === '(') depth++;
    else if (c === ')') {
      depth--;
      // A heredoc still waiting for its body when the substitution closes cannot be read with certainty.
      if (depth === 0) return pending.length > 0 ? -1 : i + 1;
    }
    i++;
  }
  return -1;
}

/**
 * Split out the top-level `$(…)` and backtick substitutions of `command`, or return null when the command cannot be
 * split with certainty (see the module comment). A command without substitutions splits into itself and no inner.
 */
export function splitCommandSubstitutions(command: string): SubstitutionSplit | null {
  if (command.includes('<<') && (command.includes('((') || /\$['"]/.test(command))) return null;
  const inner: string[] = [];
  const bodies: Array<{ body: string; quoted: boolean }> = [];
  let outer = '';
  let inDouble = false;
  let inComment = false;
  const pending: PendingHeredoc[] = [];
  let i = 0;
  while (i < command.length) {
    const c = command[i]!;
    if (c === '\n' && !inDouble) {
      inComment = false;
      outer += c;
      if (pending.length > 0) {
        // The heredoc bodies stay in `outer`, each substitution of an unquoted body replaced by the placeholder, so
        // the checks of `outer` see the same heredoc structure as the command. A body sits where a quote-skipping
        // scanner may not look, so it counts as quoted.
        let copied = i + 1;
        const after = consumeHeredocBodies(command, i + 1, pending, 1, (bodyStart, end, backtick) => {
          const body = command.slice(bodyStart, end - 1);
          if (backtick && body.includes('\\')) return false;
          if (!backtick && /(^|[\s;&|(])case\s/.test(body)) return false;
          inner.push(body.trim());
          bodies.push({ body: body.trim(), quoted: true });
          outer += command.slice(copied, bodyStart - (backtick ? 1 : 2)) + SUBSTITUTION_PLACEHOLDER;
          copied = end;
          return true;
        });
        if (after < 0) return null;
        outer += command.slice(copied, after);
        i = after;
        continue;
      }
      i++;
      continue;
    }
    if (inComment) {
      if (isHeredocOperator(command, i)) return null;
    } else if (!inDouble && startsComment(command, i)) {
      inComment = true;
    } else if (!inDouble && isHeredocOperator(command, i)) {
      const op = readHeredocOperator(command, i);
      if (!op) return null;
      pending.push(op.heredoc);
      outer += command.slice(i, op.end);
      i = op.end;
      continue;
    }
    if (c === '\\') {
      outer += command.slice(i, i + 2);
      i += 2;
      continue;
    }
    if (c === "'" && !inDouble) {
      const end = command.indexOf("'", i + 1);
      if (end < 0) return null;
      outer += command.slice(i, end + 1);
      i = end + 1;
      continue;
    }
    if (c === '"') {
      inDouble = !inDouble;
      outer += c;
      i++;
      continue;
    }
    if (c === '$' && command[i + 1] === '(') {
      if (command[i + 2] === '(') return null;
      const end = scanParenBody(command, i + 2);
      if (end < 0) return null;
      const body = command.slice(i + 2, end - 1);
      if (/(^|[\s;&|(])case\s/.test(body)) return null;
      inner.push(body.trim());
      bodies.push({ body: body.trim(), quoted: inDouble });
      outer += SUBSTITUTION_PLACEHOLDER;
      i = end;
      continue;
    }
    if (c === '`') {
      const end = command.indexOf('`', i + 1);
      if (end < 0) return null;
      const body = command.slice(i + 1, end);
      if (body.includes('\\') || body.includes('<<')) return null;
      inner.push(body.trim());
      bodies.push({ body: body.trim(), quoted: inDouble });
      outer += SUBSTITUTION_PLACEHOLDER;
      i = end + 1;
      continue;
    }
    outer += c;
    i++;
  }
  if (inDouble || pending.length > 0) return null;
  if (inner.length > MAX_SUBSTITUTIONS) return null;
  return { outer, inner: inner.filter(s => s.length > 0), bodies: bodies.filter(b => b.body.length > 0) };
}
