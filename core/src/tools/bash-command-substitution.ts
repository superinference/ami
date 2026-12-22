/**
 * Splits a bash command into the commands its `$(…)` and backtick substitutions run and the command around them, so
 * each can be checked as a command of its own. The permission layer uses it to judge what a substitution runs (a
 * whole-command check sees `echo $(rm -rf ~)` as an `echo`), and the bash tool uses it to let a substitution through
 * in the autonomous modes once every command in it passes the same checks as a top-level command.
 *
 * Conservative by design: anything it cannot split with certainty returns null, and callers then keep treating the
 * command as unsafe. That covers arithmetic `$((…))` (an array subscript in it can run a command), heredocs, `case`
 * inside a substitution (its `pattern)` breaks parenthesis counting), a backslash inside backticks (their escaping
 * rules differ), and unbalanced quotes or parentheses.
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
  while (i < s.length) {
    const c = s[i]!;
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
      i = end + 1;
      continue;
    }
    if (c === '(') depth++;
    else if (c === ')') {
      depth--;
      if (depth === 0) return i + 1;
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
  if (command.includes('<<')) return null;
  const inner: string[] = [];
  const bodies: Array<{ body: string; quoted: boolean }> = [];
  let outer = '';
  let inDouble = false;
  let i = 0;
  while (i < command.length) {
    const c = command[i]!;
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
      if (body.includes('\\')) return null;
      inner.push(body.trim());
      bodies.push({ body: body.trim(), quoted: inDouble });
      outer += SUBSTITUTION_PLACEHOLDER;
      i = end + 1;
      continue;
    }
    outer += c;
    i++;
  }
  if (inDouble) return null;
  if (inner.length > MAX_SUBSTITUTIONS) return null;
  return { outer, inner: inner.filter(s => s.length > 0), bodies: bodies.filter(b => b.body.length > 0) };
}
