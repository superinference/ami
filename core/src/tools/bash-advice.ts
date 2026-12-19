/**
 * Advisory text appended to a bash result. Two jobs:
 *  - {@link chainingAdvisory}: nag about a long `&&`/`;` chain only when it is genuinely
 *    long — a leading `cd <dir> &&` is boilerplate, not a chain worth a note, and the
 *    note itself costs tokens on every command.
 *  - {@link dedicatedToolAdvisory}: when the whole command is a read in disguise
 *    (`cat`/`head`/`tail`/`sed -n`/`grep`/`rg`/`ls`/`find`), point at the dedicated tool
 *    (cheaper, cached, never needs approval) so a model that ignores the prompt
 *    guidance still gets corrected in-loop.
 */
import { detectCommandChaining } from '../permissions';

/** A chain this long (after dropping a leading `cd`) earns the note. */
export const CHAIN_NOTE_MIN_COMMANDS = 4;

const LEADING_CD = /^\s*cd\s+(?:"[^"]*"|'[^']*'|[^\s;&|]+)\s*(?:&&|;)\s*/;

export function chainingAdvisory(command: string): string {
  const chaining = detectCommandChaining(command);
  if (!chaining.chained) return '';
  const effective = chaining.count - (LEADING_CD.test(command) ? 1 : 0);
  if (effective < CHAIN_NOTE_MIN_COMMANDS) return '';
  return `\n\n[Note: This command chains ${effective} commands via ${chaining.operators.join(', ')}. ` +
    'Consider using separate tool calls for better error handling and readability.]';
}

/** Strip decoration that does not change what a read command does. */
function core(command: string): string {
  let c = command.trim().replace(LEADING_CD, '');
  // output-trimming / stderr-silencing tails that don't change the read intent
  c = c.replace(/\s+2>\s*\/dev\/null/g, '').replace(/\s+2>&1/g, '');
  c = c.replace(/\s*\|\s*(?:head|tail)\s+-n?\s*\d+$/, '').replace(/\s*\|\s*(?:head|tail)\s+-n\s+\d+$/, '');
  return c.trim();
}

/**
 * The dedicated-tool hint for a command that is nothing but a read, or '' otherwise.
 * Deliberately conservative: any pipeline, chain, redirect-to-file, write verb, heredoc
 * or `git`/package-manager command is left alone.
 */
export function dedicatedToolAdvisory(command: string): string {
  const c = core(command);
  if (!c || /[;&|<>`$]|\n/.test(c.replace(/\\\|/g, ''))) return '';
  const verb = c.split(/\s+/)[0]!.replace(/^.*\//, '');
  if (verb === 'sed' && !/\s-n\b/.test(c)) return '';
  if (verb === 'sed' && /\s-i\b/.test(c)) return '';
  if (verb === 'cat' || verb === 'head' || verb === 'tail' || verb === 'sed' || verb === 'nl') {
    return '\n\n[Tip: read files with file_read (offset/limit for a range) — it is cheaper, cached and never needs approval.]';
  }
  if (verb === 'grep' || verb === 'rg' || verb === 'egrep' || verb === 'ag') {
    return '\n\n[Tip: search with the grep tool instead of shell grep/rg — structured, cached and never needs approval.]';
  }
  if (verb === 'ls' || verb === 'find' || verb === 'tree') {
    return '\n\n[Tip: list/find files with the glob tool instead of ls/find — it never needs approval.]';
  }
  return '';
}
