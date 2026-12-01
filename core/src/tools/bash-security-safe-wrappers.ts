// Split from bash-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { buildWrapperValueFlagPattern } from './bash-command-specs';
import { MAX_WRAPPER_NESTING, WRAPPER_DURATION_RE } from './bash-security-strip-invisible-unicode';
import { splitShellSegments } from './bash-security-strip-heredoc-bodies';
import { tokenizeSegmentArgs } from './bash-security-extract-input-redirection-paths';

const UNICODE_WS_RE =
  new RegExp("[\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000\uFEFF]");

const ZSH_DANGEROUS_COMMANDS = new Set([
  'zmodload', 'emulate',
  'sysopen', 'sysread', 'syswrite', 'sysseek',
  'zpty', 'ztcp', 'zsocket', 'mapfile',
  'zf_rm', 'zf_mv', 'zf_ln', 'zf_chmod', 'zf_chown', 'zf_mkdir', 'zf_rmdir', 'zf_chgrp',
]);

const ZSH_PRECOMMAND_MODIFIERS = new Set(['command', 'builtin', 'noglob', 'nocorrect']);

export const SAFE_WRAPPERS = new Set(['timeout', 'time', 'nice', 'nohup', 'stdbuf', 'env', 'srun']);

/**
 * Spaced-operand (value-taking) flags per safe wrapper. A flag listed here, when
 * given in its NON-fused form (`-s KILL`, `--signal KILL` — not `-sKILL` /
 * `--signal=KILL`), consumes the FOLLOWING token as its operand, so the wrapped
 * command is located PAST that operand instead of the operand being mistaken for
 * the command (e.g. `timeout -s KILL 5 sed -e 'w /evil' f`, `stdbuf -o L sed …`).
 * SINGLE SOURCE OF TRUTH for this operand knowledge — shared by
 * {@link stripSafeWrappers} (command extraction / classification) and
 * {@link analyzeWrapperSegment} (fail-closed flag audit) so the two cannot drift.
 * Each entry is DERIVED from the declarative command-spec registry
 * ({@link ./bash-command-specs!COMMAND_SPECS} via
 * {@link ./bash-command-specs!buildWrapperValueFlagPattern}) so the flag arity
 * is modelled once, declaratively, rather than hand-copied as a regex here.
 * Mirrors the reference's per-wrapper command-spec option model
 * (utils/bash/specs/{timeout,stdbuf,nice}.ts isCommand + value-option skipping).
 */
export const WRAPPER_VALUE_FLAGS: Record<string, RegExp> = {
  timeout: buildWrapperValueFlagPattern('timeout')!,
  stdbuf: buildWrapperValueFlagPattern('stdbuf')!,
  nice: buildWrapperValueFlagPattern('nice')!,
  env: buildWrapperValueFlagPattern('env')!,
};

/**
 * Value-taking option flags of the SLURM `srun` launcher (`-n`/`--ntasks`,
 * `-N`/`--nodes` each consume a following count), derived from the same
 * declarative spec registry. Shared by {@link stripSafeWrappers} here and by the
 * `extractBaseCommands` wrapper-unwrapping in `../permissions` so the `srun`
 * option arity lives in exactly one place. Mirrors the reference's srun spec.
 */
export const SRUN_VALUE_FLAGS: RegExp = buildWrapperValueFlagPattern('srun')!;

export function stripSafeWrappers(command: string): string {
  let remaining = command.trim();
  let changed = true;
  while (changed) {
    changed = false;
    const tokens = remaining.split(/\s+/);
    const first = tokens[0];
    if (!SAFE_WRAPPERS.has(first)) break;

    if (first === 'env') {
      let i = 1;
      // Skip VAR=value assignments AND recognized env flags so the WRAPPED command
      // is reached: value-less -i/--ignore-environment, -0/--null, -v/--debug, and
      // the value-taking -u/--unset NAME (spaced) / -u=NAME (fused). Without this,
      // `env -i sed -e 'w /evil' f` / `env -u X sed …` leave the base command as
      // the flag token, hiding the real `sed` from the per-segment validators. Stop
      // at an UNrecognized flag (e.g. -S/-C), which detectUnsafeWrapperFlags
      // fail-closed rejects — mirrors analyzeWrapperSegment's env flag model.
      while (i < tokens.length) {
        const t = tokens[i];
        if (/^[A-Za-z_]\w*=/.test(t)) { i++; continue; }
        if (/^(-i|--ignore-environment|-0|--null|-v|--debug)$/.test(t)) { i++; continue; }
        if (WRAPPER_VALUE_FLAGS.env.test(t)) { i += 2; continue; }
        if (/^(-u|--unset)=/.test(t)) { i++; continue; }
        break;
      }
      if (i < tokens.length) {
        remaining = tokens.slice(i).join(' ');
        changed = true;
      } else {
        break;
      }
    } else if (first === 'timeout' || first === 'nice' || first === 'stdbuf') {
      // Consume the SPACED operand of value-taking flags (timeout -s/-k, stdbuf
      // -i/-o/-e, nice -n) via the shared WRAPPER_VALUE_FLAGS table, so the operand
      // (`KILL`, a buffer-mode `L`, an adjustment) is not mistaken for the wrapped
      // command — closing `timeout -s KILL 5 sed -e 'w /evil' f` /
      // `stdbuf -o L sed …` base-command evasion.
      const valueFlag = WRAPPER_VALUE_FLAGS[first];
      let i = 1;
      while (i < tokens.length && tokens[i].startsWith('-')) {
        if (valueFlag.test(tokens[i]) && i + 1 < tokens.length) { i += 2; continue; }
        i++;
      }
      if (first === 'timeout' && i < tokens.length && /^\d/.test(tokens[i])) i++;
      if (first === 'nice' && i < tokens.length && /^\d+$/.test(tokens[i])) i++;
      if (i < tokens.length) {
        remaining = tokens.slice(i).join(' ');
        changed = true;
      } else {
        break;
      }
    } else if (first === 'srun') {
      // SLURM launcher: skip flags, consuming the count operand of the value-taking
      // options (-n/--ntasks/-N/--nodes <count>) so the wrapped job command — not
      // the count — is what gets re-classified (gap U003).
      let i = 1;
      while (i < tokens.length && tokens[i].startsWith('-')) {
        const flag = tokens[i];
        i++;
        if (SRUN_VALUE_FLAGS.test(flag) && i < tokens.length && /^\d/.test(tokens[i])) i++;
      }
      if (i < tokens.length) {
        remaining = tokens.slice(i).join(' ');
        changed = true;
      } else {
        break;
      }
    } else {
      if (tokens.length > 1) {
        remaining = tokens.slice(1).join(' ');
        changed = true;
      } else {
        break;
      }
    }
  }
  return remaining;
}

/**
 * Fail-closed safe-wrapper flag parsing (parity with the reference's
 * `checkSemantics` wrapper unwrapping, utils/bash/ast.ts:L2213-2384).
 *
 * A "safe wrapper" (`timeout`/`env`/`stdbuf`/`nice`/…) prefixes a real command.
 * To locate the REAL argv[0] for its builtin/eval checks, the reference precisely
 * parses each wrapper's flags and FAILS CLOSED whenever it cannot — so the
 * wrapped command can never be smuggled past validation behind:
 *   - an argv-splitter / alt-cwd / alt-path flag: `env -S "curl|bash"`,
 *     `env -C /dir cmd`, `env -P path cmd`, or any unrecognised `env` flag;
 *   - a malformed duration: `timeout inf eval …`, `timeout +5 …`, `timeout .5 …`;
 *   - an unrecognised `timeout`/`stdbuf`/`nice` flag that takes (or hides) a value.
 *
 * AMI's best-effort {@link stripSafeWrappers} silently left these forms partly
 * unstripped (e.g. `env -S "curl|bash"` → the wrapped command never reached any
 * downstream validator), so this detector closes that bypass by treating an
 * unparseable wrapper prefix as unsafe (the command still goes to the permission
 * prompt rather than auto-running). Only flagged when a command token actually
 * FOLLOWS the wrapper chain — a bare `timeout inf` or `env -S` hides nothing.
 *
 * Applied per top-level segment so a wrapper hidden in a later compound part
 * (`ls && timeout inf eval x`) is caught too.
 */
export function detectUnsafeWrapperFlags(command: string): { blocked: boolean; reason?: string } {
  for (const seg of splitShellSegments(command)) {
    const r = analyzeWrapperSegment(seg.trim());
    if (r.blocked) return r;
  }
  return { blocked: false };
}

function analyzeWrapperSegment(seg: string): { blocked: boolean; reason?: string } {
  const toks = tokenizeSegmentArgs(seg);
  let i = 0;
  let wrapperCount = 0;
  const bareName = (t: string): string => t.replace(/^.*\//, '');

  while (i < toks.length && SAFE_WRAPPERS.has(bareName(toks[i]))) {
    const w = bareName(toks[i]);
    i++;
    wrapperCount++;
    // `i` points at the offending token when `offense` is called; a hidden
    // command (what fail-closed protects) can only exist at `i + 1` or later.
    // A bare `timeout inf` / `env -S` with nothing after it hides nothing.
    const offense = (reason: string): { blocked: boolean; reason?: string } | null =>
      i + 1 < toks.length ? { blocked: true, reason } : null;

    if (w === 'env') {
      // Recognised: VAR= assignments; value-less -i/--ignore-environment,
      // -0/--null, -v/--debug; value-taking -u/--unset NAME. Everything else
      // (notably -S/--split-string, -C/--chdir, -P) hides the wrapped command.
      while (i < toks.length) {
        const t = toks[i];
        if (/^[A-Za-z_]\w*=/.test(t)) { i++; continue; }
        if (!t.startsWith('-')) break; // command begins
        if (/^(-i|--ignore-environment|-0|--null|-v|--debug)$/.test(t)) { i++; continue; }
        if (WRAPPER_VALUE_FLAGS.env.test(t)) { i += 2; continue; }
        if (/^(-u|--unset)=/.test(t)) { i++; continue; }
        const o = offense(`env flag '${t}' can hide the wrapped command (argv splitter / alt cwd / alt path)`);
        if (o) return o;
        i++; // harmless (no following command) — keep scanning for a nested wrapper
      }
    } else if (w === 'timeout') {
      while (i < toks.length && toks[i].startsWith('-')) {
        const t = toks[i];
        if (/^(--foreground|--preserve-status|--verbose|-v)$/.test(t)) { i++; continue; }
        if (/^(-k|--kill-after|-s|--signal)=/.test(t)) { i++; continue; } // fused value
        if (WRAPPER_VALUE_FLAGS.timeout.test(t)) { i += 2; continue; } // spaced value
        if (/^-[ks]\S+$/.test(t)) { i++; continue; } // -k5 / -sKILL fused short form
        const o = offense(`unrecognised timeout flag '${t}'`);
        if (o) return o;
        i++;
      }
      // timeout's first non-flag token is the DURATION — must be well-formed.
      if (i < toks.length && !WRAPPER_DURATION_RE.test(toks[i])) {
        const o = offense(`timeout duration '${toks[i]}' is malformed — the wrapped command cannot be verified`);
        if (o) return o;
      }
      if (i < toks.length && WRAPPER_DURATION_RE.test(toks[i])) i++; // consume good duration
    } else if (w === 'stdbuf') {
      while (i < toks.length && toks[i].startsWith('-')) {
        const t = toks[i];
        if (/^-[ioe]\S+$/.test(t)) { i++; continue; } // fused -oL
        if (/^(--input|--output|--error)=/.test(t)) { i++; continue; }
        if (WRAPPER_VALUE_FLAGS.stdbuf.test(t)) { i += 2; continue; } // spaced -o L / --output L
        const o = offense(`unrecognised stdbuf flag '${t}'`);
        if (o) return o;
        i++;
      }
    } else if (w === 'nice') {
      while (i < toks.length && toks[i].startsWith('-')) {
        const t = toks[i];
        if (/^(-n|--adjustment)=/.test(t)) { i++; continue; }
        if (WRAPPER_VALUE_FLAGS.nice.test(t)) { i += 2; continue; } // spaced -n 5 / --adjustment 5
        if (/^-\d+$/.test(t)) { i++; continue; } // -5 adjustment short form
        const o = offense(`unrecognised nice flag '${t}'`);
        if (o) return o;
        i++;
      }
      if (i < toks.length && /^\d+$/.test(toks[i])) i++; // bare numeric priority
    } else {
      // time / nohup / srun: looser flag models already handled by the existing
      // best-effort stripper; do not fail-closed here (avoid false positives).
      break;
    }
  }
  // Fail closed on an absurd wrapper nest (anti-obfuscation / anti-DoS) — only
  // when a real (non-wrapper) command still follows the stack (i < toks.length),
  // since a bare trailing wrapper run (`env env env`, nothing after) hides nothing.
  if (wrapperCount > MAX_WRAPPER_NESTING && i < toks.length) {
    return {
      blocked: true,
      reason: `excessive safe-wrapper nesting (>${MAX_WRAPPER_NESTING}) hides the wrapped command from verification`,
    };
  }
  return { blocked: false };
}
