/**
 * Coverage for bash.ts split extractions (subprocess env, description, format output).
 * Imports the new modules directly so the ESM coverage harness measures them.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  resolveBashMaxOutput,
  resolveBackgroundTimeoutMs,
  sanitizeEnvForSubprocess,
  buildSubprocessEnv,
  BASH_MAX_OUTPUT_UPPER_LIMIT,
} from '../src/tools/bash-subprocess-env';
import { buildBashDescription } from '../src/tools/bash-description';
import { formatOutput, formatTimeoutBackgroundOutput } from '../src/tools/bash-format-output';
import type { ToolContext } from '../src/types';

describe('bash split wave — subprocess env chunk', () => {
  const saved = process.env.BASH_MAX_OUTPUT_LENGTH;

  afterEach(() => {
    if (saved === undefined) delete process.env.BASH_MAX_OUTPUT_LENGTH;
    else process.env.BASH_MAX_OUTPUT_LENGTH = saved;
  });

  it('resolveBashMaxOutput honors the upper ceiling', () => {
    process.env.BASH_MAX_OUTPUT_LENGTH = String(BASH_MAX_OUTPUT_UPPER_LIMIT + 99);
    assert.equal(resolveBashMaxOutput(), BASH_MAX_OUTPUT_UPPER_LIMIT);
  });

  it('resolveBackgroundTimeoutMs rejects a non-positive env knob', () => {
    const prev = process.env.SUPERINFERENCE_BACKGROUND_COMMAND_TIMEOUT_MS;
    process.env.SUPERINFERENCE_BACKGROUND_COMMAND_TIMEOUT_MS = '-1';
    assert.ok(resolveBackgroundTimeoutMs(undefined) > 0);
    if (prev === undefined) delete process.env.SUPERINFERENCE_BACKGROUND_COMMAND_TIMEOUT_MS;
    else process.env.SUPERINFERENCE_BACKGROUND_COMMAND_TIMEOUT_MS = prev;
  });

  it('sanitizeEnvForSubprocess strips INPUT_ duplicates of a secret', () => {
    const out = sanitizeEnvForSubprocess({
      PATH: '/bin',
      INPUT_ANTHROPIC_API_KEY: 'leak',
      ANTHROPIC_API_KEY: 'leak',
    });
    assert.equal(out.PATH, '/bin');
    assert.ok(!('ANTHROPIC_API_KEY' in out));
    assert.ok(!('INPUT_ANTHROPIC_API_KEY' in out));
  });

  it('buildSubprocessEnv merges skill env without clobbering PATH wiring', () => {
    const ctx: ToolContext = {
      cwd: process.cwd(),
      abortSignal: new AbortController().signal,
      sessionId: 'wave-cov-session',
      skillEnv: { AMI_SKILL_DIR: '/tmp/skill-x' },
    };
    const env = buildSubprocessEnv(ctx);
    assert.match(env.PATH ?? '', /\/tmp\/skill-x/);
    assert.equal(env.NO_COLOR, '1');
  });
});

describe('bash split wave — description chunk', () => {
  it('buildBashDescription surfaces truncation when git/background sections enabled', () => {
    const d = buildBashDescription(false, false);
    assert.match(d, /BASH_MAX_OUTPUT_LENGTH/);
    assert.match(d, /git_commit tool/);
    assert.match(d, /run_in_background/);
  });

  it('buildBashDescription drops git + background clauses when disabled', () => {
    const d = buildBashDescription(true, true);
    assert.ok(!d.includes('git_commit tool'));
    assert.ok(!d.includes('run_in_background: true'));
  });
});

describe('bash split wave — format output chunk', () => {
  it('formatOutput labels stderr when stdout is present', () => {
    const out = formatOutput('ok', 'warn', 1);
    assert.match(out, /\[stderr\]/);
    assert.match(out, /Exit code: 1/);
  });

  it('formatTimeoutBackgroundOutput includes partial capture', () => {
    const out = formatTimeoutBackgroundOutput('partial', '', 5000, 'task-1');
    assert.match(out, /\[output so far\]/);
    assert.match(out, /partial/);
  });
});