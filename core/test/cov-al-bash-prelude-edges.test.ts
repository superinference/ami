// bash preflight + sleep detection edge arms. Pure checks: no command runs.
import { it } from 'node:test';
import assert from 'node:assert/strict';
import { bashPreflightBlock, isSilentBashCommand } from '../src/tools/bash-command-prelude';
import { detectBlockedSleep } from '../src/tools/bash-build-bash-input-schema';
import type { ToolContext } from '../src/types';

const ctx = { cwd: '/nonexistent-cov-al' } as ToolContext;

it('preflight refuses a copy onto a credential path', () => {
  assert.match(bashPreflightBlock('cp a ~/.aws/credentials', ctx) ?? '', /credential path, not allowed/);
});

it('preflight refuses a copy into the session transcript store', () => {
  assert.match(bashPreflightBlock('cp a ~/.ami/sessions/a.jsonl', ctx) ?? '', /session transcript is protected/);
});

it('isSilentBashCommand still classifies segments', () => {
  assert.equal(isSilentBashCommand('mkdir -p x && touch y'), true);
  assert.equal(isSilentBashCommand('cp a b && ls'), false);
});

it('detectBlockedSleep keeps the longest sleep and prints fractions', () => {
  assert.match(detectBlockedSleep('sleep 20; sleep 5', false, false) ?? '', /for 20s/);
  assert.match(detectBlockedSleep('sleep 12.5', false, false) ?? '', /for 12\.5s/);
});
