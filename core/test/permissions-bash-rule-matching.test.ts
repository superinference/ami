import test from 'node:test';
import assert from 'node:assert/strict';
import {
  wildcardMatch,
  matchBashPattern,
  validatePermissionRule,
  bashCommandArgLeaksValue,
  stripEnvVarPrefix,
} from '../src/permissions';

test('wildcardMatch treats * as match-all', () => {
  assert.equal(wildcardMatch('*', 'git status'), true);
  assert.equal(wildcardMatch('git *', 'git status'), true);
  assert.equal(wildcardMatch('npm *', 'git status'), false);
});

test('matchBashPattern allow requires every compound sub-command', () => {
  assert.equal(matchBashPattern('git status', 'git status && git status', 'allow'), true);
  assert.equal(matchBashPattern('git status', 'git status && rm -rf /', 'allow'), false);
});

test('validatePermissionRule rejects empty bash :* prefix', () => {
  const r = validatePermissionRule('bash(:*)');
  assert.equal(r.valid, false);
  assert.match(r.error ?? '', /empty/i);
});

test('bashCommandArgLeaksValue flags secret env in args', () => {
  assert.equal(bashCommandArgLeaksValue('echo $ANTHROPIC_API_KEY'), true);
  assert.equal(bashCommandArgLeaksValue('echo $NODE_ENV'), false);
});

test('stripEnvVarPrefix safe-only keeps unsafe env assignment', () => {
  assert.equal(stripEnvVarPrefix('PATH=/evil git status', true), 'PATH=/evil git status');
  assert.equal(stripEnvVarPrefix('NODE_ENV=prod git status', true), 'git status');
});
