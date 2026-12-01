import test from 'node:test';
import assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';
import {
  allSegmentsKnown,
  extractBaseCommands,
  getCompoundCommandPrefixes,
  isBareShellPrefix,
  suggestAllowPrefix,
} from '../src/permissions-bash-decompose-prefix';

test('extractBaseCommands unwraps env git invocation', () => {
  const bases = extractBaseCommands('env GIT_DIR=/tmp/x git status');
  assert.ok(bases.some(b => b === 'git' || b.startsWith('git ')));
});

test('allSegmentsKnown accepts an all-safe compound', () => {
  assert.equal(allSegmentsKnown('git status && git diff'), true);
  assert.equal(allSegmentsKnown('git status && docker run img'), false);
});

test('suggestAllowPrefix refuses bare bash root', () => {
  assert.equal(suggestAllowPrefix('bash -c "echo hi"'), null);
  assert.equal(isBareShellPrefix('Bash.EXE'), true);
});

test('getCompoundCommandPrefixes collapses npm workspace compounds', () => {
  const prefixes = getCompoundCommandPrefixes('npm -w pkg run build && npm -w pkg run test');
  assert.deepEqual(prefixes, ['npm run']);
});

test('classifyBashCommand still uses decomposed bases', () => {
  const pm = new PermissionManager();
  assert.equal(pm.classifyBashCommand('git status'), 'safe');
  assert.equal(pm.classifyBashCommand('docker run ubuntu'), 'unsafe');
});