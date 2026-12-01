import test from 'node:test';
import assert from 'node:assert/strict';
import {
  getDestructiveCommandWarning,
  validateCommandFlags,
  SAFE_PREFIXES,
} from '../src/permissions-safe-command-catalog';
import { getDefaultPermissionPatterns } from '../src/permissions';

test('validateCommandFlags fail-closed blocks hostname set flags', () => {
  assert.equal(validateCommandFlags('hostname', ['-b']), false);
  assert.equal(validateCommandFlags('hostname', ['-f']), true);
});

test('getDestructiveCommandWarning surfaces rm notes', () => {
  assert.match(getDestructiveCommandWarning('rm -rf foo') ?? '', /remove files/i);
  assert.equal(getDestructiveCommandWarning('git status'), null);
});

test('SAFE_PREFIXES includes git status', () => {
  assert.ok(SAFE_PREFIXES.has('git status'));
});

test('getDefaultPermissionPatterns pulls auto-allow list from catalog SAFE_COMMANDS', () => {
  const d = getDefaultPermissionPatterns();
  assert.ok(d.autoAllowBashCommands.includes('ls'));
  assert.ok(d.destructiveCommands.includes('rm'));
});