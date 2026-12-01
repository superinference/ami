import test from 'node:test';
import assert from 'node:assert/strict';
import {
  findOverlyBroadBashPermissions,
  isOverlyBroadBashAllowRule,
  commandHasDangerousRemoval,
} from '../src/permissions';

test('isOverlyBroadBashAllowRule flags pattern-less bash allow', () => {
  assert.equal(
    isOverlyBroadBashAllowRule({ tool: 'bash', action: 'allow', pattern: undefined }),
    true,
  );
  assert.equal(
    isOverlyBroadBashAllowRule({ tool: 'bash', action: 'allow', pattern: 'git status' }),
    false,
  );
});

test('findOverlyBroadBashPermissions lists persisted and cliArg hits', () => {
  const hits = findOverlyBroadBashPermissions(
    [{ tool: 'bash', action: 'allow', pattern: '*' }],
    ['bash(*)'],
  );
  assert.equal(hits.length, 2);
  assert.equal(hits[1]?.source, 'cliArg');
});

test('commandHasDangerousRemoval catches rm -rf ~', () => {
  assert.equal(commandHasDangerousRemoval('rm -rf ~'), true);
  assert.equal(commandHasDangerousRemoval('rm ./tmp/foo'), false);
});