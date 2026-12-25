import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { extractBaseCommands } from '../src/permissions-bash-decompose-prefix';
import { describeRule } from '../src/permissions-get-skill-scope-rule';
import { isScriptOneLinerSafe, validateTypedCommandFlags } from '../src/permissions-contains-shell-substitution';
import type { PermissionRule } from '../src/permissions';
import type { SafeCommandFlagDef } from '../src/permissions-permission-verdict';

describe('permissions helper edges', () => {
  it('extractBaseCommands skips a value-taking wrapper flag operand', () => {
    const cmds = extractBaseCommands('timeout -s KILL 5 rm x');
    assert.ok(cmds.includes('rm'), JSON.stringify(cmds));
    assert.ok(!cmds.includes('KILL'));
  });
  it('describeRule renders a prompt rule as its description', () => {
    const s = describeRule({ tool: 'bash', action: 'allow', pattern: 'prompt: run the tests' } as PermissionRule);
    assert.equal(s, 'Allow bash commands described as "run the tests"');
  });
  it('isScriptOneLinerSafe refuses an unknown language', () => {
    assert.equal(isScriptOneLinerSafe('lua', 'print(1)'), false);
  });
  it('validateTypedCommandFlags accepts clustered no-arg short flags and unknown lenient flags', () => {
    const def = { argTypes: { '-a': 'none', '-b': 'none' }, blocked: new Set<string>(), allowed: new Set<string>(), strict: false } as unknown as SafeCommandFlagDef;
    assert.equal(validateTypedCommandFlags(def, ['-ab', 'file']), true);
    assert.equal(validateTypedCommandFlags(def, ['-az']), false);
    assert.equal(validateTypedCommandFlags(def, ['--other']), true);
  });
});
