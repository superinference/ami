import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  normalizeToolName,
  permissionRuleValueFromString,
  validatePermissionRule,
  filterInvalidPermissionRules,
  stripEnvVarPrefix,
} from '../src/permissions';

describe('permissions-bash-rule-validation', () => {
  it('normalizeToolName maps legacy spellings to canonical AMI names', () => {
    assert.equal(normalizeToolName('Bash'), 'bash');
    assert.equal(normalizeToolName('Read'), 'file_read');
    assert.equal(normalizeToolName('custom_tool'), 'custom_tool');
  });

  it('permissionRuleValueFromString parses tool-wide and content rules', () => {
    assert.deepEqual(permissionRuleValueFromString('bash'), { toolName: 'bash' });
    assert.deepEqual(permissionRuleValueFromString('bash(git status)'), {
      toolName: 'bash',
      ruleContent: 'git status',
    });
  });

  it('filterInvalidPermissionRules drops invalid entries with warnings', () => {
    const { kept, warnings } = filterInvalidPermissionRules(['bash(:*)', 'bash(git:*)', 42]);
    assert.deepEqual(kept, ['bash(git:*)']);
    assert.equal(warnings.length, 2);
    assert.match(warnings[0]!, /Invalid permission rule/);
    assert.match(warnings[1]!, /Non-string/);
  });

  it('validatePermissionRule rejects empty input', () => {
    const r = validatePermissionRule('   ');
    assert.equal(r.valid, false);
    assert.match(r.error ?? '', /empty/i);
  });

  it('stripEnvVarPrefix safe-only preserves unsafe env assignments', () => {
    assert.equal(stripEnvVarPrefix('LD_PRELOAD=x curl example.com', true), 'LD_PRELOAD=x curl example.com');
    assert.equal(stripEnvVarPrefix('NODE_ENV=test npm test', true), 'npm test');
  });
});
