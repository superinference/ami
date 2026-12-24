import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  resolveAgentModelDisplay, formatAgentSkillsList, requiredMcpServerReadiness,
  classifyAgentMcpServerSpecs, scopedToolAllowRules, isBashToolAllowRule,
  allowlistGrantsBash, mcpToolNamespacePrefix,
} from '../src/skills-classify-agent-mcp-server-specs';

describe('skills-classify-agent-mcp-server-specs', () => {
  it('resolveAgentModelDisplay', () => {
    assert.equal(resolveAgentModelDisplay({ model: ' m ' }), 'm');
    assert.equal(resolveAgentModelDisplay({ model: 'inherit' }), 'inherit');
    assert.equal(resolveAgentModelDisplay({}, ' d '), 'd');
    assert.equal(resolveAgentModelDisplay({ model: ' ' }, ' '), undefined);
    assert.equal(resolveAgentModelDisplay({}), undefined);
  });

  it('formatAgentSkillsList', () => {
    assert.equal(formatAgentSkillsList(undefined), '');
    assert.equal(formatAgentSkillsList([]), '');
    assert.equal(formatAgentSkillsList(['a', 'b']), 'a, b');
    assert.equal(formatAgentSkillsList(Array(11).fill('x')), '11 skills');
  });

  it('requiredMcpServerReadiness', () => {
    assert.equal(requiredMcpServerReadiness(undefined, {}).ready, true);
    const r = requiredMcpServerReadiness(['Git', 'db', 'web', 'none'], {
      github: 'connected', db1: 'failed', db2: 'failed', web: 'connecting',
    });
    assert.deepEqual(r, { ready: false, pending: ['web'], failed: ['db'], missing: ['none'] });
    assert.equal(requiredMcpServerReadiness(['git'], { git: 'connected' }).ready, true);
  });

  it('classifyAgentMcpServerSpecs', () => {
    assert.deepEqual(classifyAgentMcpServerSpecs(undefined), { referenced: [], inline: [], invalid: [] });
    const cfg = { command: 'x' } as never;
    const cfg2 = { command: 'y' } as never;
    const r = classifyAgentMcpServerSpecs([
      'a', 'a', ' ', null as never, [] as never, {} as never, { ' ': cfg } as never,
      { s: 5 } as never, { s: null } as never, { s: [] } as never, { s: cfg }, { s: cfg2 }, { t: cfg },
    ]);
    assert.deepEqual(r.referenced, ['a']);
    assert.deepEqual(r.inline, [{ name: 's', config: cfg2 }, { name: 't', config: cfg }]);
    assert.equal(r.invalid.length, 8);
    const m = classifyAgentMcpServerSpecs({ s: cfg });
    assert.deepEqual(m.inline, [{ name: 's', config: cfg }]);
  });

  it('scopedToolAllowRules', () => {
    assert.deepEqual(scopedToolAllowRules(undefined), []);
    assert.deepEqual(scopedToolAllowRules([]), []);
    const rules = scopedToolAllowRules(
      [5 as never, 'bash', '(x)', 'bash(x', ' (y)', 'bash(*)', 'bash( )', 'Bash(git *)', 'Bash(git *)', 'read(/a)'],
      (n) => n.toLowerCase(),
    );
    assert.deepEqual(rules, [
      { tool: 'bash', pattern: 'git *', action: 'allow' },
      { tool: 'read', pattern: '/a', action: 'allow' },
    ]);
    assert.equal(scopedToolAllowRules(['X(y)'])[0]!.tool, 'X');
  });

  it('bash allow helpers + prefix', () => {
    assert.equal(isBashToolAllowRule(1), false);
    assert.equal(isBashToolAllowRule(' Bash(ls)'), true);
    assert.equal(isBashToolAllowRule('bashful'), false);
    assert.equal(allowlistGrantsBash(undefined), false);
    assert.equal(allowlistGrantsBash([]), false);
    assert.equal(allowlistGrantsBash(['read', 'bash']), true);
    assert.equal(mcpToolNamespacePrefix('s'), 'mcp__s__');
  });
});
