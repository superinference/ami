import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import {
  resetAgentRegistry,
  recordAgentMeta,
  getAgentMeta,
  getAgentByName,
  getAgentNameById,
  resolveAgentLabel,
  resolveResumeTarget,
  uniqueAgentName,
  agentNameRegistry,
  agentSessionRegistry,
} from '../src/tools/task-agent-registry';

describe('task-agent-registry — label + resume resolution', () => {
  beforeEach(() => resetAgentRegistry());

  it('resolveAgentLabel prefers registered name over description/prompt', () => {
    agentNameRegistry.set('scout', 'agent-9');
    assert.equal(resolveAgentLabel({ taskId: 'agent-9', description: 'Find bugs', prompt: 'long prompt' }), 'scout');
    assert.equal(resolveAgentLabel({ description: '  Audit  ', prompt: 'ignored' }), 'Audit');
    assert.equal(resolveAgentLabel({ prompt: '  investigate auth  ' }), '  investigate auth  ');
    assert.equal(resolveAgentLabel({}), 'agent');
  });

  it('resolveResumeTarget resolves by name, task id, or raw session id', () => {
    agentNameRegistry.set('worker', 'agent-1');
    agentSessionRegistry.set('agent-1', 'sess-abc');
    assert.deepEqual(resolveResumeTarget('worker'), { sessionId: 'sess-abc', cwd: undefined, resolvedId: 'agent-1' });
    assert.deepEqual(resolveResumeTarget('agent-1'), { sessionId: 'sess-abc', cwd: undefined, resolvedId: 'agent-1' });
    assert.deepEqual(resolveResumeTarget('sess-abc'), { sessionId: 'sess-abc', cwd: undefined, resolvedId: 'agent-1' });
    assert.equal(resolveResumeTarget('missing'), undefined);
  });

  it('recordAgentMeta stores only defined fields', () => {
    recordAgentMeta('agent-2', { agentType: 'explore', permissionMode: 'plan' });
    assert.deepEqual(getAgentMeta('agent-2'), { agentType: 'explore', permissionMode: 'plan' });
    recordAgentMeta('agent-2', { description: 'Run scout' });
    assert.deepEqual(getAgentMeta('agent-2'), { description: 'Run scout' });
  });

  it('uniqueAgentName reclaims a terminal holder', () => {
    agentNameRegistry.set('scout', 'agent-old');
    assert.equal(uniqueAgentName('scout', () => true), 'scout');
    agentNameRegistry.set('scout', 'agent-live');
    assert.equal(uniqueAgentName('scout', () => false), 'scout-2');
  });

  it('getAgentByName / getAgentNameById are inverses for a registration', () => {
    agentNameRegistry.set('a', 'id-1');
    assert.equal(getAgentByName('a'), 'id-1');
    assert.equal(getAgentNameById('id-1'), 'a');
  });
});
