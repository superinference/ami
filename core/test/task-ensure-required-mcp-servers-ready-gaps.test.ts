import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  availableAgentTypeNames, connectedMcpServerNames, defaultMcpGateSleep, providerServesFamilyAliases,
  defaultSubagentModelFallback, defaultExploreModel,
} from '../src/tools/task-ensure-required-mcp-servers-ready';
import type { ToolContext } from '../src/types';

const ctx = (o: Record<string, unknown>) => ({ cwd: '/', ...o }) as unknown as ToolContext;

describe('task-ensure-required-mcp-servers-ready edge paths', () => {
  it('availableAgentTypeNames degrades to [] when listAgents throws', () => {
    assert.deepEqual(availableAgentTypeNames(ctx({ _skillManager: { listAgents: () => { throw new Error('x'); } } })), []);
  });
  it('connectedMcpServerNames degrades to [] when listAllServers throws', () => {
    assert.deepEqual(connectedMcpServerNames(ctx({ _mcpManager: { listAllServers: () => { throw new Error('x'); } } })), []);
  });
  it('defaultMcpGateSleep resolves after the delay', async () => {
    const t = Date.now();
    await defaultMcpGateSleep(5);
    assert.ok(Date.now() - t >= 4);
  });
  it('providerServesFamilyAliases with no parent model', () => {
    assert.equal(providerServesFamilyAliases('openai', undefined), false);
    assert.equal(providerServesFamilyAliases('anthropic', undefined), true);
  });
  it('defaultSubagentModelFallback trims and falls back for undefined', () => {
    assert.equal(defaultSubagentModelFallback(' m ', {} as never), 'm');
    assert.equal(typeof defaultSubagentModelFallback(undefined, { model: 'x', baseUrl: 'http://h' } as never), 'string');
  });
  it('defaultExploreModel keeps an unknown override verbatim', () => {
    assert.equal(defaultExploreModel(undefined, { AMI_EXPLORE_MODEL: 'my-custom-model-zz' }), 'my-custom-model-zz');
  });
});

describe('resolveAgentProjectContext when the instruction read throws', () => {
  it('returns an empty context', async () => {
    const { mock } = await import('node:test');
    const { MemoryManager } = await import('../src/memory');
    const { resolveAgentProjectContext } = await import('../src/tools/task-ensure-required-mcp-servers-ready');
    const m = mock.method(MemoryManager.prototype, 'loadProjectInstructions', () => { throw new Error('io'); });
    try {
      assert.equal(resolveAgentProjectContext('/', false), '');
    } finally {
      m.mock.restore();
    }
  });
});

describe('ensureRequiredMcpServersReady error lists connected servers sorted', () => {
  it('sorts several connected servers in the message', async () => {
    const { ensureRequiredMcpServersReady } = await import('../src/tools/task-ensure-required-mcp-servers-ready');
    const r = await ensureRequiredMcpServersReady(['needed'], () => ({ zeta: 'connected', alpha: 'connected' }), 'a');
    assert.equal(r.ready, false);
    assert.match((r as { error: string }).error, /Connected MCP servers: alpha, zeta\./);
  });
});
