import { mergeInstalledModelFacts } from '../src/model-facts';
import { replaceCatalogModelMakers } from '../src/catalog-model-maker';
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import '../src/permissions';
import { webSearchTool, resolveQueryList } from '../src/tools/web-search';
import { advisorTool, resolveAdvisorModel } from '../src/tools/advisor';
import { availableAgentTypeNames, ensureRequiredMcpServersReady } from '../src/tools/task-ensure-required-mcp-servers-ready';
import { toolSearchTool } from '../src/tools/tool-search';
import type { ToolContext } from '../src/types';

const context = (extra: Record<string, unknown>) => ({ cwd: '/', abortSignal: new AbortController().signal, ...extra }) as unknown as ToolContext;

describe('multi-query search report', () => {
  const page = '<div class="result"><a class="result__a" href="https://example.test/a">A title</a><a class="result__snippet">s</a></div>';

  it('keeps only usable extra queries', () => {
    assert.deepEqual(resolveQueryList('first', [3, 'x', 'first', 'second']), ['first', 'second']);
  });

  it('counts one success beside an aborted query', async () => {
    const hooks = {
      searchUrl: (q: string) => `https://search.example.test/?q=${encodeURIComponent(q)}`,
      validateUrlSafety: async () => ({ resolvedIP: '203.0.113.1' }),
      httpGet: async (url: string) => {
        if (url.includes('second')) throw new Error('Aborted');
        return { statusCode: 200, headers: {}, body: page };
      },
    };
    const result = await webSearchTool.execute({ query: 'first', queries: ['second'] }, context({ _webSearchHooks: hooks }));
    assert.match(result.output, /Did 1 search \(2 queries\) in \d+ms/);
    assert.match(result.output, /search aborted/);
  });
});

describe('reviewer preconditions', () => {
  it('recognises hosted model names and needs history to review', async () => {
    // An Anthropic model served by a gateway is still Anthropic's: its catalog row says so.
    mergeInstalledModelFacts({ 'zeta-anthropic-row': { provider: 'anthropic' } } as never);
    replaceCatalogModelMakers({ anthropic: 'anthropic' }, []);
    assert.notEqual(resolveAdvisorModel({ provider: 'openrouter', model: 'zeta-anthropic-row' } as never, {}), 'zeta-anthropic-row');
    // A family word in an unlisted id decides nothing.
    assert.equal(resolveAdvisorModel({ provider: 'openrouter', model: 'claude-x' } as never, {}), 'claude-x');
    assert.equal(resolveAdvisorModel({ provider: 'openai' } as never, {}), undefined);
    const result = await advisorTool.execute({}, context({ _providerConfig: { provider: 'openai', model: 'm', apiKey: 'k' } }));
    assert.match(result.output, /no conversation history/);
  });
});

describe('agent prerequisites', () => {
  it('lists distinct agent names and tolerates a broken manager', () => {
    const listAgents = () => [null, { name: 3 }, { name: ' b ' }, { name: 'a' }, { name: 'b' }];
    assert.deepEqual(availableAgentTypeNames(context({ _skillManager: { listAgents } })), ['a', 'b']);
    assert.deepEqual(availableAgentTypeNames(context({ _skillManager: { listAgents: () => { throw new Error('x'); } } })), []);
  });

  it('stops waiting once nothing is pending any more', async () => {
    const states = [{ srv: 'pending' }, {}];
    let clock = 0;
    const result = await ensureRequiredMcpServersReady(['srv'], () => (states.shift() ?? {}) as Record<string, string>, 'agent', { sleep: async () => {}, now: () => (clock += 1) });
    assert.equal(result.ready, false);
  });
});

describe('capability search rendering', () => {
  it('handles skills with long or missing descriptions', async () => {
    const skills = [
      { name: 'zzquery-long', description: 'zzquery '.repeat(30), content: '' },
      { name: 'zzquery-bare', content: '' },
    ];
    const result = await toolSearchTool.execute({ query: 'zzquery' }, context({ _skillManager: { listSkills: () => skills, getSkills: () => skills, getUserInvocableSkills: () => skills, getModelInvocableSkills: () => skills } }));
    assert.match(result.output, /zzquery-bare/);
    assert.match(result.output, /\.\.\./);
  });
});
