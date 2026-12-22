// Selecting a tool that is already loaded answers in one line instead of sending its schema again, and a fresh
// load says the tool stays loaded. Recorded demos showed models re-selecting git_commit and exit_worktree after
// loading them, because the early "deferred" roster still named them.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { toolSearchTool } from '../src/tools/tool-search';
import type { ToolDefinition, ToolContext } from '../src/types';

const tool = (name: string): ToolDefinition => ({
  name, description: `${name} does a thing`, inputSchema: { type: 'object', properties: {} }, isReadOnly: true,
  execute: async () => ({ output: '', isError: false }),
} as ToolDefinition);

function ctx(): ToolContext {
  const loaded = new Set<string>();
  const tools = [tool('alpha_tool'), tool('beta_tool')];
  return {
    cwd: '/tmp', abortSignal: new AbortController().signal,
    _searchableTools: () => tools,
    _loadDeferredTool: (n: string) => { if (loaded.has(n)) return false; loaded.add(n); return true; },
  } as unknown as ToolContext;
}

describe('tool_search select of a loaded tool', () => {
  it('a fresh load returns the schema and says it stays loaded', async () => {
    const r = await toolSearchTool.execute({ query: 'select:alpha_tool' }, ctx());
    const out = JSON.parse(r.output);
    assert.equal(out.name, 'alpha_tool');
    assert.match(out.note, /rest of the session/);
  });

  it('selecting it again answers in one line, without the schema', async () => {
    const c = ctx();
    await toolSearchTool.execute({ query: 'select:alpha_tool' }, c);
    const r = await toolSearchTool.execute({ query: 'select:alpha_tool' }, c);
    assert.equal(r.isError, false);
    assert.equal(r.output, 'alpha_tool is already loaded: call it directly. A loaded tool stays loaded for the rest of the session.');
  });

  it('a multi-select loads the new tools and lists the ones already loaded', async () => {
    const c = ctx();
    await toolSearchTool.execute({ query: 'select:alpha_tool' }, c);
    const out = JSON.parse((await toolSearchTool.execute({ query: 'select:alpha_tool,beta_tool' }, c)).output);
    assert.deepEqual(out.tools.map((t: { name: string }) => t.name), ['beta_tool']);
    assert.deepEqual(out.alreadyLoaded, ['alpha_tool']);
    const again = await toolSearchTool.execute({ query: 'select:alpha_tool,beta_tool' }, c);
    assert.equal(again.output, 'alpha_tool, beta_tool are already loaded: call them directly. A loaded tool stays loaded for the rest of the session.');
  });

  it('names an unknown tool next to an already-loaded one, without sending a schema', async () => {
    const c = ctx();
    await toolSearchTool.execute({ query: 'select:alpha_tool' }, c);
    const r = await toolSearchTool.execute({ query: 'select:alpha_tool,nope_tool' }, c);
    assert.equal(r.isError, false);
    const out = JSON.parse(r.output);
    assert.deepEqual(out.tools, []);
    assert.deepEqual(out.alreadyLoaded, ['alpha_tool']);
    assert.deepEqual(out.notFound, ['nope_tool']);
    assert.equal(out.note, undefined, 'nothing new was loaded');
  });
});
