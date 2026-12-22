import { describe, it, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { toolSearchTool, setSearchableTools, resolveSearchableTool } from '../src/tools/tool-search';
import type { ToolDefinition, ToolContext } from '../src/types';

const tool = (name: string, description: string): ToolDefinition =>
  ({ name, description, inputSchema: { type: 'object', properties: {} }, isReadOnly: true, execute: async () => ({ output: '' }) }) as unknown as ToolDefinition;

const processWide = [tool('bash', 'Execute shell commands')];
const engineOwn = [tool('bash', 'Execute shell commands'), tool('team_board_write', 'Post a note to the shared team board')];
const base: ToolContext = { cwd: '/tmp', abortSignal: new AbortController().signal };
const engineCtx: ToolContext = { ...base, _searchableTools: () => engineOwn };

describe('tool_search reads the calling engine\'s own tools', () => {
  beforeEach(() => { setSearchableTools(processWide); });

  it('resolves a name the engine has even when the process-wide list lacks it', () => {
    assert.equal(resolveSearchableTool('team_board_write', engineCtx)?.name, 'team_board_write');
    assert.equal(resolveSearchableTool('TEAM_BOARD_WRITE', engineCtx)?.name, 'team_board_write', 'case-insensitive too');
    assert.equal(resolveSearchableTool('team_board_write', base), undefined, 'without an engine, the process-wide list');
    assert.equal(resolveSearchableTool('team_board_write'), undefined);
  });

  it('select: loads from the engine\'s tools, single and several', async () => {
    const loaded: string[] = [];
    const ctx = { ...engineCtx, _loadDeferredTool: (n: string) => { loaded.push(n); } };
    const one = await toolSearchTool.execute({ query: 'select:team_board_write' }, ctx);
    assert.equal(one.isError, false, one.output);
    const two = await toolSearchTool.execute({ query: 'select:team_board_write,bash' }, ctx);
    assert.equal(two.isError, false, two.output);
    assert.deepEqual(loaded, ['team_board_write', 'team_board_write', 'bash']);
  });

  it('keyword search ranks the engine\'s tools', async () => {
    const r = await toolSearchTool.execute({ query: 'team board note' }, engineCtx);
    assert.match(r.output, /team_board_write/);
  });

  it('a miss lists and counts the engine\'s tools, not the process-wide ones', async () => {
    const r = await toolSearchTool.execute({ query: 'select:nope_tool' }, engineCtx);
    assert.equal(r.isError, true);
    assert.match(r.output, /Tools: bash, team_board_write/);
    assert.equal((r.metadata as { total_deferred_tools: number }).total_deferred_tools, 2);
    const several = await toolSearchTool.execute({ query: 'select:nope_a,nope_b' }, engineCtx);
    assert.match(several.output, /team_board_write/);
    const none = await toolSearchTool.execute({ query: 'zzqqxx unmatched words' }, engineCtx);
    assert.equal((none.metadata as { total_deferred_tools?: number }).total_deferred_tools ?? 2, 2);
  });
});
