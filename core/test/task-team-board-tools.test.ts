// A team member is told the shared board exists and how to load it, so it must actually have the board tools. They are
// defined outside core and handed to the task tool through the calling engine's own tools. A plain agent, not in a team,
// gets none of them.
import { describe, it, before, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { teamCreateTool, resetTeam } from '../src/tools/team';
import { TEAM_BOARD_TOOL_NAMES } from '../src/tools/task-agent-tool-allowlists';
import type { ToolContext, EngineConfig, ToolDefinition } from '../src/types';

let dataDir: string;
before(() => { dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-board-tools-')); process.env.SUPERINFERENCE_DATA_DIR = dataDir; });
after(() => { delete process.env.SUPERINFERENCE_DATA_DIR; fs.rmSync(dataDir, { recursive: true, force: true }); });
afterEach(() => { resetTeam(); resetAgentRegistry(); });

const fake = (name: string): ToolDefinition => ({ name, description: name, inputSchema: { type: 'object', properties: {} }, execute: async () => ({ output: '', isError: false }) }) as unknown as ToolDefinition;
const BOARD = ['team_board_write', 'team_board_read', 'team_board_grep', 'team_board_unfold', 'team_board_retire'];

function harness() {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-board-cwd-'));
  const configs: EngineConfig[] = [];
  async function* submit() { yield { type: 'text_delta', text: 'ok' } as never; }
  const ctx = {
    cwd,
    abortSignal: new AbortController().signal,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
    _engineFactory: (c: EngineConfig) => { configs.push(c); return { submit, shutdown() {} } as never; },
    // The lead's own tools: core's plus the board tools and one the lead keeps to itself.
    _searchableTools: () => [...BOARD.map(fake), fake('lead_only_tool')],
  } as unknown as ToolContext;
  const names = (i: number): string[] => ((configs[i]!.tools ?? []) as ToolDefinition[]).map((t) => t.name);
  return { cwd, ctx, configs, names, done: () => fs.rmSync(cwd, { recursive: true, force: true }) };
}

describe('task: the team board tools', () => {
  it('names every board tool', () => {
    assert.deepEqual([...TEAM_BOARD_TOOL_NAMES].sort(), [...BOARD].sort());
  });

  it('a team member running in the foreground gets the board tools, and nothing else the lead has', async () => {
    const h = harness();
    try {
      await teamCreateTool.execute({ team_name: 'crew' }, h.ctx);
      await taskTool.execute({ prompt: 'p', name: 'worker', team_name: 'crew' }, h.ctx);
      for (const b of BOARD) assert.ok(h.names(0).includes(b), `has ${b}`);
      assert.ok(!h.names(0).includes('lead_only_tool'));
    } finally { h.done(); }
  });

  it('a team member running in the background gets them too', async () => {
    const h = harness();
    try {
      await teamCreateTool.execute({ team_name: 'crew' }, h.ctx);
      await taskTool.execute({ prompt: 'p', name: 'worker', team_name: 'crew', run_in_background: true }, h.ctx);
      await new Promise((r) => setTimeout(r, 20));
      for (const b of BOARD) assert.ok(h.names(0).includes(b), `has ${b}`);
    } finally { h.done(); }
  });

  it('a plain agent, not in a team, gets none of them', async () => {
    const h = harness();
    try {
      await taskTool.execute({ prompt: 'p' }, h.ctx);
      await taskTool.execute({ prompt: 'p', run_in_background: true }, h.ctx);
      await new Promise((r) => setTimeout(r, 20));
      for (const i of [0, 1]) for (const b of BOARD) assert.ok(!h.names(i).includes(b), `run ${i} lacks ${b}`);
    } finally { h.done(); }
  });
});
