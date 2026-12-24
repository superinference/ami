import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { skillTool } from '../src/tools/skill';
import type { SkillDefinition } from '../src/skills';
import type { ToolContext } from '../src/types';

type Ev = Record<string, unknown>;
const engineFactory = (events: Ev[], opts: { throwWith?: unknown; abort?: boolean } = {}) =>
  (cfg: { abortController?: AbortController }) => ({
    async *submit() {
      for (const e of events) yield e;
      if (opts.abort) cfg.abortController?.abort();
      if (opts.throwWith !== undefined) throw opts.throwWith;
    },
    shutdown() {},
  });

const manager = (skill: SkillDefinition | null, extra: Record<string, unknown> = {}) => ({
  getSkill: (n: string) => (skill && n === skill.name ? skill : null),
  getSkillContent: (n: string) => (n === (skill?.name ?? 'ghost') ? 'do it' : null),
  listSkills: () => (skill ? [skill] : []),
  getAgent: (n: string) => (n === 'helper' ? { name: 'helper', description: 'd', systemPrompt: 'p', filePath: '/a/helper.md' } : null),
  listAgents: () => [],
  ...extra,
});

const ctx = (o: Record<string, unknown>) => ({
  cwd: '/tmp',
  abortSignal: new AbortController().signal,
  _providerConfig: { baseUrl: '', apiKey: '', model: 'm' },
  ...o,
}) as unknown as ToolContext;

const forked = (o: Partial<SkillDefinition> = {}): SkillDefinition =>
  ({ name: 'fk', description: 'd', content: 'do it', context: 'fork', ...o }) as SkillDefinition;

describe('skill tool lookup edge paths', () => {
  it('reloads the manager once before reporting a miss', async () => {
    let reloads = 0;
    const r = await skillTool.execute({ skill: 'nope' }, ctx({ _skillManager: manager(null, { reload: () => { reloads++; } }) }));
    assert.equal(reloads, 1);
    assert.match(r.output, /not found/);
  });

  it('echoes raw args in an ask prompt when the skill is unknown', async () => {
    let summary = '';
    const r = await skillTool.execute({ skill: 'ghost', args: 'some args' }, ctx({
      _skillManager: manager(null),
      _parentPermissionRules: [{ tool: 'skill', pattern: 'ghost', action: 'ask' }],
      _permissionPromptHandler: { showPrompt: async (_t: string, s: string) => { summary = s; return { action: 'deny' }; } },
    }));
    assert.equal(summary, 'skill: ghost some args');
    assert.equal(r.isError, true);
  });

  it('reports a non-Error MCP prompt failure', async () => {
    const r = await skillTool.execute({ skill: 'mcp__srv__p' }, ctx({
      _skillManager: manager(null),
      _mcpManager: { listPrompts: async () => { throw 'down'; } },
    }));
    assert.equal(r.output, 'Error: failed to load MCP skill "mcp__srv__p": down');
  });
});

describe('skill tool forked execution branches', () => {
  it('forks a content-only skill with no definition', async () => {
    const r = await skillTool.execute({ skill: 'ghost' }, ctx({
      _skillManager: manager(null), _engineFactory: engineFactory([{ type: 'text_delta', text: 'hi' }]),
    }));
    assert.equal(r.isError, false);
    assert.match(r.output, /\nhi$/);
  });

  it('a thrown non-Error keeps agent metadata', async () => {
    const r = await skillTool.execute({ skill: 'fk' }, ctx({
      _skillManager: manager(forked({ agent: 'helper' })),
      _engineFactory: engineFactory([], { throwWith: 'kaput' }),
    }));
    assert.equal(r.isError, true);
    assert.equal(r.output, 'Skill execution error: kaput');
    assert.equal((r.metadata as Ev).agent, 'helper');
  });

  it('cancelled run with agent, sandbox, warnings and partial output', async () => {
    const r = await skillTool.execute({ skill: 'fk' }, ctx({
      _skillManager: manager(forked({ agent: 'helper', allowedTools: ['no_such_tool_zz', 'read'], sandboxWriteRoots: ['a', 'b'] } as never)),
      _engineFactory: engineFactory([{ type: 'text_delta', text: 'part' }], { abort: true }),
    }));
    const md = r.metadata as Ev;
    assert.equal(r.isError, true);
    assert.equal(md.cancelled, true);
    assert.equal(md.agent, 'helper');
    assert.ok(Array.isArray(md.toolWarnings));
    assert.match(r.output, /writes confined to 2 dirs/);
    assert.match(r.output, /--- Partial output ---\npart/);
  });

  it('cancelled run without output or agent', async () => {
    const r = await skillTool.execute({ skill: 'fk' }, ctx({
      _skillManager: manager(forked({ sandboxWriteRoots: ['a'] } as never)),
      _engineFactory: engineFactory([], { abort: true }),
    }));
    assert.equal(r.isError, true);
    assert.match(r.output, /writes confined to 1 dir[^s]/);
    assert.doesNotMatch(r.output, /Partial output/);
    assert.equal((r.metadata as Ev).agent, undefined);
  });

  it('successful run with agent and tool warnings', async () => {
    const r = await skillTool.execute({ skill: 'fk' }, ctx({
      _skillManager: manager(forked({ agent: 'helper', allowedTools: ['no_such_tool_zz', 'read'] })),
      _engineFactory: engineFactory([{ type: 'text_delta', text: 'done' }]),
    }));
    const md = r.metadata as Ev;
    assert.equal(r.isError, false);
    assert.equal(md.agent, 'helper');
    assert.ok(Array.isArray(md.toolWarnings));
    assert.match(r.output, /agent helper/);
  });
});
