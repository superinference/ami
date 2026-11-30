/**
 * Forked and inline skill invocation when optional skill, agent and session
 * settings are absent.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { skillTool } from '../src/tools/skill';
import type { SkillDefinition } from '../src/skills';
import type { EngineConfig, ToolContext } from '../src/types';

function setup(skill: Record<string, unknown>, extra: Record<string, unknown> = {}, manager: Record<string, unknown> = {}) {
  const configs: EngineConfig[] = [];
  const definition = { name: 'demo', description: 'd', content: 'do it', ...skill } as unknown as SkillDefinition;
  const context = {
    cwd: process.cwd(),
    abortSignal: new AbortController().signal,
    _engineAddSystemReminder: () => {},
    _engineSetActiveSkill: () => {},
    _skillManager: {
      getSkill: (n: string) => (n === definition.name ? definition : null),
      getSkillContent: (n: string) => (n === definition.name ? 'do the thing' : null),
      listSkills: () => [definition],
      ...manager,
    },
    _engineFactory: (config: EngineConfig) => {
      configs.push(config);
      return { submit: async function* () { yield { type: 'text_delta', text: 'done' }; }, shutdown: async () => {} };
    },
    ...extra,
  } as unknown as ToolContext;
  const run = (input: Record<string, unknown> = { skill: 'demo' }) => skillTool.execute(input, context);
  return { run, configs };
}

describe('skill tool defaults', () => {
  it('keeps the session model empty when neither skill nor session names one', async () => {
    const { run, configs } = setup({ context: 'fork', model: 'inherit', source: 'bundled' });
    const r = await run();
    assert.notEqual(r.isError, true, r.output);
    assert.equal(configs[0].provider.model, '');
    assert.equal(r.metadata?.agent, undefined);
  });

  for (const [from, skill, agent] of [
    ['the skill', { context: 'fork', model: 'sonnet' }, undefined],
    ['the agent', { context: 'fork', agent: 'reviewer' }, { name: 'reviewer', model: 'opus', systemPrompt: '' }],
  ] as const) {
    it(`takes the model from ${from} when the session has none`, async () => {
      const { run, configs } = setup({ ...skill, source: 'bundled' }, {}, { getAgent: () => agent ?? null });
      const r = await run();
      assert.notEqual(r.isError, true, r.output);
      assert.match(configs[0].provider.model, agent ? /opus/ : /sonnet/);
      assert.equal(r.metadata?.agent, agent?.name);
    });
  }

  it('says "(none)" when the target agent is missing and no agents can be listed', async () => {
    const { run } = setup({ context: 'fork', agent: 'ghost', source: 'bundled' });
    const r = await run();
    assert.equal(r.isError, true);
    assert.match(r.output, /Available agents: \(none\)\./);
  });

  it('counts the tools of an inline skill that only forbids some', async () => {
    const { run } = setup({ disallowedTools: ['bash'], source: 'bundled' });
    const r = await run();
    assert.ok(Number(r.metadata?.toolCount) > 0, r.output);
  });

  it('reports a sub-engine failure that is not an Error object', async () => {
    const { run } = setup({ context: 'fork', source: 'bundled' }, {
      _engineFactory: () => ({ submit: async function* () { throw 'lost the connection'; }, shutdown: async () => {} }),
    });
    const r = await run();
    assert.equal(r.isError, true);
    assert.equal(r.output, 'Skill execution error: lost the connection');
    assert.equal(r.metadata?.model, '');
  });
});
