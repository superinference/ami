import { describe, it, beforeEach, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import type { AgentDefinition } from '../src/skills';
import type { ToolContext, EngineConfig } from '../src/types';

// An agent definition may pin `model: inherit` ("run on the parent's model"; the built-in general-purpose agent
// does). That value was handed to the provider verbatim, so the first spawn of such an agent failed with
// "The supported API model names are …, but you passed inherit", and the leader then re-spawned it under
// another name (implementer-2, implementer-3 in the recorder's team scene, ui#88).

let dataDir: string;
before(() => {
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-inherit-model-'));
  process.env.SUPERINFERENCE_DATA_DIR = dataDir;
});
after(() => {
  delete process.env.SUPERINFERENCE_DATA_DIR;
  delete process.env.SUPERINFERENCE_SUBAGENT_MODEL;
  fs.rmSync(dataDir, { recursive: true, force: true });
});

const def = (model: string | undefined): AgentDefinition =>
  ({ name: 'worker', description: 'd', systemPrompt: 'you are a worker', filePath: '/x', source: 'built-in', model } as AgentDefinition);
const skills = (agent: AgentDefinition) => ({
  getAgent: (n: string) => (n === agent.name ? agent : null), listAgents: () => [agent], getSkill: () => null,
}) as unknown as ToolContext['_skillManager'];

async function spawnedModel(agent: AgentDefinition, parentModel: string, input: Record<string, unknown> = {}): Promise<string | undefined> {
  let captured!: EngineConfig;
  async function* submit() { yield { type: 'text_delta', text: 'ok' } as never; }
  await taskTool.execute({ prompt: 'go', description: 'go', subagent_type: 'worker', ...input }, {
    cwd: process.cwd(),
    abortSignal: new AbortController().signal,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: parentModel },
    _skillManager: skills(agent),
    _engineFactory: (c: EngineConfig) => { captured = c; return { submit, shutdown() {} } as never; },
  } as unknown as ToolContext);
  return captured.provider?.model;
}

describe('an agent definition that pins model: inherit', () => {
  beforeEach(() => resetAgentRegistry());

  it('runs on the parent model, never on the literal word "inherit"', async () => {
    assert.equal(await spawnedModel(def('inherit'), 'deepseek-chat'), 'deepseek-chat');
  });
  it('is read case- and whitespace-insensitively', async () => {
    assert.equal(await spawnedModel(def(' Inherit '), 'deepseek-chat'), 'deepseek-chat');
  });
  it('a concrete model pinned by the definition is kept', async () => {
    assert.equal(await spawnedModel(def('deepseek-v4-pro'), 'deepseek-chat'), 'deepseek-v4-pro');
  });
  it('a family alias pinned by the definition is passed through unchanged (provider-aware logic resolves it)', async () => {
    assert.equal(await spawnedModel(def('haiku'), 'deepseek-chat'), 'haiku');
    assert.equal(await spawnedModel(def('sonnet'), 'deepseek-chat'), 'sonnet');
  });
  it('a per-call model still wins over the definition', async () => {
    assert.equal(await spawnedModel(def('inherit'), 'deepseek-chat', { model: 'deepseek-v4-pro' }), 'deepseek-v4-pro');
  });
  it('no model on the definition keeps the parent model', async () => {
    assert.equal(await spawnedModel(def(undefined), 'deepseek-chat'), 'deepseek-chat');
  });
});
