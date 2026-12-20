import { describe, it, beforeEach, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import type { ToolContext, EngineConfig } from '../src/types';

// A teammate or subagent spawned with no explicit permission mode used to fall back to 'ask' even under a
// --yolo (auto-allow) parent, so every file edit and bash call of an `@implementer` raised a prompt that
// stalled for the auto-answer timeout. It must run with its parent's blanket-autonomy stance.

let dataDir: string;
before(() => {
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-yolo-inherit-'));
  process.env.SUPERINFERENCE_DATA_DIR = dataDir;
});
after(() => {
  delete process.env.SUPERINFERENCE_DATA_DIR;
  fs.rmSync(dataDir, { recursive: true, force: true });
});

async function spawnMode(parent: string | undefined, ctx: Partial<ToolContext> = {}, input: Record<string, unknown> = {}): Promise<string | undefined> {
  let captured!: EngineConfig;
  async function* submit() { yield { type: 'text_delta', text: 'ok' } as never; }
  await taskTool.execute({ prompt: 'go', description: 'go', ...input }, {
    cwd: process.cwd(),
    abortSignal: new AbortController().signal,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
    _parentPermissionMode: parent,
    _engineFactory: (c: EngineConfig) => { captured = c; return { submit, shutdown() {} } as never; },
    ...ctx,
  } as unknown as ToolContext);
  await new Promise(r => setTimeout(r, 20));
  return captured.permissionMode;
}

describe('a spawned agent with no explicit mode inherits a blanket-autonomy parent', () => {
  beforeEach(() => resetAgentRegistry());
  const handler = (async () => ({ behavior: 'allow' })) as unknown as ToolContext['_permissionPromptHandler'];

  it('auto-allow parent → auto-allow child (foreground, with a prompt handler)', async () => {
    assert.equal(await spawnMode('auto-allow', { _permissionPromptHandler: handler }), 'auto-allow');
  });
  it('bypassPermissions parent → bypassPermissions child', async () => {
    assert.equal(await spawnMode('bypassPermissions', { _permissionPromptHandler: handler }), 'bypassPermissions');
  });
  it('auto-allow parent → auto-allow background child with no handler (not deny-all)', async () => {
    assert.equal(await spawnMode('auto-allow', {}, { run_in_background: true }), 'auto-allow');
  });
  it('an ask parent keeps the ask default', async () => {
    assert.equal(await spawnMode('ask', { _permissionPromptHandler: handler }), 'ask');
  });
  it('an acceptEdits parent keeps the ask default (only blanket autonomy is inherited)', async () => {
    assert.equal(await spawnMode('acceptEdits', { _permissionPromptHandler: handler }), 'ask');
  });
  it('an explicit stricter mode still wins over the inherited one', async () => {
    assert.equal(await spawnMode('auto-allow', {}, { permission_mode: 'plan' }), 'plan');
  });
  it('no parent mode threaded keeps the ask default', async () => {
    assert.equal(await spawnMode(undefined, { _permissionPromptHandler: handler }), 'ask');
  });
});
