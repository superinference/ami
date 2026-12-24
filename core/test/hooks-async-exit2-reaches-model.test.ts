import { describe, it, beforeEach, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { HookManager, type PreToolUseContext } from '../src/hooks';

const ctx: PreToolUseContext = { messages: [], turnCount: 0, toolName: 'bash', toolInput: {} };

function writeHook(cwd: string, hook: Record<string, unknown>): void {
  fs.mkdirSync(path.join(cwd, '.ami'), { recursive: true });
  fs.writeFileSync(path.join(cwd, '.ami', 'hooks.json'), JSON.stringify({ hooks: [{ event: 'preToolUse', hook: { type: 'command', ...hook } }] }));
}

describe('background hook that blocks with exit 2', () => {
  const dirs: string[] = [];
  let hm: HookManager;
  let tmp: string;
  beforeEach(() => {
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-async-exit2-'));
    dirs.push(tmp);
    hm = new HookManager();
    hm.setWorkspaceTrusted(true);
    hm.setCwd(tmp);
  });
  after(() => { for (const d of dirs) fs.rmSync(d, { recursive: true, force: true }); });

  const rewakes = () => { const got: Array<{ message: string }> = []; hm.on('hookRewake', (e: { message: string }) => got.push(e)); return got; };

  it('a plain async hook re-wakes the model with its stderr', async () => {
    writeHook(tmp, { command: 'echo boom >&2; exit 2', async: true });
    hm.loadFromFile(tmp);
    const got = rewakes();
    await hm.executePreToolUse(ctx);
    await hm.finalizePendingAsyncHooks();
    assert.equal(got.length, 1);
    assert.equal(got[0].message, 'boom');
  });

  it('with asyncRewake it re-wakes once, not twice', async () => {
    writeHook(tmp, { command: 'echo boom >&2; exit 2', async: true, asyncRewake: true });
    hm.loadFromFile(tmp);
    const got = rewakes();
    await hm.executePreToolUse(ctx);
    await hm.finalizePendingAsyncHooks();
    assert.equal(got.length, 1);
  });

  it('other failures stay out of the model', async () => {
    writeHook(tmp, { command: 'echo meh >&2; exit 1', async: true });
    hm.loadFromFile(tmp);
    const got = rewakes();
    await hm.executePreToolUse(ctx);
    await hm.finalizePendingAsyncHooks();
    assert.equal(got.length, 0);
  });
});
