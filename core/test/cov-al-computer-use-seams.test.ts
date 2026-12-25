// computer_use over fake input/clipboard backends only — nothing touches the real desktop.
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import {
  createComputerUseExecutor, getComputerUseExecutor, resetComputerUseExecutor, _computerUseExecutorHooks,
  computerUseTool, dispatchComputerUseAction, typeViaClipboard,
  type ComputerUseInputProvider, type ComputerUseExecutor,
} from '../src/tools/computer-use';
import type { ToolContext } from '../src/types';

type Call = { method: string; args: unknown[] };
function fakeInput(overrides: Partial<ComputerUseInputProvider> = {}): { input: ComputerUseInputProvider; calls: Call[] } {
  const calls: Call[] = [];
  const rec = (method: string) => (...args: unknown[]): Promise<void> => { calls.push({ method, args }); return Promise.resolve(); };
  const input: ComputerUseInputProvider = {
    isSupported: true,
    moveMouse: rec('moveMouse'),
    mouseLocation: async () => ({ x: 0, y: 0 }),
    mouseButton: rec('mouseButton'),
    mouseScroll: rec('mouseScroll'),
    key: rec('key'),
    keys: rec('keys'),
    typeText: rec('typeText'),
    getFrontmostAppInfo: () => ({ bundleId: 'com.test.app' }),
    ...overrides,
  };
  return { input, calls };
}
const clipboard = { read: async () => 'saved', write: async () => {} };
const ctx = (): ToolContext => ({ cwd: process.cwd(), abortSignal: new AbortController().signal });
const savedCreate = _computerUseExecutorHooks.create;
afterEach(() => { _computerUseExecutorHooks.create = savedCreate; resetComputerUseExecutor(); });

describe('executor defaults', () => {
  it('drag from the cursor animates by default', async () => {
    const { input, calls } = fakeInput();
    const ex = createComputerUseExecutor({ input, clipboard });
    await ex.drag(undefined, { x: 3, y: 4 });
    const moves = calls.filter(c => c.method === 'moveMouse');
    assert.ok(moves.length >= 1);
    assert.deepEqual(moves[moves.length - 1].args.slice(0, 2), [3, 4]);
  });
  it('holdKey on a bare escape without an escape callback, and a frontmost app without a name', async () => {
    const { input, calls } = fakeInput();
    const ex = createComputerUseExecutor({ input, clipboard });
    await ex.holdKey(['escape'], 0);
    assert.ok(calls.some(c => c.method === 'key' && c.args[0] === 'escape' && c.args[1] === 'release'));
    assert.deepEqual(await ex.getFrontmostApp(), { bundleId: 'com.test.app', displayName: 'com.test.app' });
  });
  it('typeViaClipboard swallows a failed clipboard restore', async () => {
    const { input } = fakeInput();
    let writes = 0;
    let value = 'prev';
    const cb = { read: async () => value, write: async (t: string) => { writes++; if (writes > 1) throw new Error('restore failed'); value = t; } };
    await typeViaClipboard(input, cb, 'hello');
    assert.equal(writes, 2);
  });
});

describe('getComputerUseExecutor', () => {
  it('caches the signal-less executor', () => {
    let created = 0;
    let anim: (() => boolean) | undefined;
    _computerUseExecutorHooks.create = (o) => { created++; anim = o?.getMouseAnimationEnabled; return createComputerUseExecutor({ ...o, input: fakeInput().input, clipboard }); };
    const a = getComputerUseExecutor();
    const b = getComputerUseExecutor();
    assert.equal(a, b);
    assert.equal(created, 1);
    assert.equal(typeof anim?.(), 'boolean');
  });
});

describe('dispatch argument defaults', () => {
  function recorder(): { ex: ComputerUseExecutor; calls: Call[] } {
    const calls: Call[] = [];
    const ex = new Proxy({}, { get: (_t, prop) => async (...args: unknown[]) => { calls.push({ method: String(prop), args }); return undefined; } }) as ComputerUseExecutor;
    return { ex, calls };
  }
  it('scroll defaults deltas to 0; key repeat; hold_key filters keys and defaults the duration', async () => {
    const { ex, calls } = recorder();
    assert.match(await dispatchComputerUseAction(ex, 'scroll', { coordinate: [1, 2] }), /scrolled \(0, 0\)/);
    assert.match(await dispatchComputerUseAction(ex, 'key', { text: 'a', repeat: 3 }), /pressed a x3/);
    assert.equal(await dispatchComputerUseAction(ex, 'key', { text: 'a', repeat: 1 }), 'pressed a');
    assert.match(await dispatchComputerUseAction(ex, 'hold_key', { keys: ['shift', 5] }), /held shift for 0ms/);
    await assert.rejects(dispatchComputerUseAction(ex, 'hold_key', { keys: 'shift' }), /non-empty 'keys'/);
    assert.ok(calls.some(c => c.method === 'holdKey'));
  });
});

describe('computerUseTool.execute', () => {
  it('reports an executor construction failure', async () => {
    _computerUseExecutorHooks.create = () => { throw new Error('no backend'); };
    const r = await computerUseTool.execute({ action: 'mouse_move', coordinate: [1, 1] }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /no backend/);
  });
  it('returns the action summary on success', async () => {
    _computerUseExecutorHooks.create = (o) => createComputerUseExecutor({ ...o, input: fakeInput().input, clipboard });
    const r = await computerUseTool.execute({ action: 'mouse_move', coordinate: [5, 6] }, ctx());
    assert.notEqual(r.isError, true, r.output);
  });
});

describe('executor drag start and escape callback', () => {
  it('moves to an explicit drag start; holdKey on escape notifies the callback', async () => {
    const { input, calls } = fakeInput();
    let escapes = 0;
    const ex = createComputerUseExecutor({ input, clipboard, getMouseAnimationEnabled: () => false, onExpectedEscape: () => { escapes++; } });
    await ex.drag({ x: 1, y: 1 }, { x: 2, y: 2 });
    assert.deepEqual(calls[0], { method: 'moveMouse', args: [1, 1, false] });
    await ex.holdKey(['escape'], 0);
    assert.equal(escapes, 1);
  });
});
