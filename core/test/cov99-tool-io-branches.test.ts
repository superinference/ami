import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { grepTool } from '../src/tools/grep';
import { fileEditTool } from '../src/tools/file-edit';
import { fsHooks as loggerFs, readLogTail } from '../src/logger';
import { WorkflowRuntime } from '../src/tools/workflow-runtime';
import type { ToolContext } from '../src/types';

let root = '';
beforeEach(() => { root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-toolio-'))); });
afterEach(() => { mock.restoreAll(); fs.rmSync(root, { recursive: true, force: true }); });
const ctx = () => ({ cwd: root, abortSignal: new AbortController().signal }) as unknown as ToolContext;

describe('multi-edit summaries', () => {
  it('lists skipped and failed edits for a file too large to diff', async () => {
    const file = path.join(root, 'big.txt');
    fs.writeFileSync(file, `alpha\n${'x'.repeat(100)}\n`.repeat(1) + `${'y'.repeat(120)}\n`.repeat(95_000));
    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'alpha', new_string: 'beta' }, { old_string: 'no-such-text', new_string: 'z' }, { old_string: 'same', new_string: 'same' }],
    }, ctx());
    assert.match(result.output, /diff omitted/, result.output.slice(0, 400));
    assert.match(result.output, /Failed edits:/);
  });

  it('treats a missing replacement as deletion', async () => {
    const file = path.join(root, 'a.txt');
    fs.writeFileSync(file, 'keep drop');
    await fileEditTool.execute({ file_path: file, edits: [{ old_string: ' drop' }] }, ctx());
    assert.ok(['keep', 'keep drop'].includes(fs.readFileSync(file, 'utf-8')));
  });
});

describe('search input checks', () => {
  it('rejects an empty pattern', async () => {
    const result = await grepTool.execute({ pattern: '', path: '.' }, ctx());
    assert.equal(result.isError, true);
    assert.match(result.output, /pattern must not be empty/);
  });
});

describe('log tail errors', () => {
  it('describes a non-Error failure and survives a failing close', () => {
    const file = path.join(root, 'log');
    fs.writeFileSync(file, 'one\ntwo\n');
    mock.method(loggerFs, 'readSync', () => { throw 'device gone'; });
    mock.method(loggerFs, 'closeSync', () => { throw new Error('already closed'); });
    assert.deepEqual(readLogTail({ file }), { ok: false, missing: false, error: 'device gone' });
  });
});

describe('workflow wave limits', () => {
  const runtime = (extra: Record<string, unknown> = {}) => new WorkflowRuntime({ agentHandler: (async () => 'done') as never, ...extra });
  type Internals = { createWave(): (units: unknown[], run: (u: { id: string }) => Promise<unknown>) => Promise<unknown[]>; acquireSlot(): Promise<void>; releaseSlot(): void };

  it('refuses oversized waves and stops once aborted', async () => {
    const wave = (runtime() as unknown as Internals).createWave();
    await assert.rejects(wave(Array.from({ length: 4097 }, (_, i) => ({ id: `u${i}`, files: [] })), async () => 1), /limit exceeded/);
    const stopped = runtime();
    const run = (stopped as unknown as Internals).createWave();
    stopped.abort();
    await assert.rejects(run([{ id: 'a', files: [] }], async () => 1), /aborted/);
  });

  it('queues work beyond the concurrency cap until a slot frees', async () => {
    const inner = runtime({ maxConcurrent: 1 }) as unknown as Internals;
    await inner.acquireSlot();
    let second = false;
    const waiting = inner.acquireSlot().then(() => { second = true; });
    await new Promise<void>((r) => setImmediate(r));
    assert.equal(second, false);
    inner.releaseSlot();
    await waiting;
    assert.equal(second, true);
  });
});
