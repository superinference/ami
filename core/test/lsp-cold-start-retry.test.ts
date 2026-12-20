import { describe, it, mock, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { lspTool, _lspToolHooks, LSP_COLD_START_WINDOW_MS } from '../src/tools/lsp';

const loc = (file: string, line: number) => ({
  uri: `file:///proj/${file}`,
  range: { start: { line, character: 0 }, end: { line, character: 3 } },
});
let seq = 0;
const freshCwd = () => `/proj-${process.pid}-${++seq}`;
const ctx = (cwd: string) => ({ cwd, sessionId: 's', signal: new AbortController().signal }) as never;

function install(answers: unknown[]) {
  const calls: unknown[] = [];
  const sleeps: number[] = [];
  mock.method(_lspToolHooks, 'getLSPClient', () => ({
    request: async () => { calls.push(1); return answers[Math.min(calls.length - 1, answers.length - 1)]; },
  }));
  mock.method(_lspToolHooks, 'sleep', async (ms: number) => { sleeps.push(ms); });
  return { calls, sleeps };
}
afterEach(() => mock.restoreAll());

describe('lsp tool: a cross-file query right after the server starts is not trusted blindly', () => {
  it('asks again when the first references answer covers one file and uses the fuller answer', async () => {
    const { calls, sleeps } = install([[loc('a.ts', 1)], [loc('a.ts', 1), loc('b.ts', 4), loc('c.ts', 9)]]);
    const r = await lspTool.execute({ operation: 'findReferences', file_path: 'a.ts', line: 2, character: 1 }, ctx(freshCwd()));
    assert.equal(r.isError, undefined);
    assert.match(String(r.output), /3 references across 3 files/);
    assert.equal(calls.length, 2);
    assert.deepEqual(sleeps, [1500]);
  });

  it('gives up after the bounded retries when the symbol really is used in one file only', async () => {
    const { calls, sleeps } = install([[loc('a.ts', 1), loc('a.ts', 5)]]);
    const r = await lspTool.execute({ operation: 'findReferences', file_path: 'a.ts', line: 2, character: 1 }, ctx(freshCwd()));
    assert.match(String(r.output), /2 references across 1 file/);
    assert.equal(calls.length, 3);
    assert.deepEqual(sleeps, [1500, 2500]);
  });

  it('does not retry when the first answer already spans several files', async () => {
    const { calls } = install([[loc('a.ts', 1), loc('b.ts', 2)]]);
    await lspTool.execute({ operation: 'findReferences', file_path: 'a.ts', line: 2, character: 1 }, ctx(freshCwd()));
    assert.equal(calls.length, 1);
  });

  it('does not retry for operations that are not cross-file, or an empty answer', async () => {
    const a = install([[loc('a.ts', 1)]]);
    await lspTool.execute({ operation: 'goToDefinition', file_path: 'a.ts', line: 2, character: 1 }, ctx(freshCwd()));
    assert.equal(a.calls.length, 1);
    mock.restoreAll();
    const b = install([[]]);
    await lspTool.execute({ operation: 'findReferences', file_path: 'a.ts', line: 2, character: 1 }, ctx(freshCwd()));
    assert.equal(b.calls.length, 1);
  });

  it('stops retrying once the start-up window has passed for that project', async () => {
    const cwd = freshCwd();
    let t = 1_000_000;
    mock.method(_lspToolHooks, 'now', () => t);
    const first = install([[loc('a.ts', 1), loc('b.ts', 2)]]);
    await lspTool.execute({ operation: 'findReferences', file_path: 'a.ts', line: 2, character: 1 }, ctx(cwd));
    assert.equal(first.calls.length, 1);
    mock.restoreAll();
    mock.method(_lspToolHooks, 'now', () => t + LSP_COLD_START_WINDOW_MS + 1);
    const late = install([[loc('a.ts', 1)]]);
    await lspTool.execute({ operation: 'findReferences', file_path: 'a.ts', line: 2, character: 1 }, ctx(cwd));
    assert.equal(late.calls.length, 1, 'a warm server is believed on the first answer');
  });

  it('keeps the first answer when a retry comes back worse', async () => {
    install([[loc('a.ts', 1), loc('a.ts', 2)], []]);
    const r = await lspTool.execute({ operation: 'findReferences', file_path: 'a.ts', line: 2, character: 1 }, ctx(freshCwd()));
    assert.match(String(r.output), /2 references/);
  });
});
