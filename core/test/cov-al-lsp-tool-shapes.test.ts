/**
 * The lsp tool against odd server payload shapes, driven through a fake client.
 */
import { describe, it, before, after, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { lspTool, _lspToolHooks, computeLspCounts } from '../src/tools/lsp';

let root = '';
let n = 0;
before(() => { root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-lsp-shapes-')); });
after(() => { fs.rmSync(root, { recursive: true, force: true }); });
afterEach(() => mock.restoreAll());

/** A fresh project dir per call so the cold-start window starts anew. */
function ctx() {
  const cwd = path.join(root, `p${n++}`);
  fs.mkdirSync(cwd, { recursive: true });
  return { cwd } as never;
}

function useClient(answers: unknown[]) {
  const calls: string[] = [];
  mock.method(_lspToolHooks, 'getLSPClient', () => ({
    request: async (_f: string, _c: string, method: string) => { calls.push(method); return answers.length > 1 ? answers.shift() : answers[0]; },
  }));
  mock.method(_lspToolHooks, 'sleep', async () => {});
  return calls;
}

const loc = (file: string) => ({ uri: `file:///proj/${file}`, range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } } });

describe('lsp tool shapes', () => {
  it('isEnabled answers a boolean', () => {
    assert.equal(typeof lspTool.isEnabled?.(), 'boolean');
  });
  it('a cold-start retry that returns a non-array keeps the first answer', async () => {
    const calls = useClient([[loc('a.ts')], null, null]);
    const res = await lspTool.execute!({ operation: 'findReferences', file_path: 'a.ts', line: 1, character: 1 }, ctx());
    assert.ok(calls.length >= 2);
    assert.match(res.output, /Found 1 reference/);
  });
  it('goToImplementation uses the implementation noun', async () => {
    useClient([[loc('a.ts'), loc('b.ts')]]);
    const res = await lspTool.execute!({ operation: 'goToImplementation', file_path: 'a.ts', line: 1, character: 1 }, ctx());
    assert.match(res.output, /Found 2 implementations/);
  });
  it('a non-array findReferences answer is treated as no references', async () => {
    useClient([{ not: 'an array' }]);
    const res = await lspTool.execute!({ operation: 'findReferences', file_path: 'a.ts', line: 1, character: 1 }, ctx());
    assert.equal((res.metadata as { resultCount: number }).resultCount, 0);
  });
  it('a non-array workspaceSymbol answer is treated as no symbols', async () => {
    useClient([{ not: 'an array' }]);
    const res = await lspTool.execute!({ operation: 'workspaceSymbol', file_path: 'a.ts' }, ctx());
    assert.match(res.output, /No symbols found in workspace/);
  });
  it('no server for an extension-less file names "(none)"', async () => {
    useClient([undefined]);
    const res = await lspTool.execute!({ operation: 'hover', file_path: 'Makefile', line: 1, character: 1 }, ctx());
    assert.match(res.output, /file type: \(none\)/);
  });
});

describe('computeLspCounts on non-array payloads', () => {
  it('handles single objects, null, and non-arrays', () => {
    assert.deepEqual(computeLspCounts('goToDefinition', loc('a.ts')), { resultCount: 1, fileCount: 1 });
    assert.deepEqual(computeLspCounts('goToImplementation', null), { resultCount: 0, fileCount: 0 });
    assert.deepEqual(computeLspCounts('findReferences', {}), { resultCount: 0, fileCount: 0 });
    assert.deepEqual(computeLspCounts('workspaceSymbol', {}), { resultCount: 0, fileCount: 0 });
    assert.deepEqual(computeLspCounts('prepareCallHierarchy', {}), { resultCount: 0, fileCount: 0 });
    assert.deepEqual(computeLspCounts('incomingCalls', {}), { resultCount: 0, fileCount: 0 });
  });
});
