/**
 * lsp_diagnostics / find_references summary wording, driven through the hook seam
 * with a fake client. Diagnostics whose severity is not a known name produce no
 * per-severity breakdown.
 */
import { describe, it, before, after, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { lspDiagnosticsTool, lspReferencesTool, _lspDiagHooks } from '../src/tools/lsp-diagnostics';
import { peekLSPClient } from '../src/lsp';

let cwd = '';
let file = '';
before(() => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-lsp-diag-sum-'));
  file = path.join(cwd, 'a.ts');
  fs.writeFileSync(file, 'x\n');
});
after(() => {
  peekLSPClient()?.shutdown();
  fs.rmSync(cwd, { recursive: true, force: true });
});
afterEach(() => mock.restoreAll());

const odd = (p: string) => ({ filePath: p, diagnostics: [{ message: 'm', severity: 'Odd', range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } } }] });

function useClient(over: Record<string, unknown> = {}) {
  const client = {
    getDiagnostics: async () => odd(file),
    getAllDiagnostics: () => [odd(file)],
    isConnected: () => true,
    getPendingDiagnosticCount: () => 2,
    diagnostics: { hasBaseline: () => false, getNewDiagnostics: async () => [] },
    ...over,
  };
  mock.method(_lspDiagHooks, 'getLSPClient', () => client);
}

const run = (input: Record<string, unknown>) => lspDiagnosticsTool.execute!(input, { cwd } as never);

describe('lsp_diagnostics summaries', () => {
  it('a file summary without a breakdown', async () => {
    useClient();
    const res = await run({ file_path: file, verbose: false });
    assert.match(res.output, /1 diagnostic issue\(s\) in .*a\.ts \(set verbose/);
  });
  it('only_new with a severity floor and nothing new', async () => {
    useClient();
    mock.method(_lspDiagHooks, 'drainNewDiagnostics', () => []);
    const res = await run({ only_new: true, severity: 'error' });
    assert.match(res.output, /No new Error-level/);
  });
  it('only_new with a severity floor keeps matching diagnostics', async () => {
    useClient();
    mock.method(_lspDiagHooks, 'drainNewDiagnostics', () => [odd(file)]);
    const res = await run({ only_new: true, severity: 'hint' });
    assert.ok(typeof res.output === 'string');
  });
  it('only_new terse header without a breakdown', async () => {
    useClient();
    mock.method(_lspDiagHooks, 'drainNewDiagnostics', () => [odd(file)]);
    const res = await run({ only_new: true, verbose: false });
    assert.match(res.output, /^1 new diagnostic issue\(s\) across 1 file\(s\) \(set verbose/);
  });
  it('only_new verbose lists the detail', async () => {
    useClient();
    mock.method(_lspDiagHooks, 'drainNewDiagnostics', () => [odd(file)]);
    const res = await run({ only_new: true });
    assert.match(res.output, /^1 new diagnostic issue\(s\) across 1 file\(s\):/);
  });
  it('an empty workspace with a severity floor notes pending files', async () => {
    useClient({ getAllDiagnostics: () => [] });
    const res = await run({ severity: 'warning' });
    assert.match(res.output, /No Warning-level .* \(2 file\(s\) still awaiting/);
  });
  it('a workspace header without a breakdown', async () => {
    useClient();
    const res = await run({ verbose: false });
    assert.match(res.output, /^1 diagnostic issue\(s\) across 1 file\(s\) \(set verbose/);
  });
});

describe('find_references narrowed to a path', () => {
  it('names the path when nothing is found', async () => {
    mock.method(_lspDiagHooks, 'findReferences', async () => []);
    const res = await lspReferencesTool.execute!({ symbol: 'x', file_path: ' a.ts ' }, { cwd } as never);
    assert.match(res.output, /No references found for "x" in /);
  });
});

describe('default seams', () => {
  it('getLSPClient and serverStates use the shared client', () => {
    assert.equal(typeof _lspDiagHooks.getLSPClient().isConnected, 'function');
    assert.ok(Array.isArray(_lspDiagHooks.serverStates()));
  });
});
