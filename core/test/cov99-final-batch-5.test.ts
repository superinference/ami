import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import '../src/permissions';
import { lspDiagnosticsTool, _lspDiagHooks } from '../src/tools/lsp-diagnostics';
import type { ToolContext } from '../src/types';

const context = () => ({ cwd: '/', abortSignal: new AbortController().signal }) as unknown as ToolContext;
afterEach(() => mock.restoreAll());

const range = { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } };
const file = (severity: string) => ({ uri: 'file:///a.ts', diagnostics: [{ message: 'm', severity, range }] });
const client = (workspace: unknown[]) => ({
  isConnected: () => true, getAllDiagnostics: () => workspace,
  diagnostics: { hasBaseline: () => false }, getAllServerStatus: () => [],
});

describe('workspace diagnostic reports', () => {
  const run = (input: Record<string, unknown>, fresh: unknown[], workspace: unknown[] = fresh) => {
    mock.method(_lspDiagHooks, 'getLSPClient', () => client(workspace) as never);
    mock.method(_lspDiagHooks, 'drainNewDiagnostics', () => fresh as never);
    return lspDiagnosticsTool.execute(input, context());
  };

  it('filters newly drained findings by severity', async () => {
    const none = await run({ only_new: true, severity: 'error' }, [file('Hint')]);
    assert.match(none.output, /No new Error-level|No new error-level/i);
    const plain = await run({ only_new: true }, []);
    assert.equal(plain.output, 'No new diagnostics since the last check.');
  });

  it('summarises findings briefly or in full, with or without a severity breakdown', async () => {
    for (const severity of ['Error', 'Unrecognised']) {
      const brief = await run({ only_new: true, verbose: false }, [file(severity)]);
      assert.match(brief.output, /1 new diagnostic issue\(s\) across 1 file\(s\)/);
      assert.match(brief.output, /verbose: true/);
      const full = await run({ only_new: true, verbose: true }, [file(severity)]);
      assert.match(full.output, /a\.ts/);
      const all = await run({ verbose: false }, [], [file(severity)]);
      assert.match(all.output, /1 diagnostic issue\(s\) across 1 file\(s\)/);
    }
  });
});
