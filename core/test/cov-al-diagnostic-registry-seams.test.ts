// LSPDiagnosticRegistry failure arms: an unserialisable diagnostic, a dedup pass that
// throws, files with no diagnostics, and LRU eviction at a cap of one file.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { LSPDiagnosticRegistry } from '../src/lsp/diagnostic-registry';

const bad = (): Record<string, unknown> => ({ range: { n: 1n } });

describe('LSPDiagnosticRegistry failure arms', () => {
  it('keeps a diagnostic whose key cannot be built (no message)', () => {
    const reg = new LSPDiagnosticRegistry();
    reg.registerPendingLSPDiagnostic({ serverName: 's', files: [{ uri: 'file:///a.ts', diagnostics: [bad() as never] }] });
    const out = reg.checkForLSPDiagnostics();
    assert.equal(out[0].files[0].diagnostics.length, 1);
  });
  it('falls back to the raw files when dedup throws', () => {
    const reg = new LSPDiagnosticRegistry();
    (reg as unknown as { deduplicate: () => never }).deduplicate = () => { throw new Error('dedup broke'); };
    reg.registerPendingLSPDiagnostic({ serverName: 's', files: [{ uri: 'file:///b.ts', diagnostics: [{ message: 'm', severity: 'Error' } as never] }] });
    assert.equal(reg.checkForLSPDiagnostics()[0].files[0].diagnostics.length, 1);
  });
  it('returns nothing when every file is empty', () => {
    const reg = new LSPDiagnosticRegistry();
    reg.registerPendingLSPDiagnostic({ serverName: 's', files: [{ uri: 'file:///c.ts', diagnostics: [] }] });
    assert.deepEqual(reg.checkForLSPDiagnostics(), []);
  });
  it('evicts the least-recently delivered file at a cap of one', () => {
    const reg = new LSPDiagnosticRegistry(1);
    const d = { message: 'same', severity: 'Error' } as never;
    for (const uri of ['file:///x.ts', 'file:///y.ts']) {
      reg.registerPendingLSPDiagnostic({ serverName: 's', files: [{ uri, diagnostics: [d] }] });
      reg.checkForLSPDiagnostics();
    }
    // x.ts was evicted, so the same diagnostic is delivered again for it.
    reg.registerPendingLSPDiagnostic({ serverName: 's', files: [{ uri: 'file:///x.ts', diagnostics: [d] }] });
    assert.equal(reg.checkForLSPDiagnostics().length, 1);
  });
});
