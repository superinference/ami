import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { DEFAULT_LSP_SERVERS } from '../src/lsp/config';
import { LSP_INSTALL_HINTS, installHintFor } from '../src/lsp/install-hints';
import { LSPClient } from '../src/lsp/client';

// Gate: a server added to DEFAULT_LSP_SERVERS without Linux/macOS/Windows install
// hints fails here, so a missing server is never a dead end on any OS.
describe('LSP install hints', () => {
  it('every built-in server has non-empty hints for linux, darwin and win32', () => {
    for (const lang of Object.keys(DEFAULT_LSP_SERVERS)) {
      const h = LSP_INSTALL_HINTS[lang];
      assert.ok(h, `no install hints for "${lang}"`);
      for (const os of ['linux', 'darwin', 'win32'] as const) {
        assert.ok(h[os].length > 0 && h[os].every((c) => c.trim()), `"${lang}" lacks ${os} hint`);
      }
    }
  });
  it('has no hints for languages that are not built in', () => {
    for (const lang of Object.keys(LSP_INSTALL_HINTS)) assert.ok(DEFAULT_LSP_SERVERS[lang], `stale hint "${lang}"`);
  });
  it('formats per platform and returns "" for unknown languages', () => {
    assert.match(installHintFor('go', 'darwin'), /macOS.*brew install gopls/);
    assert.match(installHintFor('c', 'win32'), /Windows.*winget install LLVM/);
    assert.match(installHintFor('c', 'linux'), /Linux.*apt install clangd/);
    assert.equal(installHintFor('nope', 'linux'), '');
  });
  it('the not-installed diagnostic names the exact install command for the OS', async () => {
    const client = new LSPClient();
    client._isBinaryInstalled = () => false;
    client._platform = 'win32';
    assert.equal(await client.ensureServer('c', process.cwd()), false);
    const msg = client.getServerStatus('c')?.lastError;
    assert.match(String(msg), /Install \(Windows\): winget install LLVM\.LLVM/);
  });
});
