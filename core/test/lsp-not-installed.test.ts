import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';

import { LSPClient } from '../src/lsp/client';
import { collectLspHealthErrors } from '../src/lsp/health-monitor';
import { registerLspServers, resetLspServers } from '../src/lsp/config';

/**
 * A language server that is simply NOT INSTALLED is an optional-enhancement gap, not a
 * failure: no red health error, a distinct `not-installed` kind, and a one-time install
 * affordance. A server that is installed but CRASHES stays a real failure.
 */
function client(installed: boolean): LSPClient {
  const c = new LSPClient();
  c._isBinaryInstalled = () => installed;
  c._sleep = async () => {};
  return c;
}

afterEach(() => {
  resetLspServers();
  delete process.env.AMI_LSP;
});

describe('LSP server not installed', () => {
  it('is classified not-installed and raises NO health error', async () => {
    registerLspServers({ nolang: { command: 'definitely-not-a-real-lsp-bin', extensionToLanguage: { '.nol': 'nolang' } } });
    const c = client(false);
    const health: unknown[] = [];
    c.onHealthError((e) => health.push(e));
    assert.equal(await c.ensureServer('nolang', process.cwd()), false);
    assert.deepEqual(health, [], 'a missing optional server must not toast as a failure');
    const st = c.getServerStatus('nolang');
    assert.equal(st?.errorKind, 'not-installed');
  });

  it('is not reported by the polling health monitor either', async () => {
    registerLspServers({ nolang: { command: 'definitely-not-a-real-lsp-bin', extensionToLanguage: { '.nol': 'nolang' } } });
    const c = client(false);
    await c.ensureServer('nolang', process.cwd());
    const { errors } = collectLspHealthErrors({ status: 'success' }, c.getAllServerStatus());
    assert.deepEqual(errors, []);
  });

  it('notifies not-installed listeners once per language with the missing command', async () => {
    registerLspServers({ nolang: { command: 'definitely-not-a-real-lsp-bin', extensionToLanguage: { '.nol': 'nolang' } } });
    const c = client(false);
    const seen: { language: string; command: string }[] = [];
    c.onNotInstalled((e) => seen.push(e));
    await c.ensureServer('nolang', process.cwd());
    await c.ensureServer('nolang', process.cwd());
    assert.equal(seen.length, 1);
    assert.equal(seen[0]!.language, 'nolang');
    assert.match(seen[0]!.command, /definitely-not-a-real-lsp-bin/);
  });

  it('clearNotInstalled forgets the verdict so the next use re-resolves and re-reports', async () => {
    registerLspServers({ nolang: { command: 'definitely-not-a-real-lsp-bin', extensionToLanguage: { '.nol': 'nolang' } } });
    const c = client(false);
    const seen: unknown[] = [];
    c.onNotInstalled((e) => seen.push(e));
    await c.ensureServer('nolang', process.cwd());
    assert.equal(c.getServerStatus('nolang')?.errorKind, 'not-installed');
    c.clearNotInstalled('nolang');
    assert.equal(c.getServerStatus('nolang'), undefined, 'the stale not-installed status is gone');
    await c.ensureServer('nolang', process.cwd());
    assert.equal(seen.length, 2, 'a still-missing server is reported again after the clear');
  });

  it('clearNotInstalled leaves a real failure alone', async () => {
    registerLspServers({ nolang: { command: 'definitely-not-a-real-lsp-bin', extensionToLanguage: { '.nol': 'nolang' } } });
    const c = client(false);
    (c as unknown as { setStatus(l: string, p: object): void }).setStatus('nolang', { state: 'error', lastError: 'crashed', errorKind: 'failed' });
    c.clearNotInstalled('nolang');
    assert.equal(c.getServerStatus('nolang')?.errorKind, 'failed');
  });

  it('AMI_LSP=off starts nothing and records nothing', async () => {
    process.env.AMI_LSP = 'off';
    registerLspServers({ nolang: { command: 'definitely-not-a-real-lsp-bin', extensionToLanguage: { '.nol': 'nolang' } } });
    const c = client(false);
    const seen: unknown[] = [];
    c.onNotInstalled((e) => seen.push(e));
    assert.equal(await c.ensureServer('nolang', process.cwd()), false);
    assert.deepEqual(seen, []);
    assert.equal(c.getServerStatus('nolang'), undefined);
  });
});
