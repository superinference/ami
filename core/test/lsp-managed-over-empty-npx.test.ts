import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { LSPClient } from '../src/lsp/client';
import { registerLspServers } from '../src/lsp/config';
import { findManagedSpec } from '../src/lsp/managed-install';

describe('a TypeScript server AMI installed itself', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-lsp-npx-'));
  after(() => fs.rmSync(dir, { recursive: true, force: true }));

  // A server launched as the TypeScript default is, without that one's look at this machine's own TypeScript.
  registerLspServers({ zetalang: { command: 'npx', args: ['--no-install', 'typescript-language-server', '--stdio'], extensionToLanguage: { '.zetalang': 'zetalang' } } });

  /** A stand-in server that only records that it was started. */
  async function started(workspace: string): Promise<boolean> {
    const marker = path.join(workspace, 'started');
    const client = new LSPClient() as any;
    client._isBinaryInstalled = (name: string) => name === 'npx';
    client._managedLaunch = () => ({ command: process.execPath, args: ['-e', `require('fs').writeFileSync(${JSON.stringify(marker)}, '')`] });
    client._sleep = async () => {};
    await client.ensureServer('zetalang', workspace);
    await new Promise((resolve) => setTimeout(resolve, 1500));
    return fs.existsSync(marker);
  }

  it('is in the pinned catalog', () => {
    assert.equal(findManagedSpec('typescript')?.id, 'typescript-language-server');
  });

  it('is started when npx has no server to run', async () => {
    assert.equal(await started(fs.mkdtempSync(path.join(dir, 'bare-'))), true);
  });

  it('leaves a workspace\'s own server in charge', async () => {
    const own = fs.mkdtempSync(path.join(dir, 'own-'));
    fs.mkdirSync(path.join(own, 'node_modules', '.bin'), { recursive: true });
    fs.writeFileSync(path.join(own, 'node_modules', '.bin', 'typescript-language-server'), '');
    assert.equal(await started(own), false);
  });
});
