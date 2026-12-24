import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { KeychainSecretStore } from '../src/mcp/secret-store';

const bin = fs.mkdtempSync(path.join(os.tmpdir(), 'fake-secret-tool-'));
after(() => fs.rmSync(bin, { recursive: true, force: true }));
fs.writeFileSync(path.join(bin, 'secret-tool'), '#!/bin/sh\nif [ "$1" = lookup ]; then printf "s3cret\\n"; exit 0; fi\nexit 3\n', { mode: 0o755 });

const withPath = async (p: string, fn: () => Promise<void>) => {
  const prev = process.env.PATH;
  process.env.PATH = p;
  try { await fn(); } finally { process.env.PATH = prev; }
};

describe('KeychainSecretStore default spawn (linux secret-tool)', () => {
  it('reads a secret on success and reports a numeric failure code on delete', async () => {
    await withPath(`${bin}:${process.env.PATH}`, async () => {
      const store = new KeychainSecretStore({ platform: 'linux' });
      assert.equal(await store.getKeychainSecret('acct'), 's3cret');
      assert.equal(await store.deleteKeychainSecret('acct'), false);
    });
  });
  it('treats a missing secret-tool binary as not found', async () => {
    await withPath(bin + '-missing', async () => {
      const store = new KeychainSecretStore({ platform: 'linux' });
      assert.equal(await store.getKeychainSecret('acct'), undefined);
    });
  });
});
