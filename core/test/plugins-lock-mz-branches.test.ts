import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { emptyPluginLockfile, hashPluginTree, parsePluginLockfile, upsertPluginLock } from '../src/plugins-hash-plugin-tree';

const HASH = 'a'.repeat(64);

describe('plugin lockfile entries', () => {
  it('defaults the optional fields when they are malformed', () => {
    const lock = parsePluginLockfile({ version: 1, plugins: { p: { contentHash: HASH, consentFingerprint: ' fp ', resolvedCommit: 'nothex', version: '  ', source: 3, installedAt: -1 } } });
    assert.deepEqual(lock.plugins.p, { pluginKey: 'p', version: '0.0.0', source: '', resolvedCommit: null, contentHash: HASH, consentFingerprint: 'fp', installedAt: 0 });
  });
  it('keeps valid optional fields', () => {
    const commit = 'b'.repeat(40);
    const lock = parsePluginLockfile({ version: 1, plugins: { p: { pluginKey: 'p', contentHash: HASH, consentFingerprint: 'fp', resolvedCommit: commit, version: '1.2.0', source: 'git', installedAt: 5 } } });
    assert.equal(lock.plugins.p.resolvedCommit, commit);
    assert.equal(lock.plugins.p.version, '1.2.0');
    assert.equal(lock.plugins.p.source, 'git');
    assert.equal(lock.plugins.p.installedAt, 5);
  });
  it('upsert replaces by key without touching the input', () => {
    const base = emptyPluginLockfile();
    const entry = { pluginKey: 'k', version: '1', source: '', resolvedCommit: null, contentHash: HASH, consentFingerprint: 'f', installedAt: 0 };
    const next = upsertPluginLock(base, entry);
    assert.deepEqual(base.plugins, {});
    assert.deepEqual(upsertPluginLock(next, { ...entry, version: '2' }).plugins.k.version, '2');
  });
});

describe('hashPluginTree ordering', () => {
  it('is independent of creation order', () => {
    const a = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-hash-a-'));
    const b = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-hash-b-'));
    try {
      for (const n of ['z', 'a', 'm']) fs.writeFileSync(path.join(a, n), n);
      for (const n of ['m', 'z', 'a']) fs.writeFileSync(path.join(b, n), n);
      assert.equal(hashPluginTree(a), hashPluginTree(b));
    } finally {
      fs.rmSync(a, { recursive: true, force: true });
      fs.rmSync(b, { recursive: true, force: true });
    }
  });
});
