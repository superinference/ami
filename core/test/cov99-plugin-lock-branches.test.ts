import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { hashPluginTree, parsePluginLockEntry, parsePluginLockfile, emptyPluginLockfile } from '../src/plugins-hash-plugin-tree';

const hash = 'sha256-' + 'a'.repeat(64);

function validHash(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-plugin-hash-'));
  try { return hashPluginTree(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
}

describe('plugin tree hashing', () => {
  it('is independent of creation order and sensitive to link targets', () => {
    const a = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-plugin-a-'));
    const b = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-plugin-b-'));
    try {
      for (const name of ['z', 'a', 'm']) fs.writeFileSync(path.join(a, name), name);
      for (const name of ['m', 'a', 'z']) fs.writeFileSync(path.join(b, name), name);
      assert.equal(hashPluginTree(a), hashPluginTree(b));
      fs.symlinkSync('a', path.join(a, 'link'));
      fs.symlinkSync('z', path.join(b, 'link'));
      assert.notEqual(hashPluginTree(a), hashPluginTree(b));
    } finally {
      fs.rmSync(a, { recursive: true, force: true });
      fs.rmSync(b, { recursive: true, force: true });
    }
  });
});

describe('plugin lock entries', () => {
  const contentHash = validHash() || hash;
  const base = { contentHash, consentFingerprint: ' fp ' };

  it('fills defaults for every optional or malformed field', () => {
    const entry = parsePluginLockEntry('k', { ...base, version: ' ', source: 3, installedAt: -1, resolvedCommit: 'nope', pluginKey: 7 });
    assert.deepEqual(entry, { pluginKey: 'k', version: '0.0.0', source: '', resolvedCommit: null, contentHash, consentFingerprint: 'fp', installedAt: 0 });
    assert.equal(parsePluginLockEntry('k', { ...base, installedAt: Infinity })?.installedAt, 0);
  });

  it('rejects entries that cannot be verified', () => {
    for (const bad of [null, 'x', [], { ...base, pluginKey: 'other' }, { ...base, contentHash: 5 }, { ...base, consentFingerprint: 5 }, { ...base, consentFingerprint: '  ' }]) {
      assert.equal(parsePluginLockEntry('k', bad), null);
    }
  });

  it('treats a malformed lockfile as empty', () => {
    for (const bad of [null, 3, [], { version: 2 }, { version: 1 }, { version: 1, plugins: [] }]) {
      assert.deepEqual(parsePluginLockfile(bad), emptyPluginLockfile());
    }
    assert.deepEqual(Object.keys(parsePluginLockfile({ version: 1, plugins: { k: base, junk: 1 } }).plugins), ['k']);
  });
});
