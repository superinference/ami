// SessionManager best-effort paths: stat, unlink, rm, readdir and close failures
// (filesystem races) must skip the affected entry instead of aborting the sweep.
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { createRequire, syncBuiltinESMExports } from 'node:module';
import { SessionManager } from '../src/session';

const realFs = createRequire(import.meta.url)('fs') as typeof fs;

function patch<K extends keyof typeof fs>(name: K, impl: (orig: (typeof fs)[K], ...a: any[]) => unknown): () => void { // eslint-disable-line @typescript-eslint/no-explicit-any
  const orig = (realFs[name] as (...a: unknown[]) => unknown).bind(realFs) as (typeof fs)[K];
  const m = mock.method(realFs, name as never, ((...a: unknown[]) => impl(orig, ...a)) as never);
  syncBuiltinESMExports();
  return () => { (m as unknown as { mock: { restore(): void } }).mock.restore(); syncBuiltinESMExports(); };
}

function session(id: string, extra: Record<string, unknown> = {}) {
  const now = new Date().toISOString();
  return { id, messages: [{ role: 'user', content: `hello ${id}` }], createdAt: now, updatedAt: now, model: 'zeta-m', provider: 'p', cwd: '/w', ...extra } as never;
}

let dir: string;
let sm: SessionManager;
beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-sess-'));
  sm = new SessionManager(dir, dir);
});
afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));

describe('session store races', () => {
  it('list keeps a session whose stat raced', () => {
    sm.save(session('s-a'));
    sm.save(session('s-b'));
    const restore = patch('statSync', (orig, p: string, ...rest: unknown[]) => {
      if (String(p).endsWith('s-a.json')) throw new Error('raced');
      return (orig as (...a: unknown[]) => unknown)(p, ...rest);
    });
    let ids: string[];
    try {
      ids = sm.list().map((e) => e.id);
    } finally {
      restore();
    }
    assert.ok(ids.includes('s-b'));
  });

  it('delete tolerates a blob dir that cannot be removed', () => {
    sm.save(session('s-del'));
    const restore = patch('rmSync', () => { throw new Error('busy'); });
    try {
      assert.doesNotThrow(() => sm.delete('s-del'));
    } finally {
      restore();
    }
    assert.equal(sm.load('s-del'), null);
  });

  it('cleanup skips an invalid stem and a file that cannot be deleted', () => {
    sm.save(session('s-old'));
    const old = new Date(Date.now() - 40 * 86400_000);
    fs.utimesSync(path.join(dir, 's-old.json'), old, old);
    fs.writeFileSync(path.join(dir, 'a..b.json'), JSON.stringify({ id: 'a..b', messages: [] }));
    fs.utimesSync(path.join(dir, 'a..b.json'), old, old);
    const restore = patch('unlinkSync', () => { throw new Error('locked'); });
    try {
      assert.equal(sm.cleanupOldSessions(30), 0);
    } finally {
      restore();
    }
    assert.ok(fs.existsSync(path.join(dir, 'a..b.json')));
  });

  it('the orphan blob sweep survives a stat failure and an unreadable base', () => {
    const blobs = path.join(dir, 'blobs');
    fs.mkdirSync(path.join(blobs, 'ghost'), { recursive: true });
    let calls = 0;
    const restoreStat = patch('statSync', (orig, p: string, ...rest: unknown[]) => {
      if (String(p).endsWith(`${path.sep}ghost`)) throw new Error('raced');
      return (orig as (...a: unknown[]) => unknown)(p, ...rest);
    });
    const restoreReaddir = patch('readdirSync', (orig, p: string, ...rest: unknown[]) => {
      if (String(p) === blobs && ++calls > 1) throw new Error('gone');
      return (orig as (...a: unknown[]) => unknown)(p, ...rest);
    });
    try {
      assert.equal(sm.cleanupOrphanedBlobs(), 0);
    } finally {
      restoreReaddir();
      restoreStat();
    }
    assert.ok(fs.existsSync(path.join(blobs, 'ghost')));
  });

  it('a lite read whose close fails still returns the metadata', () => {
    sm.save(session('s-lite'));
    const restore = patch('closeSync', () => { throw new Error('closed'); });
    let meta: { id?: string } | null;
    try {
      meta = sm.readSessionMetaLite(path.join(dir, 's-lite.json'));
    } finally {
      restore();
    }
    assert.equal(meta?.id, 's-lite');
  });

  it('title search skips an unreadable file and a session without a title', () => {
    sm.save(session('s-t1', { customTitle: 'Zeta work' }));
    sm.save(session('s-t2'));
    fs.writeFileSync(path.join(dir, 's-bad.json'), '{not json');
    assert.deepEqual(sm.searchByTitle('Zeta').map((s) => s.id), ['s-t1']);
  });
});
