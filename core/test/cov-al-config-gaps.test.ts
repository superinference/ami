/**
 * config.ts remaining branches: watcher failure arms, write-path fault tolerance,
 * the skill-usage persistence helpers and the memory resolvers.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  ConfigService, configTimerHooks, configLockHooks, fsHooks, markInternalWrite, resetConfigSnapshot,
  backupConfigBeforeWrite, safeWriteConfig, resetConfigToDefault, updateConfigFile, markPreferenceShown,
  recordNoticeSeen, saveDeepLinkTerminal, loadPersistedSkillUsage, persistSkillUsageStat,
  recordSkillUsageDebounced, resolveAutoMemorySetting, resolveConfiguredExternalMemoryImports,
  loadManagedConfigSafe, CONFIG_WRITE_DISPLAY_THRESHOLD, MAX_CONFIG_BACKUPS, MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV,
} from '../src/config';

const ENV = ['HOME', 'USERPROFILE', 'SUPERINFERENCE_MANAGED_CONFIG', 'SUPERINFERENCE_DATA_DIR', MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV];
let saved: Record<string, string | undefined> = {};
let dirs: string[] = [];
const temp = () => { const d = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-config-al-')); dirs.push(d); return d; };
const write = (file: string, text: string) => { fs.mkdirSync(path.dirname(file), { recursive: true }); fs.writeFileSync(file, text); };
const boom = () => { throw new Error('io fault'); };

beforeEach(() => {
  saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]));
  process.env.HOME = temp();
  process.env.SUPERINFERENCE_DATA_DIR = temp();
  delete process.env.USERPROFILE;
  delete process.env.SUPERINFERENCE_MANAGED_CONFIG;
});
afterEach(() => {
  mock.restoreAll();
  resetConfigSnapshot();
  for (const k of ENV) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
  dirs = [];
});

function fakeTimers() {
  const pending = new Map<number, () => void>();
  let next = 1;
  const arm = ((fn: () => void) => { const id = next++; pending.set(id, fn); return { id, unref() {} } as never; }) as never;
  const disarm = ((h: { id: number }) => { pending.delete(h.id); }) as never;
  mock.method(configTimerHooks, 'setTimeout', arm);
  mock.method(configTimerHooks, 'clearTimeout', disarm);
  mock.method(configTimerHooks, 'setInterval', arm);
  mock.method(configTimerHooks, 'clearInterval', disarm);
  return { pending, flush() { for (const [id, fn] of [...pending]) { pending.delete(id); fn(); } } };
}

/** A watcher fake whose close() throws (an already-dead handle). */
function deadWatcher(): fs.FSWatcher {
  const w = new EventEmitter() as unknown as fs.FSWatcher & { unref(): void };
  (w as unknown as { close: () => void }).close = boom;
  (w as unknown as { unref: () => void }).unref = () => {};
  return w;
}

type Internals = Record<string, unknown> & {
  ensureGlobalWatch(): void; ensureManagedWatch(): void; ensureWatch(): void; onWatcherError(e?: unknown): void;
  onWatchEvent(f: string | null): void; onGlobalWatchEvent(f: string | null): void; applyDeletion(): void;
};

describe('ConfigService failure arms', () => {
  it('global watcher error with a dead handle drops the watcher', () => {
    fs.mkdirSync(path.join(process.env.HOME!, '.ami'), { recursive: true });
    const w = deadWatcher();
    mock.method(fsHooks, 'watch', () => w);
    const svc = new ConfigService(temp(), { watchGlobal: true }) as unknown as Internals & ConfigService;
    svc.ensureGlobalWatch();
    assert.equal(svc.globalWatcher, w);
    w.emit('error', new Error('EIO'));
    assert.equal(svc.globalWatcher, null);
  });

  it('global watch() throwing leaves global hot-reload off', () => {
    fs.mkdirSync(path.join(process.env.HOME!, '.ami'), { recursive: true });
    mock.method(fsHooks, 'watch', boom);
    const svc = new ConfigService(temp(), { watchGlobal: true }) as unknown as Internals & ConfigService;
    svc.ensureGlobalWatch();
    assert.equal(svc.globalWatcher, null);
  });

  it('an internal write to the global file is not treated as a change', () => {
    const t = fakeTimers();
    const svc = new ConfigService(temp(), { watchGlobal: true }) as unknown as Internals & ConfigService;
    markInternalWrite(path.join(process.env.HOME!, '.ami', 'config.json'));
    svc.onGlobalWatchEvent('config.json');
    assert.equal(t.pending.size, 0);
  });

  it('managed watch is a no-op while its directory is absent', () => {
    process.env.SUPERINFERENCE_MANAGED_CONFIG = path.join(temp(), 'missing', 'config.json');
    const svc = new ConfigService(temp(), { watchManaged: true }) as unknown as Internals & ConfigService;
    svc.ensureManagedWatch();
    assert.equal(svc.managedWatcher, null);
  });

  it('project watch() throwing schedules a retry that re-runs only while started', () => {
    const t = fakeTimers();
    const cwd = temp();
    fs.mkdirSync(path.join(cwd, '.ami'));
    mock.method(fsHooks, 'watch', boom);
    const svc = new ConfigService(cwd, { fallbackPollMs: 0 }) as unknown as Internals & ConfigService;
    svc.started = true;
    svc.ensureWatch();
    assert.equal(t.pending.size, 1);
    t.flush(); // retry runs ensureWatch → throws again → schedules again
    assert.equal(t.pending.size, 1);
    svc.started = false;
    t.flush(); // stopped: the retry does nothing
    assert.equal(t.pending.size, 0);
  });

  it('watcher error with a dead handle clears it', () => {
    const svc = new ConfigService(temp()) as unknown as Internals & ConfigService;
    svc.watcher = deadWatcher();
    svc.onWatcherError(new Error('EIO'));
    assert.equal(svc.watcher, null);
  });

  it('ignores other filenames and re-arms the debounce on repeated events', async () => {
    const t = fakeTimers();
    const svc = new ConfigService(temp()) as unknown as Internals & ConfigService;
    svc.onWatchEvent('other.json');
    assert.equal(t.pending.size, 0);
    svc.onWatchEvent('config.json');
    svc.onWatchEvent('config.json');
    assert.equal(t.pending.size, 1);
    await svc.stop();
    assert.equal(svc.debounceTimer, null);
  });

  it('reload returns false when the file is missing', () => {
    const svc = new ConfigService(temp());
    assert.equal(svc.reload(), false);
  });

  it('reload survives a throwing onConfigChange callback', () => {
    const cwd = temp();
    const svc = new ConfigService(cwd, { env: {} });
    svc.onConfigChange(() => { throw new Error('cb'); });
    write(path.join(cwd, '.ami', 'config.json'), '{"model":"m2"}');
    resetConfigSnapshot();
    assert.equal(svc.reload(), true);
  });

  it('applyDeletion survives a throwing onConfigChange callback', () => {
    const cwd = temp();
    write(path.join(cwd, '.ami', 'config.json'), '{"model":"m"}');
    const svc = new ConfigService(cwd) as unknown as Internals & ConfigService;
    svc.onConfigChange(() => { throw new Error('cb'); });
    svc.applyDeletion();
    assert.deepEqual(svc.get(), {});
  });
});

describe('loadManagedConfigSafe', () => {
  it('treats a broken managed file as absent', () => {
    const p = path.join(temp(), 'managed.json');
    write(p, '{ broken');
    process.env.SUPERINFERENCE_MANAGED_CONFIG = p;
    process.env[MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV] = '1';
    mock.method(fsHooks, 'readFileSync', boom);
    assert.equal(loadManagedConfigSafe(), null);
  });
});

describe('memory resolvers', () => {
  it('resolveAutoMemorySetting: nearest boolean wins; none → undefined', () => {
    const cwd = temp();
    assert.equal(resolveAutoMemorySetting(cwd), undefined);
    write(path.join(process.env.HOME!, '.ami', 'config.json'), '{"autoMemoryEnabled":false}');
    resetConfigSnapshot();
    assert.equal(resolveAutoMemorySetting(cwd), false);
  });

  it('resolveConfiguredExternalMemoryImports defaults to blocked with no roots', () => {
    const r = resolveConfiguredExternalMemoryImports(temp());
    assert.deepEqual(r, { approved: false, roots: [] });
  });
});

describe('skill usage persistence', () => {
  it('persists, reads back, debounces and fails soft', () => {
    assert.deepEqual(loadPersistedSkillUsage(), {});
    const last = new Map<string, number>();
    assert.equal(recordSkillUsageDebounced('', last), false);
    assert.equal(recordSkillUsageDebounced('s', last, 1_000_000), true);
    assert.equal(recordSkillUsageDebounced('s', last, 1_000_001), false);
    resetConfigSnapshot();
    assert.equal(loadPersistedSkillUsage().s?.usageCount, 1);
    mock.method(configLockHooks, 'withFileLockSync', boom);
    assert.equal(persistSkillUsageStat('s'), false);
    delete process.env.HOME;
    assert.equal(persistSkillUsageStat('s'), false);
  });

  it('best-effort global writers return false when the lock throws', () => {
    mock.method(configLockHooks, 'withFileLockSync', boom);
    assert.equal(markPreferenceShown('p'), false);
    assert.equal(recordNoticeSeen('n', 3), false);
    assert.equal(saveDeepLinkTerminal('term'), false);
  });
});

describe('write path fault tolerance', () => {
  it('backupConfigBeforeWrite: unreadable → null; write fault → null; failed prune is tolerated', () => {
    const f = path.join(temp(), 'config.json');
    write(f, '{}');
    const readMock = mock.method(fsHooks, 'readFileSync', boom);
    assert.equal(backupConfigBeforeWrite(f), null);
    readMock.mock.restore();
    mock.method(fsHooks, 'writeFileSync', boom);
    assert.equal(backupConfigBeforeWrite(f), null);
    mock.restoreAll();
    for (let i = 0; i < MAX_CONFIG_BACKUPS + 1; i++) write(`${f}.backup-${1000 + i}`, '{}');
    mock.method(fsHooks, 'unlinkSync', boom);
    const p = backupConfigBeforeWrite(f, 10_000_000);
    assert.equal(p, `${f}.backup-10000000`);
  });

  it('safeWriteConfig: chmod fault tolerated; rename fault falls back to a direct write', () => {
    const f = path.join(temp(), 'config.json');
    write(f, '{}');
    mock.method(fsHooks, 'chmodSync', boom);
    mock.method(fsHooks, 'renameSync', boom);
    mock.method(fsHooks, 'unlinkSync', boom);
    safeWriteConfig(f, { a: 1 });
    assert.deepEqual(JSON.parse(fs.readFileSync(f, 'utf-8')), { a: 1 });
  });

  it('safeWriteConfig: a failed write rethrows after a best-effort cleanup', () => {
    const f = path.join(temp(), 'config.json');
    mock.method(fsHooks, 'writeFileSync', () => { throw new Error('disk full'); });
    mock.method(fsHooks, 'unlinkSync', boom);
    assert.throws(() => safeWriteConfig(f, { a: 1 }), /disk full/);
  });

  it('warns once when the global config is written at the display threshold', () => {
    const g = path.join(process.env.HOME!, '.ami', 'config.json');
    for (let i = 0; i < CONFIG_WRITE_DISPLAY_THRESHOLD + 1; i++) safeWriteConfig(g, { i });
    assert.deepEqual(JSON.parse(fs.readFileSync(g, 'utf-8')), { i: CONFIG_WRITE_DISPLAY_THRESHOLD });
  });

  it('resetConfigToDefault resets an unreadable file without a backup', () => {
    const f = path.join(temp(), 'config.json');
    write(f, '{ broken');
    const realRead = fsHooks.readFileSync;
    let first = true;
    mock.method(fsHooks, 'readFileSync', ((p: fs.PathOrFileDescriptor, o?: unknown) => {
      if (first && p === f) { first = false; throw new Error('EACCES'); }
      return realRead(p, o as BufferEncoding);
    }) as typeof fs.readFileSync);
    const r = resetConfigToDefault(f);
    assert.equal(r.hadExisting, false);
    assert.equal(r.backupPath, null);
  });

  it('updateConfigFile tolerates a failed lock-dir mkdir', () => {
    const f = path.join(temp(), 'sub', 'config.json');
    const realMkdir = fsHooks.mkdirSync;
    let first = true;
    mock.method(fsHooks, 'mkdirSync', ((p: fs.PathLike, o?: fs.MakeDirectoryOptions) => {
      if (first) { first = false; throw new Error('EPERM'); }
      return realMkdir(p, o);
    }) as typeof fs.mkdirSync);
    mock.method(configLockHooks, 'withFileLockSync', ((_t: string, fn: () => unknown) => fn()) as never);
    const r = updateConfigFile(f, (c) => ({ ...c, a: 1 } as never));
    assert.equal(r.written, true);
  });
});
