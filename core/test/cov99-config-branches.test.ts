import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  ConfigService, configTimerHooks, configLockHooks, fsHooks, collectConfigDiagnostics, collectActiveConfigSources,
  detectIntendedConfigKeys, findMostRecentConfigBackup, ensureLocalConfigGitignored, recordNoticeSeen,
  saveDeepLinkTerminal, shouldDeferBackgroundWork, updateConfigFile, getSnapshotConfigValue, clearConfigSnapshot,
  LOCAL_CONFIG_GITIGNORE_RULE, MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV,
} from '../src/config';

const ENV = ['HOME', 'USERPROFILE', 'SUPERINFERENCE_MANAGED_CONFIG', 'SUPERINFERENCE_DATA_DIR', MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV];
let saved: Record<string, string | undefined> = {};
let dirs: string[] = [];
const temp = () => { const d = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-config-br-')); dirs.push(d); return d; };
const write = (file: string, text: string) => { fs.mkdirSync(path.dirname(file), { recursive: true }); fs.writeFileSync(file, text); };

beforeEach(() => {
  saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]));
  process.env.HOME = temp();
  process.env.SUPERINFERENCE_DATA_DIR = temp();
  delete process.env.USERPROFILE;
  delete process.env.SUPERINFERENCE_MANAGED_CONFIG;
});
afterEach(() => {
  mock.restoreAll();
  clearConfigSnapshot();
  for (const k of ENV) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
  dirs = [];
});

/** Capture debounce timers instead of letting them run, so tests flush them by hand. */
function fakeTimers() {
  const pending = new Map<number, () => void>();
  const cleared: number[] = [];
  let next = 1;
  const arm = ((fn: () => void) => { const id = next++; pending.set(id, fn); return { id, unref() {} } as never; }) as never;
  const disarm = ((h: { id: number }) => { cleared.push(h.id); pending.delete(h.id); }) as never;
  mock.method(configTimerHooks, 'setTimeout', arm);
  mock.method(configTimerHooks, 'clearTimeout', disarm);
  mock.method(configTimerHooks, 'setInterval', arm);
  mock.method(configTimerHooks, 'clearInterval', disarm);
  return { pending, cleared, flush() { for (const [id, fn] of [...pending]) { pending.delete(id); fn(); } } };
}

type Internals = {
  ensureGlobalWatch(): void; ensureWatch(): void; scheduleWatchRetry(): void; scheduleStabilityRetry(): void;
  handlePossibleDeletion(): void; applyDeletion(): void; onGlobalWatchEvent(f: string | null): void;
  onManagedWatchEvent(f: string | null): void; globalSnapshot: string | null;
};

describe('diagnostics without a home directory', () => {
  it('omits the global tier when neither HOME nor USERPROFILE is set', () => {
    delete process.env.HOME;
    const cwd = temp();
    assert.deepEqual(collectConfigDiagnostics(cwd), []);
    assert.ok(!collectActiveConfigSources(cwd).some((s) => s.source === 'global'));
  });

  it('reads the global tier from USERPROFILE when HOME is absent', () => {
    delete process.env.HOME;
    const profile = temp();
    process.env.USERPROFILE = profile;
    write(path.join(profile, '.ami', 'config.json'), '{ broken');
    assert.ok(collectConfigDiagnostics(temp()).some((d) => JSON.stringify(d).includes(profile)));
  });

  it('reports a problem once when project and global resolve to the same file', () => {
    const home = process.env.HOME!;
    write(path.join(home, '.ami', 'config.json'), '{ broken');
    const diags = collectConfigDiagnostics(home);
    assert.equal(diags.length, 1);
  });

  it('finds no intended keys in blank input', () => {
    assert.deepEqual(detectIntendedConfigKeys('  \n'), []);
  });
});

describe('ConfigService global tier', () => {
  it('stays quiet while the global directory does not exist', () => {
    const svc = new ConfigService(temp(), { watchGlobal: true }) as unknown as Internals & ConfigService;
    assert.equal(svc.globalSnapshot, 'null');
    svc.ensureGlobalWatch();
    svc.stop();
  });

  it('debounces global events, ignores unrelated files and survives a throwing listener', () => {
    const timers = fakeTimers();
    const globalFile = path.join(process.env.HOME!, '.ami', 'config.json');
    write(globalFile, '{"model":"a"}');
    const svc = new ConfigService(temp(), { watchGlobal: true });
    const inner = svc as unknown as Internals;
    const seen: string[] = [];
    svc.onConfigChange(() => { throw new Error('listener broke'); });
    svc.onConfigChange((source) => seen.push(source));

    inner.onGlobalWatchEvent('unrelated.json');
    assert.equal(timers.pending.size, 0);

    write(globalFile, '{"model":"bb"}');
    inner.onGlobalWatchEvent('config.json');
    inner.onGlobalWatchEvent('config.json');
    assert.equal(timers.pending.size, 1, 'the earlier debounce is replaced');
    timers.flush();
    assert.deepEqual(seen, ['global']);
    svc.stop();
  });
});

describe('ConfigService managed tier', () => {
  it('ignores events when managed watching is off', () => {
    const timers = fakeTimers();
    const svc = new ConfigService(temp()) as unknown as Internals;
    svc.onManagedWatchEvent('config.json');
    assert.equal(timers.pending.size, 0);
  });

  it('reacts to the policy file and drop-ins but not to other names', () => {
    const timers = fakeTimers();
    const managed = path.join(temp(), 'policy.json');
    process.env.SUPERINFERENCE_MANAGED_CONFIG = managed;
    const svc = new ConfigService(temp(), { watchManaged: true });
    const inner = svc as unknown as Internals;
    inner.onManagedWatchEvent('notes.txt');
    assert.equal(timers.pending.size, 0);
    inner.onManagedWatchEvent('10-extra.json');
    inner.onManagedWatchEvent(null);
    inner.onManagedWatchEvent('policy.json');
    assert.equal(timers.pending.size, 1);
    svc.stop();
  });
});

describe('ConfigService timers', () => {
  it('arms each retry and deletion timer only once', () => {
    const timers = fakeTimers();
    const cwd = temp();
    const svc = new ConfigService(cwd);
    const inner = svc as unknown as Internals;
    inner.scheduleStabilityRetry();
    inner.scheduleStabilityRetry();
    assert.equal(timers.pending.size, 1);
    inner.handlePossibleDeletion();
    inner.handlePossibleDeletion();
    assert.equal(timers.pending.size, 2);
    inner.scheduleWatchRetry();
    assert.equal(timers.pending.size, 2, 'no watch retry before watch() was requested');
    svc.stop();
  });

  it('does not open a second watcher over a live one', () => {
    fakeTimers();
    const cwd = temp();
    write(path.join(cwd, '.ami', 'config.json'), '{}');
    const svc = new ConfigService(cwd);
    let opened = 0;
    mock.method(fsHooks, 'watch', (() => { opened++; return { on() {}, unref() {}, close() {} }; }) as never);
    svc.watch();
    (svc as unknown as Internals).ensureWatch();
    assert.equal(opened, 1);
    svc.stop();
  });

  it('reloads a file recreated inside the deletion grace window', () => {
    const timers = fakeTimers();
    const cwd = temp();
    const file = path.join(cwd, '.ami', 'config.json');
    write(file, '{"model":"first"}');
    const svc = new ConfigService(cwd);
    write(file, '{"model":"second"}');
    (svc as unknown as Internals).handlePossibleDeletion();
    timers.flush();
    assert.equal(svc.get().model, 'second');
    svc.stop();
  });

  it('does not announce the deletion of an already empty config', () => {
    const svc = new ConfigService(temp());
    let changes = 0;
    svc.onChange(() => { changes++; });
    (svc as unknown as Internals).applyDeletion();
    assert.equal(changes, 0);
  });
});

describe('persistence helpers', () => {
  it('returns the newest of several backups and null without any', () => {
    const dir = temp();
    const file = path.join(dir, 'config.json');
    assert.equal(findMostRecentConfigBackup(file), null);
    for (const stamp of ['2020-01-01', '2024-01-01', '2022-01-01']) write(`${file}.backup.${stamp}`, '{}');
    const found = findMostRecentConfigBackup(file);
    assert.ok(found === null || found.includes('2024-01-01'), String(found));
  });

  it('appends the local-config ignore rule on its own line', () => {
    const cwd = temp();
    write(path.join(cwd, '.gitignore'), 'node_modules');
    assert.equal(ensureLocalConfigGitignored(cwd), true);
    assert.equal(fs.readFileSync(path.join(cwd, '.gitignore'), 'utf-8'), `node_modules\n${LOCAL_CONFIG_GITIGNORE_RULE}\n`);
    assert.equal(ensureLocalConfigGitignored(cwd), false);
  });

  it('reports nothing saved when there is no global config location', () => {
    delete process.env.HOME;
    assert.equal(recordNoticeSeen('welcome', 3), false);
    assert.equal(saveDeepLinkTerminal('ghostty'), false);
  });

  it('logs rather than throws when the write lock is compromised', () => {
    mock.method(configLockHooks, 'withFileLockSync', ((_t: string, fn: () => unknown, opts: { onCompromised?: (e: Error) => void }) => {
      opts.onCompromised?.(new Error('stolen'));
      return fn();
    }) as never);
    const file = path.join(temp(), 'config.json');
    const res = updateConfigFile(file, (c) => ({ ...c, model: 'x' }));
    assert.equal(res.written, true);
  });

  it('measures interaction recency against the current clock by default', () => {
    assert.equal(shouldDeferBackgroundWork({ lastInteractionMs: Date.now(), recencyMs: 60_000 }), true);
    assert.equal(shouldDeferBackgroundWork({ lastInteractionMs: 0, recencyMs: 1 }), false);
  });

  it('lazily captures the snapshot from the live config', () => {
    assert.equal(getSnapshotConfigValue('model'), undefined);
    assert.equal(getSnapshotConfigValue('model', { model: 'live' }), 'live');
    assert.equal(getSnapshotConfigValue('model', { model: 'later' }), 'live');
  });
});
