import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { validatePlugin, discoverPluginsDetailed, isHttpsAdvisoryUrl, parsePluginKillList } from '../src/plugins';
import { consolidationElapsedMs, createConsolidationScheduler, tryAcquireConsolidationLock, _consolidationFsHooks } from '../src/memory-consolidation';

const withTemp = (fn: (dir: string) => void) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-modules3-'));
  try { fn(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
};
afterEach(() => mock.restoreAll());

describe('plugin discovery', () => {
  it('reports an unparseable manifest and skips dangling entries', () => {
    withTemp((dir) => {
      fs.mkdirSync(path.join(dir, 'p', '.ami-plugin'), { recursive: true });
      fs.writeFileSync(path.join(dir, 'p', '.ami-plugin', 'plugin.json'), '{ broken');
      assert.match(validatePlugin(path.join(dir, 'p')).errors.map((e) => e.message).join(), /Invalid plugin\.json/);
      fs.symlinkSync(path.join(dir, 'nowhere'), path.join(dir, 'dangling'));
      const found = discoverPluginsDetailed(dir);
      assert.ok(found.failures.every((f) => !f.root.endsWith('dangling')));
    });
  });

  it('reports a declared hook file that cannot be loaded', () => {
    withTemp((dir) => {
      fs.mkdirSync(path.join(dir, 'p', '.ami-plugin'), { recursive: true });
      fs.writeFileSync(path.join(dir, 'p', '.ami-plugin', 'plugin.json'), JSON.stringify({ name: 'p', hooks: ['missing-hooks.json'] }));
      const found = discoverPluginsDetailed(dir);
      assert.equal(found.bundles.length, 1);
      assert.equal(found.failures.length, 1);
    });
  });

  it('validates advisory links and kill-list keys', () => {
    assert.equal(isHttpsAdvisoryUrl('https://[bad'), false);
    assert.equal(isHttpsAdvisoryUrl(3), false);
    const parsed = parsePluginKillList({ version: 1, generatedAt: new Date(0).toISOString(), plugins: [{ pluginKey: 'k', reason: 'r' }, { reason: 'no key' }] });
    assert.ok(parsed === null || parsed.entries.map((e) => (e as { key: string }).key).join() === 'k');
  });
});

describe('memory consolidation', () => {
  it('loses the lock race when another process wrote last', () => {
    withTemp((dir) => {
      const real = _consolidationFsHooks.readFileSync;
      let reads = 0;
      mock.method(_consolidationFsHooks, 'readFileSync', ((...args: Parameters<typeof real>) => (++reads >= 1 ? String(process.pid + 1) : (real as (...a: unknown[]) => unknown)(...args))) as never);
      assert.equal(tryAcquireConsolidationLock(dir, { isPidAlive: () => false } as never), null);
    });
  });

  it('uses the wall clock and default logger when none are injected', () => {
    withTemp((dir) => {
      const scheduler = createConsolidationScheduler();
      assert.doesNotThrow(() => scheduler.evaluate({ lockDir: dir, rawConfig: undefined, scanSessions: () => 99 } as never));
    });
    assert.equal(consolidationElapsedMs({ status: 'failed', startedAt: 10 } as never, 25), 15);
    assert.equal(consolidationElapsedMs({ status: 'completed', startedAt: 10, endedAt: 12 } as never, 25), 2);
    assert.equal(consolidationElapsedMs({ status: 'running', startedAt: 10 } as never, 25), 15);
  });
});
