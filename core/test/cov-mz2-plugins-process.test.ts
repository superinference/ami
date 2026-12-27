// Edge branches of plugin discovery/kill-list parsing, TOML command knobs,
// process-growth streaks, the stall watchdog and workflow display names.
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { discoverPluginsDetailed, parsePluginKillList } from '../src/plugins';
import { applyCommandKnobs, parseTomlString } from '../src/plugins-derive-command-description';
import type { CommandDefinition } from '../src/plugins-command-definition';
import { createProcessGrowthState, evaluateProcessGrowth } from '../src/process-growth';
import { readFormattedTaskOutput, runStallWatchdogTick } from '../src/process-manager-stall-watchdog';
import { ProcessManager } from '../src/process-manager';

const dirs: string[] = [];
function tmp(prefix: string): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  dirs.push(d);
  return d;
}
after(() => { for (const d of dirs) fs.rmSync(d, { recursive: true, force: true }); });

describe('discoverPluginsDetailed hard manifest errors', () => {
  it('reports no plugin name when the manifest name is not a string', () => {
    const dir = tmp('core4-plug-');
    const root = path.join(dir, 'bad');
    fs.mkdirSync(path.join(root, '.ami-plugin'), { recursive: true });
    fs.writeFileSync(path.join(root, '.ami-plugin', 'plugin.json'), JSON.stringify({ name: 5, skills: '../escape' }));
    const { bundles, failures } = discoverPluginsDetailed(dir);
    assert.equal(bundles.length, 0);
    assert.equal(failures.length, 1);
    const err = failures[0]!.error as { type: string; plugin?: string };
    assert.equal(err.type, 'manifest-validation-error');
    assert.equal(err.plugin, undefined);
  });
});

describe('parsePluginKillList entry sources', () => {
  const at = '2026-01-01T00:00:00Z';
  it('reads entries from the plugins key and skips non-object entries', () => {
    const list = parsePluginKillList({ version: 1, generatedAt: at, plugins: [null, ['x'], 'str', { pluginKey: 'p@m', reason: 'bad' }] });
    assert.ok(list);
    assert.deepEqual(list!.entries.map(e => e.key), ['p@m']);
  });
  it('treats a list without entries or plugins as empty', () => {
    const list = parsePluginKillList({ version: 1, generatedAt: at });
    assert.ok(list);
    assert.equal(list!.entries.length, 0);
  });
});

describe('TOML command parsing', () => {
  it('reads a multi-line string whose opener line is empty', () => {
    assert.equal(parseTomlString('prompt = """\nline one\nline two"""\n', 'prompt'), 'line one\nline two');
  });
  it('reads the is-immediate alias when immediate is absent', () => {
    const cmd = { name: 'c', prompt: '' } as unknown as CommandDefinition;
    applyCommandKnobs(cmd, () => undefined, (k) => (k === 'is-immediate' ? true : undefined), () => undefined);
    assert.equal(cmd.immediate, true);
  });
});

describe('evaluateProcessGrowth without a previous sample', () => {
  it('opens a streak at the sample time when the growth floor is zero', () => {
    const state = createProcessGrowthState();
    const v = evaluateProcessGrowth(state, { atMs: 1000, hostDescendants: 3, scopes: new Map() },
      { growthPerSecond: 0, minRisingSamples: 1, sustainMs: 0, hostElevatedDescendants: 100 });
    assert.equal(state.streaks.size > 0, true);
    for (const s of state.streaks.values()) assert.equal(s.since, 1000);
    assert.ok(v.trips.length >= 1);
  });
});

describe('stall watchdog helpers', () => {
  it('returns the last size for a task that is no longer running', () => {
    const size = runStallWatchdogTick({
      taskId: 't', entry: { status: 'completed', kind: 'bash' } as never, lastSize: 42, now: 0, stallTailBytes: 10,
      getCurrentOutputSize: () => { throw new Error('not called'); },
      readTailForStallCheck: () => null, pauseTask: () => false, resumeTask: () => false, onStallDetected: () => 0,
    } as never);
    assert.equal(size, 42);
  });
  it('reports an unknown error code when the read fails without one', () => {
    const dir = tmp('core4-out-');
    const file = path.join(dir, 'out.txt');
    fs.writeFileSync(file, 'a\nb\n');
    class Boom extends RegExp { override test(): boolean { throw new Error('boom'); } }
    const r = readFormattedTaskOutput({ outputPath: file, tailLines: 0, filter: new Boom('a') });
    assert.match(r.output, /could not be read \(unknown\)/);
  });
});

describe('ProcessManager.displayName for a workflow run', () => {
  it('uses the workflow run name', () => {
    const dir = tmp('core4-pm-');
    const pm = new ProcessManager(dir);
    try {
      pm.registerAgent('wf1', { command: 'workflow', description: 'nightly flow', outputPath: path.join(dir, 'wf1.out'), abortFn: () => {}, kind: 'workflow' });
      const runs = pm.listWorkflowRuns();
      assert.equal(runs.length, 1);
      assert.equal(pm.displayName('wf1'), runs[0]!.name);
    } finally {
      pm.cleanup();
    }
  });
  it('falls back to the command when an entry has no description', () => {
    const dir = tmp('core4-pm-');
    const pm = new ProcessManager(dir);
    try {
      pm.registerAgent('b1', { command: 'zeta-cmd', description: '', outputPath: path.join(dir, 'b1.out'), abortFn: () => {}, kind: 'bash' });
      assert.equal(pm.displayName('b1'), 'zeta-cmd');
      assert.equal(pm.displayName('missing'), undefined);
    } finally {
      pm.cleanup();
    }
  });
});
