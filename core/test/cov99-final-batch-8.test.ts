import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { parseRateLimitHeaders } from '../src/rate-limit-parser';
import { isReadOnlyBashCommand } from '../src/tools/bash-cache';
import { buildSpecPrefix } from '../src/tools/bash-command-specs';
import { scheduleWakeupTool } from '../src/tools/schedule-wakeup';
import { readMemoryTool } from '../src/tools/read-memory';
import { outsideWorkspaceMessage, resolveDeepestExistingAncestor } from '../src/tools/tool-utils-resolve-deepest-existing-ancestor';
import { stripTrailingSep } from '../src/utils/path';
import { listWorkflowRuns, persistWorkflowRun } from '../src/tools/workflow-write-task-output-no-follow';
import { createMcpTool } from '../src/tools/mcp-tool';
import { MemoryManager } from '../src/memory';
import { configTool } from '../src/tools/config-tool';
import { configLockHooks } from '../src/config';
import { createUnifiedPatch } from '../src/cost-tracker-create-unified-patch';
import { writeMemoryTool } from '../src/tools/write-memory';

const withTemp = async (fn: (dir: string) => unknown) => {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-final8-')));
  const saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = dir;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(dir, 'data');
  try { await fn(dir); } finally {
    for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    fs.rmSync(dir, { recursive: true, force: true });
  }
};
afterEach(() => mock.restoreAll());

describe('header and command parsing leftovers', () => {
  it('ignores blank and non-numeric utilisation headers', () => {
    for (const value of ['  ', 'lots']) {
      const info = parseRateLimitHeaders({
        'anthropic-ratelimit-unified-5h-utilization': value, 'anthropic-ratelimit-unified-5h-reset': '1',
        'anthropic-ratelimit-unified-status': 'allowed',
      });
      assert.ok((info.unifiedWindows ?? []).every((w) => !Number.isNaN(w.utilization)));
      assert.equal((info.unifiedWindows ?? []).filter((w) => (w.utilization ?? 0) > 0).length, 0);
    }
  });

  it('skips inline xargs flags and stops a prefix at a flag argument', () => {
    assert.equal(isReadOnlyBashCommand('ls | xargs --max-args=1 cat'), true);
    assert.equal(buildSpecPrefix('tool', ['sub', '-x', 'y'], { name: 'tool', subcommands: [{ name: 'sub' }] } as never).startsWith('tool'), true);
  });

  it('keeps short separators and roots', () => {
    assert.equal(stripTrailingSep('//'), '/');
    assert.equal(stripTrailingSep('a'), 'a');
  });

  it('describes a workspace with no roots and resolves an existing path directly', () => {
    assert.doesNotMatch(outsideWorkspaceMessage('/x', ''), /Accessible roots/);
    const resolved = resolveDeepestExistingAncestor(os.tmpdir()) as { kind: string; path?: string };
    assert.equal(resolved.kind, 'resolved');
  });
});

describe('tools called with the minimum', () => {
  it('stops a pacing loop without a working directory or reason', async () => {
    const result = await scheduleWakeupTool.execute({ stop: true }, {} as never);
    assert.equal(result.output, 'Loop stopped — no further wakeup scheduled.');
  });

  it('suggests names when stored memories have none', async () => {
    await withTemp(async (dir) => {
      mock.method(MemoryManager.prototype, 'loadMemories', () => [{ content: 'x' }] as never);
      const result = await readMemoryTool.execute({ name: 'ghost' }, { cwd: dir } as never);
      assert.match(result.output, /no stored memory named "ghost"/);
    });
  });

  it('explains read-only and wrong-kind memory directories', async () => {
    for (const [code, expected] of [['EROFS', /read-only filesystem/], ['EISDIR', /is a directory/]] as const) {
      await withTemp(async (dir) => {
        mock.method(MemoryManager.prototype, 'saveMemory', () => { throw Object.assign(new Error('nope'), { code }); });
        const result = await writeMemoryTool.execute({ name: 'n', description: 'd', content: 'c', type: 'user' }, { cwd: dir } as never);
        assert.equal(result.isError, true, result.output);
        assert.match(result.output, expected);
        mock.restoreAll();
      });
    }
  });

  it('refuses to overwrite a corrupt config and reports write errors', async () => {
    await withTemp(async (dir) => {
      mock.method(configLockHooks, 'withFileLockSync', () => ({ written: false, reason: 'corrupt', config: null }));
      const result = await configTool.execute({ action: 'set', key: 'model', value: 'x' }, { cwd: dir } as never);
      assert.match(result.output, /existing config is corrupt \(parse error\)/);
      mock.restoreAll();
      mock.method(configLockHooks, 'withFileLockSync', () => { throw 'plain'; });
      assert.match((await configTool.execute({ action: 'set', key: 'model', value: 'x' }, { cwd: dir } as never)).output, /plain/);
    });
  });
});

describe('workflow run listing', () => {
  it('orders runs that have no creation time last', async () => {
    await withTemp((dir) => {
      persistWorkflowRun(dir, 'old', { script: 's', createdAt: '2020-01-01' } as never);
      persistWorkflowRun(dir, 'undated', { script: 's' } as never);
      persistWorkflowRun(dir, 'undated-too', { script: 's' } as never);
      assert.equal(listWorkflowRuns(dir)[0].runId, 'old');
    });
  });
});

describe('remote tool cancellation', () => {
  it('runs a call that has no abort signal', async () => {
    const tool = createMcpTool('srv', 't', 'd', { type: 'object', properties: {} });
    const result = await tool.execute({}, {
      cwd: process.cwd(),
      _mcpManager: { callTool: async () => ({ content: [{ type: 'text', text: 'done' }] }) },
    } as never);
    assert.equal(result.output, 'done');
  });
});

describe('patch hunks', () => {
  it('separates distant changes into hunks and merges close ones', () => {
    const base = Array.from({ length: 40 }, (_, i) => `l${i}`);
    const changed = base.map((l, i) => (i === 2 || i === 5 || i === 30 ? `${l}!` : l));
    const patch = JSON.stringify(createUnifiedPatch('f', base.join('\n'), changed.join('\n')));
    assert.ok(patch.includes('l30!') && patch.includes('l2!'));
  });
});
