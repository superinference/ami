import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { McpToolPoller } from '../src/mcp/tool-polling';
import { cronDeleteTool } from '../src/tools/cron-delete';
import { resetScheduler } from '../src/cron';
import { taskCompleteTool } from '../src/tools/task-complete';
import { ToolAnalytics } from '../src/tool-analytics';
import { RateLimitTracker } from '../src/rate-limiter';
import { sanitizeToolInput } from '../src/tools/input-sanitizer';
import { computeCommitEffort } from '../src/tools/attribution-store';
import { removePathFromRepo, getKnownPathsForRepo } from '../src/github-repo-path-mapping';

describe('tool polling serialisation', () => {
  it('compares unserialisable and absent results by their text', async () => {
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    const results: unknown[] = [undefined, undefined, circular];
    const updates: unknown[] = [];
    const poller = new McpToolPoller({
      call: async () => results.shift(), onUpdate: (u: unknown) => updates.push(u),
      setTimer: () => 1 as never, clearTimer: () => {},
    } as never);
    poller.register('s', [{ tool: 't', intervalMs: 1000 }]);
    await poller.poll('s', 't');
    await poller.poll('s', 't');
    assert.equal(updates.length, 0);
    await poller.poll('s', 't');
    assert.equal(updates.length, 1);
  });
});

describe('tool argument edges', () => {
  const inTemp = async (fn: (dir: string) => Promise<void>) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-singles4-'));
    const saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
    process.env.HOME = dir;
    process.env.SUPERINFERENCE_DATA_DIR = path.join(dir, 'data');
    try { await fn(dir); } finally {
      resetScheduler();
      for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
      fs.rmSync(dir, { recursive: true, force: true });
    }
  };

  it('rejects a job name that is not text', async () => {
    await inTemp(async (dir) => {
      const result = await cronDeleteTool.execute({ name: 7 }, { cwd: dir } as never);
      assert.match(result.output, /name must be a non-empty string/);
    });
  });

  it('treats blank or non-text task ids as absent', async () => {
    await inTemp(async (dir) => {
      for (const taskId of ['  ', 4]) {
        const result = await taskCompleteTool.execute({ taskId, summary: 's' }, { cwd: dir } as never);
        assert.match(result.output, /^Task complete\. Summary: s\n/);
        assert.notEqual(result.isError, true);
      }
    });
  });

  it('forgets an unknown path for an unknown repository', async () => {
    await inTemp(async () => {
      removePathFromRepo('o/never-seen', '/nowhere');
      assert.deepEqual(getKnownPathsForRepo('o/never-seen'), []);
    });
  });
});

describe('accounting defaults', () => {
  it('gives no hint for a tool that returned nothing', () => {
    const analytics = new ToolAnalytics() as unknown as { getSummary(): unknown[]; getContextHints(n: number): unknown[] };
    analytics.getSummary = () => [{ tool: 'bash', resultTokens: 0 }];
    assert.deepEqual(analytics.getContextHints(100), []);
  });

  it('keeps no unified windows when headers carry none', () => {
    const tracker = new RateLimitTracker();
    tracker.update({ 'x-ratelimit-remaining-requests': '1' });
    assert.deepEqual((tracker as unknown as { unifiedWindows: unknown[] }).unifiedWindows, []);
  });

  it('has no effort recorded for an unknown session', () => {
    assert.equal(computeCommitEffort('never-seen').steers, 0);
  });

  it('stops cleaning beyond the nesting limit', () => {
    let deep: unknown = ' padded ';
    for (let i = 0; i < 80; i++) deep = [deep];
    const cleaned = JSON.stringify(sanitizeToolInput({ deep }));
    assert.ok(cleaned.includes(' padded '));
  });
});
