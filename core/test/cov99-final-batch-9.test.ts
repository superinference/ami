import { describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { lspTool, _lspToolHooks } from '../src/tools/lsp';
import { CronScheduler } from '../src/cron';
import { buildRipgrepShellIntegration } from '../src/utils/shell-build-ripgrep-shell-integration';
import { Profiler } from '../src/profiler';
import { buildStructuredPatch } from '../src/tools/tool-utils';
import { toOtlpTracePayload } from '../src/analytics';
import { searchSessionsRanked } from '../src/session-search';
import { isTrustedByAncestor } from '../src/safe-mode';
import { aggregateToolGroupCounts } from '../src/tool-group-counts';
import { parseDotenv } from '../src/utils/env';

const withTemp = async (fn: (dir: string) => unknown) => {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-final9-')));
  const saved = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(dir, 'data');
  try { await fn(dir); } finally {
    if (saved === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = saved;
    fs.rmSync(dir, { recursive: true, force: true });
  }
};

describe('definition lookup', () => {
  it('names a definition result', async () => {
    await withTemp(async (dir) => {
      fs.writeFileSync(path.join(dir, 'a.ts'), 'export const x = 1;\n');
      const location = { uri: 'file:///a.ts', range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } } };
      mock.method(_lspToolHooks, 'getLSPClient', () => new Proxy({}, {
        get: (_t, name) => (name === 'isConnected' || name === 'hasServerFor' ? () => true : name === 'then' ? undefined : async () => location),
      }) as never);
      try {
        const result = await lspTool.execute({ operation: 'goToDefinition', file_path: path.join(dir, 'a.ts'), line: 1, character: 14 }, { cwd: dir, abortSignal: new AbortController().signal } as never);
        assert.match(result.output, /^Found 1 definition:/);
      } finally { mock.restoreAll(); }
    });
  });
});

describe('durable schedule updates', () => {
  it('writes the changed prompt to disk', async () => {
    await withTemp((dir) => {
      const scheduler = new CronScheduler(dir, 's');
      try {
        const job = scheduler.create({ cron: '0 9 * * *', prompt: 'before', recurring: true, durable: true });
        scheduler.update(job.id, { prompt: 'after' });
        const stored = fs.readFileSync((scheduler as unknown as { persistPath: string }).persistPath, 'utf-8');
        assert.match(stored, /after/);
      } finally { scheduler.stopTicker(); }
    });
  });
});

describe('shell and trace output', () => {
  it('keeps blank lines unindented in the generated integration', () => {
    const script = buildRipgrepShellIntegration({ mode: 'embedded', command: '/opt/rg\n\n', args: [] } as never)!;
    assert.doesNotMatch(script, /\n +\n/);
  });

  it('defaults the trace process id and links later spans to a parent agent', () => {
    const profiler = new Profiler();
    profiler.endSpan(profiler.beginSpan('tool' as never, 'first', { agentId: 'child' }));
    profiler.endSpan(profiler.beginSpan('tool' as never, 'second', { agentId: 'child', parentAgentId: 'root' }));
    assert.equal(profiler.getAgentTracks().find((t) => t.agentId === 'child')?.parentAgentId, 'root');
    profiler.mark('start');
    assert.ok(profiler.toTraceEvents().length > 0);
    assert.ok(profiler.toTraceEvents().every((e) => e.pid === 1));
  });

  it('derives the trace id from the client name without a session', () => {
    const span = { id: 'n', type: 'tool', agentId: 'a', startMs: 1, name: 'x', attrs: {}, children: [] };
    const traceId = (session: string) => /"traceId":"([0-9a-f]+)"/.exec(JSON.stringify(toOtlpTracePayload([span] as never, session)))![1];
    assert.equal(traceId(''), traceId(''));
    assert.notEqual(traceId(''), traceId('some-session'));
  });

  it('numbers an insertion-only hunk from its position', () => {
    const [hunk] = buildStructuredPatch('a\nb', 'a\nnew\nb', { contextLines: 0 } as never);
    assert.deepEqual(hunk.lines, ['+new']);
    assert.equal(hunk.oldLines, 0);
    const [removal] = buildStructuredPatch('a\nold\nb', 'a\nb', { contextLines: 0 } as never);
    assert.equal(removal.newLines, 0);
  });
});

describe('searches and records with little to go on', () => {
  it('adds no recent candidates without a session directory or a quota', async () => {
    await withTemp(async (dir) => {
      for (const limit of [5, 0]) {
        const results = await searchSessionsRanked(dir, 'nothing', { limit, recentFill: true, rankFn: (async (_q: string, c: unknown[]) => c) as never });
        assert.deepEqual(results, []);
      }
    });
  });

  it('resolves relative trust roots', () => {
    assert.equal(isTrustedByAncestor('sub/dir', [process.cwd()]), true);
    assert.equal(isTrustedByAncestor('/', ['relative-root']), false);
  });

  it('reads the file path of a search call', () => {
    const counts = aggregateToolGroupCounts([{ name: 'grep', input: { file_path: '/m/a' } }], { isMemoryPath: () => true });
    assert.equal(counts.searchCount, 0);
  });

  it('keeps an escaped dollar in a double-quoted value literal', () => {
    assert.equal(parseDotenv('A="\\$B"', { expand: true }).A, '$B');
  });
});
