import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { parseGitRemote } from '../src/detect-repository';
import { FlowManager } from '../src/flow-manager';
import { Skillbook } from '../src/skillbook';
import { mergeConfigs, configEnvHooks } from '../src/config';
import { TelemetryBatchSender, shouldIncludeTelemetryAttr } from '../src/analytics-telemetry-batch-sender';
import { sanitizeModelName, countMemoriesRecalled } from '../src/tools/git-commit-build-attribution-note';
import { containsVulnerableUncPath, redirectTargetIsDangerousExpansion, stripSafeHeredocSubstitutions } from '../src/tools/bash-security-contains-vulnerable-unc-path';
import { parseDotenv } from '../src/utils/env';
import { journalPathFor } from '../src/reference-journal';

const withTemp = (fn: (dir: string) => void) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-modules-'));
  const saved = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(dir, 'data');
  try { fn(dir); } finally {
    if (saved === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = saved;
    fs.rmSync(dir, { recursive: true, force: true });
  }
};

describe('remote URL parsing', () => {
  it('rejects hosts and paths that do not name a repository', () => {
    for (const bad of ['https://host.test', 'https://:8080/o/r', 'https://host./o/r', 'https://host.test//r', 'https://host.test/o/.git']) {
      assert.equal(parseGitRemote(bad), null, bad);
    }
  });
});

describe('flow retention', () => {
  it('orders finished flows without a completion time by creation', () => {
    const flows = new FlowManager();
    const ids = Array.from({ length: 80 }, (_, i) => {
      const id = flows.createFlow(`f${i}`);
      const info = flows.getFlow(id)!;
      info.status = 'completed' as never;
      info.createdAt = i;
      return id;
    });
    flows.pinFlow(ids[ids.length - 1]);
    flows.createFlow('trigger pruning');
    const pending = flows.listUnnotifiedTerminalFlows();
    assert.deepEqual(pending.map((f) => f.createdAt), [...pending.map((f) => f.createdAt)].sort((a, b) => a - b));
    assert.ok(pending.length < 80);
  });
});

describe('skillbook', () => {
  const entry = { section: 'context' as const, issue: 'flaky build', insight: 'retry', keywords: ['build'] };

  it('drops stored entries with missing fields and malformed occurrences', () => {
    withTemp((dir) => {
      const book = new Skillbook(dir);
      book.apply({ type: 'ADD', entry } as never);
      const validate = (Skillbook as unknown as { validateEntry(raw: unknown): { occurrences: unknown[] } | null }).validateEntry;
      assert.equal(validate({ id: 'a', section: 'context', insight: 'i' }), null);
      assert.deepEqual(validate({ id: 'a', section: 'context', insight: 'i', issue: 'x', keywords: [], occurrences: 'none' })?.occurrences, []);
    });
  });

  it('ranks equal matches by helpfulness and omits entries that exceed the budget', () => {
    withTemp((dir) => {
      const book = new Skillbook(dir);
      const first = book.apply({ type: 'ADD', entry } as never)!;
      const second = book.apply({ type: 'ADD', entry: { ...entry, insight: 'pin versions' } } as never)!;
      book.apply({ type: 'TAG', id: second.id, feedback: 'helpful' } as never);
      assert.deepEqual(book.search('build').map((e) => e.id), [second.id, first.id]);
      assert.match(book.getContext(), /pin versions/);
      assert.equal(book.getCautions(), '');
    });
  });
});

describe('config layering', () => {
  it('lets a later layer override the interface preferences', () => {
    const layer = { maxSkillProgressMessages: 2, tipsEnabled: false, composerHintsEnabled: false, composerHintsOverride: { a: 1 }, heapDumpOnMemoryWarning: true };
    const merged = mergeConfigs({}, {}, layer as never) as unknown as Record<string, unknown>;
    for (const [key, value] of Object.entries(layer)) assert.deepEqual(merged[key], value, key);
  });

  it('has the environment applier wired after module load', () => {
    const target: NodeJS.ProcessEnv = {};
    configEnvHooks.applyConfigEnv({} as never, target);
    assert.deepEqual(target, {}, 'empty layers set nothing');
  });
});

describe('telemetry batching', () => {
  it('applies every reconfigured limit and tolerates an empty emit', () => {
    const batches: number[] = [];
    const sender = new TelemetryBatchSender({ onBatch: (b: { events: unknown[] }) => batches.push(b.events.length) } as never);
    sender.reconfigure({ maxBatchBytes: 100, maxQueueSize: 0, immediateMode: true });
    (sender as unknown as { _emit(): void })._emit();
    assert.deepEqual(batches, []);
    assert.equal(shouldIncludeTelemetryAttr('session.id', {}), true);
    assert.equal(shouldIncludeTelemetryAttr('unlisted', {}), true);
  });
});

describe('commit attribution inputs', () => {
  it('reduces provider-qualified model names and rejects empty remainders', () => {
    assert.equal(sanitizeModelName('vertex/'), undefined);
    assert.equal(sanitizeModelName('a.b.'), undefined);
    assert.equal(sanitizeModelName('provider:claude-x@1'), 'x');
  });

  it('counts nothing from a journal with no usable lines', () => {
    withTemp((dir) => {
      const file = journalPathFor(dir, 's');
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, '\n{torn\n');
      assert.equal(countMemoriesRecalled(dir, 's'), 0);
    });
  });
});

describe('network path and redirect classification', () => {
  it('flags every remote-share spelling on Windows', () => {
    for (const unc of ['/\\\\server', '\\\\host\\DavWWWRoot\\x', '\\\\10.0.0.1\\share', '//10.0.0.1/share', '\\\\[::1]\\share', '//[fe80::1]/share']) {
      assert.equal(containsVulnerableUncPath(unc, 'win32'), true, unc);
    }
  });

  it('treats an empty redirect target as harmless and leaves delimiter-less heredocs alone', () => {
    assert.equal(redirectTargetIsDangerousExpansion(''), false);
    assert.equal(stripSafeHeredocSubstitutions("echo $(cat <<'' x)"), null);
  });
});

describe('environment parsing', () => {
  it('defaults an unset reference to empty and keeps unknown escapes', () => {
    assert.equal(parseDotenv('A=${AMI_TEST_UNSET_REFERENCE}', { expand: true }).A, '');
    assert.equal(parseDotenv('A="x\\qy\\$HOME"').A, 'xqy$HOME');
    assert.ok(parseDotenv("B='never closed\nmore").B.includes('more'));
  });
});
