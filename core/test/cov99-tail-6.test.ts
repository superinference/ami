import { describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as net from 'node:net';
import { handshakeError, isAuthRequiredError } from '../src/mcp/manager-resolve-disabled-mcp-servers';
import { evaluateSessionAcquisition, acquireAppendLock } from '../src/session-safe-append-transcript';
import { getSettingsJSONSchema } from '../src/settings-guard';
import { PendingPromptLatch } from '../src/speculative-classifier';
import { applyEditsToContent } from '../src/tools/file-edit-equivalence';
import { sendToUdsSocket } from '../src/tools/send-message-send-to-uds-socket';
import { parseDotenv } from '../src/utils/env';
import { parseAnsi } from '../src/utils/ansi-parse';
import { readMemoryTool } from '../src/tools/read-memory';
import { cronCreateTool } from '../src/tools/cron-create';
import { getScheduler, resetScheduler } from '../src/cron';
import { stopHookDisplayFromConfig } from '../src/hooks-with-frontmatter-hook-plugin-root';
import { WorkspaceIndexer } from '../src/workspace-indexer';

const withTemp = async (fn: (dir: string) => unknown) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-tail6-'));
  const saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = dir;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(dir, 'data');
  try { await fn(dir); } finally {
    for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    fs.rmSync(dir, { recursive: true, force: true });
  }
};

describe('error wrapping', () => {
  it('accepts values that are not Error objects', () => {
    assert.match(handshakeError('s', 'plain').message, /Original error: plain/);
    assert.equal(isAuthRequiredError('401'), true);
  });
});

describe('append locking', () => {
  it('treats an unfenced lock as generation one', () => {
    const decision = evaluateSessionAcquisition({ payload: { pid: 5 } as never, expectedFence: 7, probe: { outcome: 'exited' } as never });
    assert.deepEqual(decision, { decision: 'refused', reason: 'fenceStale' });
  });

  it('tolerates releasing a lock that is already gone', async () => {
    await withTemp((dir) => {
      const release = acquireAppendLock(path.join(dir, 'l'))!;
      fs.rmSync(path.join(dir, 'l'));
      assert.doesNotThrow(release);
    });
  });
});

describe('small registries', () => {
  it('marks keys that are both managed and tier locked once', () => {
    assert.equal(getSettingsJSONSchema().properties.allowManagedHooksOnly?.managed, true);
  });

  it('defaults the prompt latch clock to the wall clock', () => {
    assert.equal(new PendingPromptLatch().canAutoResolve(), true);
  });

  it('rejects an edit without search text', () => {
    assert.throws(() => applyEditsToContent('a', [{} as never]), /must not be empty/);
  });

  it('keeps stop-hook prompts distinct from commands', () => {
    assert.deepEqual(Object.keys(stopHookDisplayFromConfig({ type: 'prompt', prompt: 'p' } as never)), ['promptText']);
  });
});

describe('dotenv and colour text', () => {
  it('handles an unterminated quote with expansion and a blank colour code', () => {
    assert.equal(parseDotenv('A="x \\$ y', { expand: true }).A, 'x $ y');
    assert.deepEqual(parseAnsi('\x1b[;31mred\x1b[xm')[0][0], { text: 'redm', color: { r: 205, g: 49, b: 49 }, bold: false });
  });
});

describe('local socket delivery', () => {
  it('frames the payload with one newline', { skip: process.platform === 'win32' }, async () => {
    await withTemp(async (dir) => {
      const socketPath = path.join(dir, 's.sock');
      const received: string[] = [];
      let ended!: () => void;
      const done = new Promise<void>((r) => { ended = r; });
      const server = net.createServer((c) => { c.on('data', (d) => received.push(d.toString())); c.on('end', () => ended()); });
      await new Promise<void>((r) => server.listen(socketPath, r));
      try {
        await sendToUdsSocket(socketPath, 'hello\n');
        await done;
        assert.equal(received.join(''), 'hello\n');
        await assert.rejects(sendToUdsSocket(path.join(dir, 'none.sock'), 'x'));
      } finally { await new Promise((r) => server.close(r)); }
    });
  });
});

describe('tool failure reporting', () => {
  it('lists unnamed memories when a name is unknown', async () => {
    await withTemp(async (dir) => {
      const result = await readMemoryTool.execute({ name: 'nothing' }, { cwd: dir } as never);
      assert.equal(result.isError, true);
    });
  });

  it('reports a scheduler failure that is not an Error', async () => {
    await withTemp(async (dir) => {
      resetScheduler();
      const scheduler = getScheduler(dir);
      mock.method(scheduler, 'create', () => { throw 'no slot'; });
      try {
        const result = await cronCreateTool.execute({ cron: '0 9 * * *', prompt: 'p' }, { cwd: dir } as never);
        assert.equal(result.output, 'Error: no slot');
        mock.restoreAll();
        const created = await cronCreateTool.execute({ cron: '0 9 * * *', prompt: 'q', recurring: true, maxAgeDays: 1 }, { cwd: dir } as never);
        assert.match(created.output, /Auto-expires in 1 day \(/);
      } finally { mock.restoreAll(); resetScheduler(); }
    });
  });
});

describe('symbol search ordering', () => {
  it('orders equally ranked symbols by file path', async () => {
    await withTemp(async (dir) => {
      const repo = path.join(dir, 'w');
      fs.mkdirSync(repo);
      for (const f of ['b.ts', 'a.ts']) fs.writeFileSync(path.join(repo, f), 'export function same() {}\n');
      const indexer = new WorkspaceIndexer(repo);
      for (const f of ['b.ts', 'a.ts']) await indexer.indexFile(path.join(repo, f));
      assert.deepEqual(indexer.searchSymbols('same').map((s) => path.basename(s.filePath)), ['a.ts', 'b.ts']);
    });
  });
});
