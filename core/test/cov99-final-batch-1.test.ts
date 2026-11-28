import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ProcessManager, STDERR_TAIL_CAP } from '../src/process-manager';
import { maybeBuildShellImageOutput } from '../src/tools/bash';
import { imageHooks, ImageResizeError } from '../src/tools/file-read';
import { PermissionManager } from '../src/permissions';
import { ConfigService } from '../src/config';
import { discoverAuthServer, McpOAuthSession } from '../src/mcp/oauth';
import { FileOAuthTokenStore } from '../src/mcp/oauth-mcp-o-auth-session-options';
import { fsHooks } from '../src/utils/fs-atomic';

let root = '';
let saved: Record<string, string | undefined> = {};
beforeEach(() => {
  root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-final1-')));
  saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = root;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
});
afterEach(() => {
  mock.restoreAll();
  delete imageHooks.loaders;
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(root, { recursive: true, force: true });
});

describe('background process records', () => {
  it('keeps the agent and tool call on a spawn that was cancelled up front', () => {
    const manager = new ProcessManager(root);
    const id = manager.spawn('true', { cwd: root, signal: AbortSignal.abort(), agentId: 'a1', toolUseId: 'tu1' });
    const record = manager.get(id)!;
    assert.deepEqual([record.status, record.agentId, record.toolUseId], ['killed', 'a1', 'tu1']);
  });

  it('keeps only the tail of a very long error stream', async () => {
    const manager = new ProcessManager(root);
    const script = path.join(root, 'noisy.cjs');
    fs.writeFileSync(script, `process.stderr.write('x'.repeat(${STDERR_TAIL_CAP} + 500) + 'END')`);
    const done = new Promise<void>((resolve) => manager.once('complete', () => resolve()));
    const id = manager.spawn(`"${process.execPath}" noisy.cjs`, { cwd: root, description: 'noisy' });
    await done;
    const tail = manager.getStderr(id, 0);
    assert.ok(tail.endsWith('END'));
    assert.ok(tail.length <= STDERR_TAIL_CAP);
    manager.cleanup();
  });
});

describe('shell image failures', () => {
  const uri = `data:image/png;base64,${Buffer.alloc(64, 1).toString('base64')}`;

  it('explains a resize refusal and ignores other failures', async () => {
    imageHooks.loaders = [() => () => ({ metadata: async () => { throw new ImageResizeError('too large'); } })];
    assert.equal(await maybeBuildShellImageOutput(uri), '[Image output could not be prepared: too large]');
  });

  it('describes dimensions when the processor reports them', async () => {
    imageHooks.loaders = [() => () => ({ metadata: async () => ({ format: 'png', width: 4000, height: 10 }), resize: () => ({ toBuffer: async () => Buffer.alloc(8) }) })];
    const block = JSON.parse((await maybeBuildShellImageOutput(uri))!);
    assert.equal(block.type, 'image');
    assert.match(block.metadata, /4000/);
  });
});

describe('permission persistence and prefixes', () => {
  it('reports a persistence failure that is not an Error', () => {
    mock.method(fsHooks, 'writeFileSync', () => { throw 'disk gone'; });
    mock.method(fsHooks, 'openSync', () => { throw 'disk gone'; });
    const result = new PermissionManager('ask').saveRulesToDestination(root, 'projectSettings');
    assert.deepEqual([result.ok, result.error], [false, 'disk gone']);
  });

  it('treats the filesystem root as a granted workspace', () => {
    const manager = new PermissionManager('ask') as unknown as { isWithinWorkspace(p: string, cwd: string): boolean };
    assert.equal(manager.isWithinWorkspace('/', '/'), true);
  });
});

describe('config watcher guards', () => {
  it('has no global or managed snapshot work when those tiers are off', () => {
    const service = new ConfigService(root) as unknown as { readGlobalSnapshot(): string; startManagedPoll(): void; processManagedChange(): void; stop(): void };
    assert.equal(service.readGlobalSnapshot(), 'null');
    assert.doesNotThrow(() => service.startManagedPoll());
    assert.doesNotThrow(() => service.processManagedChange());
    service.stop();
  });
});

describe('authorization metadata', () => {
  it('keeps advertised scopes and clears discovery without a scheduler', async () => {
    const metadata = { issuer: 'https://auth.example.test', authorization_endpoint: 'https://auth.example.test/a', token_endpoint: 'https://auth.example.test/t', scopes_supported: ['read'] };
    const found = await discoverAuthServer((async () => Response.json(metadata)) as never, 'https://auth.example.test');
    assert.deepEqual(found.scopesSupported, ['read']);
    const session = new McpOAuthSession({ serverUrl: 'https://mcp.example.test/x', config: {}, store: new FileOAuthTokenStore(path.join(root, 't.json')) } as never);
    await assert.doesNotReject(async () => { await session.invalidateCredentials('discovery'); await session.invalidateCredentials('tokens'); });
  });
});

describe('background output caps', () => {
  it('ignores output that arrives after the cap is reached', async () => {
    const manager = new ProcessManager(root);
    const script = path.join(root, 'chatty.cjs');
    // The second write only happens after the first has been drained by the parent.
    fs.writeFileSync(script, "process.stdout.write('a'.repeat(64), () => setImmediate(() => process.stderr.write('b'.repeat(64))))");
    const done = new Promise<void>((resolve) => manager.once('complete', () => resolve()));
    const id = manager.spawn(`"${process.execPath}" chatty.cjs`, { cwd: root, maxOutputBytes: 16 });
    await done;
    const written = fs.readFileSync(manager.get(id)!.outputPath, 'utf-8');
    assert.ok(!written.includes('b'.repeat(17)), written);
    manager.cleanup();
  });
});
