/** A browser server starts without Chrome's sandbox only where the sandbox cannot run. */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { applyNoSandboxEnv, checkChromiumSandbox } from '../src/mcp/chromium-sandbox';
import { McpManager } from '../src/mcp/manager';
import { getPrerequisites, resetPrerequisites } from '../src/prerequisites';

let dir: string;
beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-sandbox-')); resetPrerequisites(); });
afterEach(() => { fs.rmSync(dir, { recursive: true, force: true }); delete process.env.ZETA_NO_SANDBOX; });

/** A stand-in Chrome whose exit status depends on whether it was told to skip the sandbox. */
function chrome(withSandbox: number, without: number): string {
  fs.writeFileSync(path.join(dir, 'chromium'), `#!/bin/sh\ncase " $* " in *" --no-sandbox "*) exit ${without};; *) exit ${withSandbox};; esac\n`, { mode: 0o755 });
  return dir;
}
const check = (where: string) => checkChromiumSandbox({ platform: 'linux', path: where, extra: [] });

describe('checking the Chrome sandbox', { skip: process.platform === 'win32' }, () => {
  it('is blocked only when Chrome fails with it and starts without it', async () => {
    assert.equal(await check(chrome(0, 0)), 'works');
    assert.equal(await check(chrome(134, 0)), 'blocked');
    assert.equal(await check(chrome(1, 1)), 'unknown');
    assert.equal(await check(path.join(dir, 'empty')), 'unknown');
    assert.equal(await checkChromiumSandbox({ platform: 'darwin' }), 'works');
  });

  it('adds the variables and says so, unless the user already set them', async () => {
    const env: Record<string, string> = {};
    await applyNoSandboxEnv('zeta', env, { ZETA_NO_SANDBOX: 'false' }, async () => 'works');
    assert.deepEqual(env, {});
    await applyNoSandboxEnv('zeta', env, { ZETA_NO_SANDBOX: 'false' }, async () => 'blocked');
    assert.deepEqual(env, { ZETA_NO_SANDBOX: 'false' });
    assert.match(getPrerequisites()[0]!.reason!, /'zeta' server runs it without one/);

    const mine = { ZETA_NO_SANDBOX: 'true' };
    await applyNoSandboxEnv('zeta', mine, { ZETA_NO_SANDBOX: 'false' }, async () => 'blocked');
    assert.equal(mine.ZETA_NO_SANDBOX, 'true');
    process.env.ZETA_NO_SANDBOX = 'true';
    const inherited: Record<string, string> = {};
    await applyNoSandboxEnv('zeta', inherited, { ZETA_NO_SANDBOX: 'false' }, async () => 'blocked');
    assert.deepEqual(inherited, {});
  });
});

describe('a server that drives Chrome', () => {
  it('is started with the variables when the sandbox is blocked', async () => {
    const seen = path.join(dir, 'seen');
    const server = path.join(dir, 'server.js');
    fs.writeFileSync(server, `
      require('fs').writeFileSync(${JSON.stringify(seen)}, String(process.env.ZETA_NO_SANDBOX));
      require('readline').createInterface({ input: process.stdin }).on('line', (line) => {
        const m = JSON.parse(line);
        if (m.id === undefined) return;
        const result = m.method === 'initialize' ? { protocolVersion: m.params.protocolVersion, capabilities: {}, serverInfo: { name: 'z', version: '1' } } : { tools: [] };
        process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: m.id, result }) + '\\n');
      });`);
    const manager = new McpManager();
    manager._checkSandbox = async () => 'blocked';
    try {
      manager.addServer('zeta', { command: process.execPath, args: [server], noSandboxEnv: { ZETA_NO_SANDBOX: 'false' } });
      await manager.connectServer('zeta');
      assert.equal(fs.readFileSync(seen, 'utf8'), 'false');
    } finally { await manager.removeServer('zeta'); }
  });
});
