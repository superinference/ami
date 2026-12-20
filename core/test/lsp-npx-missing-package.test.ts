import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';

import { LSPClient } from '../src/lsp/client';
import { collectLspHealthErrors } from '../src/lsp/health-monitor';
import { registerLspServers, resetLspServers } from '../src/lsp/config';

/**
 * The TypeScript server launches as `npx --no-install typescript-language-server`. On a machine that has
 * no such package npx is present but refuses ("canceled due to missing packages") and exits 1, so the binary
 * check passed, the server was recorded as a CRASH (a red banner, "LSP for typescript failed") and the
 * auto-install offer — which only follows a not-installed verdict — never ran (ui#87).
 */
const NPX_MISSING =
  'npm error npx canceled due to missing packages and no YES option: ["typescript-language-server@6.1.0"]\n' +
  'npm error A complete log of this run can be found in: /home/u/.npm/_logs/x-debug-0.log\n';

class FakeChild extends EventEmitter {
  pid: number | undefined = 4242;
  exitCode: number | null = null;
  signalCode: string | null = null;
  stdout = new EventEmitter();
  stderr = new EventEmitter();
  stdin = { write: () => true, on: () => {} };
  kill() { return true; }
}

function clientDying(stderr: string, code: number): { c: LSPClient; fake: FakeChild } {
  const c = new LSPClient();
  c._isBinaryInstalled = () => true; // npx (or the command) is on PATH
  c._sleep = async () => {};
  const fake = new FakeChild();
  c._spawn = (() => {
    setImmediate(() => {
      fake.emit('spawn');
      fake.stderr.emit('data', Buffer.from(stderr));
      fake.emit('exit', code, null);
    });
    return fake;
  }) as unknown as typeof c._spawn;
  return { c, fake };
}

afterEach(() => { resetLspServers(); delete process.env.AMI_LSP; });

describe('an npx --no-install server whose package is missing', () => {
  it('is classified not-installed, not crashed, and raises no health error', async () => {
    registerLspServers({ fakelang: { command: 'npx', args: ['--no-install', 'fake-lang-server', '--stdio'], extensionToLanguage: { '.fkl': 'fakelang' } } });
    const { c } = clientDying(NPX_MISSING, 1);
    const health: unknown[] = [];
    c.onHealthError((e) => health.push(e));
    const seen: { language: string; command: string }[] = [];
    c.onNotInstalled((e) => seen.push(e));
    assert.equal(await c.ensureServer('fakelang', process.cwd()), false);
    assert.equal(c.getServerStatus('fakelang')?.errorKind, 'not-installed');
    assert.deepEqual(health, [], 'a missing optional server must not toast as a failure');
    assert.equal(seen.length, 1, 'the install offer is triggered');
    assert.equal(seen[0]!.language, 'fakelang');
    assert.deepEqual(collectLspHealthErrors({ status: 'success' }, c.getAllServerStatus()).errors, []);
  });

  it('is still not-installed when the exit event arrives BEFORE the last stderr chunk (the recorder runner)', async () => {
    registerLspServers({ fakelang: { command: 'npx', args: ['--no-install', 'fake-lang-server', '--stdio'], extensionToLanguage: { '.fkl': 'fakelang' } } });
    const c = new LSPClient();
    c._isBinaryInstalled = () => true;
    c._sleep = async () => {};
    const fake = new FakeChild();
    c._spawn = (() => {
      setImmediate(() => {
        fake.emit('spawn');
        fake.exitCode = 1; // a real child has its exit code set when 'exit' fires, which the startup check reads
        fake.emit('exit', 1, null); // Node may report the exit before the pipes are drained …
        setTimeout(() => {
          fake.stderr.emit('data', Buffer.from(NPX_MISSING)); // … so the reason arrives afterwards
          fake.emit('close', 1, null);
        }, 40);
      });
      return fake;
    }) as unknown as typeof c._spawn;
    const health: unknown[] = [];
    c.onHealthError((e) => health.push(e));
    const seen: unknown[] = [];
    c.onNotInstalled((e) => seen.push(e));
    assert.equal(await c.ensureServer('fakelang', process.cwd()), false);
    await new Promise((r) => setTimeout(r, 400));
    assert.equal(c.getServerStatus('fakelang')?.errorKind, 'not-installed');
    assert.deepEqual(health, [], 'no red "LSP failed" banner for a server that is merely not installed');
    assert.equal(seen.length, 1);
  });

  function clientFailingToSpawn(code: string): { c: LSPClient } {
    const c = new LSPClient();
    c._isBinaryInstalled = () => true;
    c._sleep = async () => {};
    const fake = new FakeChild();
    fake.pid = undefined; // a failed spawn has no pid; the reason arrives on the 'error' event
    c._spawn = (() => {
      setImmediate(() => fake.emit('error', Object.assign(new Error(`spawn fake-lang-server ${code}`), { code })));
      return fake;
    }) as unknown as typeof c._spawn;
    return { c };
  }

  it('a command that cannot be run because it is not there (ENOENT) is not-installed, not a failure banner', async () => {
    registerLspServers({ fakelang: { command: 'fake-lang-server', args: ['--stdio'], extensionToLanguage: { '.fkl': 'fakelang' } } });
    const { c } = clientFailingToSpawn('ENOENT');
    const health: unknown[] = [];
    c.onHealthError((e) => health.push(e));
    const seen: unknown[] = [];
    c.onNotInstalled((e) => seen.push(e));
    assert.equal(await c.ensureServer('fakelang', process.cwd()), false);
    assert.equal(c.getServerStatus('fakelang')?.errorKind, 'not-installed');
    assert.deepEqual(health, []);
    assert.equal(seen.length, 1);
  });

  it('any other spawn failure stays a failure and names the reason', async () => {
    registerLspServers({ fakelang: { command: 'fake-lang-server', args: ['--stdio'], extensionToLanguage: { '.fkl': 'fakelang' } } });
    const { c } = clientFailingToSpawn('EACCES');
    const health: { message: string }[] = [];
    c.onHealthError((e) => health.push(e));
    assert.equal(await c.ensureServer('fakelang', process.cwd()), false);
    assert.notEqual(c.getServerStatus('fakelang')?.errorKind, 'not-installed');
    assert.ok(health.some((h) => /EACCES/.test(h.message)), JSON.stringify(health));
  });

  it('a crash of the same npx server for another reason stays a failure', async () => {
    registerLspServers({ fakelang: { command: 'npx', args: ['--no-install', 'fake-lang-server', '--stdio'], extensionToLanguage: { '.fkl': 'fakelang' } } });
    const { c } = clientDying('TypeError: cannot read properties of undefined\n', 1);
    const seen: unknown[] = [];
    c.onNotInstalled((e) => seen.push(e));
    assert.equal(await c.ensureServer('fakelang', process.cwd()), false);
    assert.notEqual(c.getServerStatus('fakelang')?.errorKind, 'not-installed');
    assert.deepEqual(seen, []);
  });

  it('the same text from a server that is not launched through npx stays a failure', async () => {
    registerLspServers({ fakelang: { command: 'fake-lang-server', args: ['--stdio'], extensionToLanguage: { '.fkl': 'fakelang' } } });
    const { c } = clientDying(NPX_MISSING, 1);
    const seen: unknown[] = [];
    c.onNotInstalled((e) => seen.push(e));
    assert.equal(await c.ensureServer('fakelang', process.cwd()), false);
    assert.notEqual(c.getServerStatus('fakelang')?.errorKind, 'not-installed');
    assert.deepEqual(seen, []);
  });
});
