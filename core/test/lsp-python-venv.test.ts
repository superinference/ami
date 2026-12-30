import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

import { LSPClient } from '../src/lsp/client';
import { isPythonServer, pythonVenvEnv } from '../src/lsp/python-venv';

let root: string;
let withVenv: string;
let withPlainVenv: string;
let without: string;

const BIN = process.platform === 'win32' ? 'Scripts' : 'bin';

function makeVenv(dir: string, name: string, bin = BIN, exe = process.platform === 'win32' ? 'python.exe' : 'python'): string {
  const venv = path.join(dir, name);
  fs.mkdirSync(path.join(venv, bin), { recursive: true });
  fs.writeFileSync(path.join(venv, 'pyvenv.cfg'), 'home = /usr/bin\n');
  fs.writeFileSync(path.join(venv, bin, exe), '#!/bin/sh\n', { mode: 0o755 });
  return venv;
}

before(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-python-venv-'));
  withVenv = path.join(root, 'a'); fs.mkdirSync(withVenv); makeVenv(withVenv, '.venv');
  withPlainVenv = path.join(root, 'b'); fs.mkdirSync(withPlainVenv); makeVenv(withPlainVenv, 'venv');
  without = path.join(root, 'c'); fs.mkdirSync(without);
});
after(() => fs.rmSync(root, { recursive: true, force: true }));

/** Run ensureServer('python') with a capturing spawn; returns the spawn env. */
async function spawnEnv(cwd: string): Promise<NodeJS.ProcessEnv | undefined> {
  const client = new LSPClient();
  client._isBinaryInstalled = () => true;
  let env: NodeJS.ProcessEnv | undefined;
  client._spawn = ((_c: string, _a: string[], opts: { env?: NodeJS.ProcessEnv }) => {
    env = opts.env;
    throw new Error('captured');
  }) as unknown as LSPClient['_spawn'];
  await client.ensureServer('python', cwd).catch(() => false);
  await client.shutdown();
  return env;
}

describe('python language server starts with the project venv', () => {
  const saved = process.env.VIRTUAL_ENV;
  before(() => { delete process.env.VIRTUAL_ENV; });
  after(() => { if (saved !== undefined) process.env.VIRTUAL_ENV = saved; });

  it('passes VIRTUAL_ENV and the venv bin dir first on PATH when .venv exists', async () => {
    const env = await spawnEnv(withVenv);
    assert.ok(env);
    assert.equal(env.VIRTUAL_ENV, path.join(withVenv, '.venv'));
    assert.ok(env.PATH?.startsWith(path.join(withVenv, '.venv', BIN)));
  });

  it('does not set a venv when the project has none', async () => {
    const env = await spawnEnv(without);
    assert.ok(env);
    assert.equal(env.VIRTUAL_ENV, undefined);
    assert.ok(!env.PATH?.includes(path.join(without, '.venv')));
  });

  it('leaves an already active venv alone', async () => {
    process.env.VIRTUAL_ENV = '/active/venv';
    try {
      const env = await spawnEnv(withVenv);
      assert.equal(env?.VIRTUAL_ENV, '/active/venv');
    } finally { delete process.env.VIRTUAL_ENV; }
  });
});

describe('pythonVenvEnv / isPythonServer', () => {
  it('finds a plain venv/ dir and handles an empty PATH', () => {
    const plain = path.join(root, 'p'); fs.mkdirSync(plain); makeVenv(plain, 'venv', 'bin', 'python');
    assert.deepEqual(pythonVenvEnv(plain, {}, 'linux'), {
      VIRTUAL_ENV: path.join(plain, 'venv'), PATH: path.join(plain, 'venv', 'bin'),
    });
  });
  it('uses Scripts/python.exe and the Path key on Windows', () => {
    const dir = path.join(root, 'w'); fs.mkdirSync(dir); makeVenv(dir, '.venv', 'Scripts', 'python.exe');
    const bin = path.join(dir, '.venv', 'Scripts');
    assert.deepEqual(pythonVenvEnv(dir, { Path: 'C:\\x' }, 'win32'), { VIRTUAL_ENV: path.join(dir, '.venv'), Path: `${bin};C:\\x` });
    assert.deepEqual(pythonVenvEnv(dir, {}, 'win32'), { VIRTUAL_ENV: path.join(dir, '.venv'), Path: bin });
    const posix = path.join(root, 'x'); fs.mkdirSync(posix); makeVenv(posix, '.venv', 'bin', 'python');
    assert.equal(pythonVenvEnv(posix, {}, 'win32'), undefined);
  });
  it('recognises python servers by name or file mapping', () => {
    assert.equal(isPythonServer('python', undefined), true);
    assert.equal(isPythonServer('pylsp', { '.py': 'python' }), true);
    assert.equal(isPythonServer('go', { '.go': 'go' }), false);
  });
});
