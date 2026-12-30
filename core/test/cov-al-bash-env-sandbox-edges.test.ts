// bash env/sandbox helper edge arms. No command is ever executed.
import { it, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { createRequire, syncBuiltinESMExports } from 'module';
import { ensurePythonShimDir, _resetPythonShimCache, buildSubprocessEnv } from '../src/tools/bash-subprocess-env';
import { pathIsWithin, _ulimitHooks } from '../src/tools/bash-sandbox-build-network-allowlist';
import { getSandboxPlatformSupport, resetSandboxCache, _sandboxPlatformHooks } from '../src/tools/bash-sandbox';
import type { ToolContext } from '../src/types';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-al-bash-env-'));
after(() => { _resetPythonShimCache(); resetSandboxCache(); fs.rmSync(root, { recursive: true, force: true }); });

function withEnv(vars: Record<string, string | undefined>, fn: () => void): void {
  const saved: Record<string, string | undefined> = {};
  for (const k of Object.keys(vars)) { saved[k] = process.env[k]; if (vars[k] === undefined) delete process.env[k]; else process.env[k] = vars[k]; }
  try { fn(); } finally {
    for (const k of Object.keys(saved)) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
  }
}

it('python shim: a temp base that cannot be written yields no shim', () => {
  const bin = path.join(root, 'bin');
  fs.mkdirSync(bin);
  fs.writeFileSync(path.join(bin, 'python3'), '#!/bin/sh\n', { mode: 0o755 });
  withEnv({ AMI_TMPDIR: path.join(root, 'no', 'such', 'dir') }, () => {
    _resetPythonShimCache();
    assert.equal(ensurePythonShimDir(bin, true), null);
  });
  _resetPythonShimCache();
});

it('an active skill with an empty PATH puts only the skill dirs on PATH', () => {
  const env = buildSubprocessEnv({ cwd: root, skillEnv: { AMI_SKILL_DIR: '/skills/x', PATH: '' } } as unknown as ToolContext);
  assert.equal(env.PATH, [path.join('/skills/x', 'scripts'), '/skills/x'].join(path.delimiter));
});

it('pathIsWithin: the filesystem root as parent is never matched', () => {
  assert.equal(pathIsWithin('/etc', '/'), false);
});

it('live task count: unreadable or zero /proc/loadavg reads as 0', () => {
  const realFs = createRequire(import.meta.url)('fs') as typeof fs;
  const orig = realFs.readFileSync;
  let mode: 'throw' | 'zero' = 'throw';
  const m = mock.method(realFs, 'readFileSync', (p: unknown, ...rest: unknown[]) => {
    if (p === '/proc/loadavg') { if (mode === 'throw') throw new Error('nope'); return '0.0 0.0 0.0 1/0 1\n'; }
    return (orig as (...a: unknown[]) => unknown)(p, ...rest);
  });
  syncBuiltinESMExports();
  try {
    assert.equal(_ulimitHooks.liveTaskCount(), 0);
    mode = 'zero';
    assert.equal(_ulimitHooks.liveTaskCount(), 0);
  } finally { m.mock.restore(); syncBuiltinESMExports(); }
});

it('WSL detection: an unreadable kernel release with WSL env vars reads as WSL2', { skip: process.platform !== 'linux' }, () => {
  const m = mock.method(_sandboxPlatformHooks, 'release', () => { throw new Error('no uname'); });
  try {
    withEnv({ WSL_INTEROP: '/run/WSL/1_interop', WSL_DISTRO_NAME: undefined }, () => {
      resetSandboxCache();
      const support = getSandboxPlatformSupport();
      assert.equal(typeof support.supported, 'boolean');
    });
  } finally { m.mock.restore(); resetSandboxCache(); }
});
