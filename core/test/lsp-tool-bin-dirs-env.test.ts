import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as path from 'node:path';
import { toolBinDirs, extendPathWithToolBins } from '../src/lsp/hint-install';
import * as fs from 'node:fs';
import * as os from 'node:os';

describe('toolBinDirs follows the installers\' own location overrides', () => {
  it('puts GOBIN, every GOPATH entry\'s bin and CARGO_HOME/bin ahead of the defaults', () => {
    const dirs = toolBinDirs('/home/u', 'linux', {
      GOBIN: '/opt/gobin',
      GOPATH: ['/g1', '/g2'].join(path.delimiter),
      CARGO_HOME: '/opt/cargo',
    });
    assert.deepEqual(dirs.slice(0, 4), ['/opt/gobin', path.join('/g1', 'bin'), path.join('/g2', 'bin'), path.join('/opt/cargo', 'bin')]);
    assert.ok(dirs.includes(path.join('/home/u', 'go', 'bin')), 'the defaults are still searched');
  });

  it('is just the defaults when no override is set', () => {
    assert.equal(toolBinDirs('/home/u', 'linux', {})[0], path.join('/home/u', 'go', 'bin'));
  });

  it('a server installed under a custom GOPATH becomes reachable on PATH', () => {
    const gp = fs.mkdtempSync(path.join(os.tmpdir(), 'gopath-'));
    try {
      fs.mkdirSync(path.join(gp, 'bin'));
      const env: NodeJS.ProcessEnv = { PATH: '/usr/bin', GOPATH: gp };
      extendPathWithToolBins(env, toolBinDirs('/nonexistent-home', 'linux', env));
      assert.ok((env.PATH ?? '').split(path.delimiter).includes(path.join(gp, 'bin')));
    } finally {
      fs.rmSync(gp, { recursive: true, force: true });
    }
  });
});
