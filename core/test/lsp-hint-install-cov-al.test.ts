import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

import { extendPathWithToolBins, npmGlobalPrefix, npmGlobalBinDir, toolBinDirs } from '../src/lsp/hint-install';

describe('hint-install: env edge cases', () => {
  it('extendPathWithToolBins builds PATH when none is set', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'hint-bin-'));
    try {
      const env: NodeJS.ProcessEnv = {};
      extendPathWithToolBins(env, [dir]);
      assert.equal(env.PATH, dir);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('npmGlobalPrefix reads the lowercase npm_config_prefix', () => {
    assert.equal(npmGlobalPrefix({ npm_config_prefix: '/pfx' }), '/pfx');
  });

  it('npmGlobalPrefix is undefined when npm is not on PATH', { skip: process.platform === 'win32' }, () => {
    const empty = fs.mkdtempSync(path.join(os.tmpdir(), 'hint-nonpm-'));
    try {
      assert.equal(npmGlobalPrefix({ PATH: empty }), undefined);
    } finally {
      fs.rmSync(empty, { recursive: true, force: true });
    }
  });

  it('npmGlobalPrefix is undefined when npm prints an empty prefix', { skip: process.platform === 'win32' }, () => {
    const bin = fs.mkdtempSync(path.join(os.tmpdir(), 'hint-fakenpm-'));
    try {
      fs.writeFileSync(path.join(bin, 'npm'), '#!/bin/sh\nexit 0\n', { mode: 0o755 });
      assert.equal(npmGlobalPrefix({ PATH: bin }), undefined);
    } finally {
      fs.rmSync(bin, { recursive: true, force: true });
    }
  });

  it('toolBinDirs honors GOBIN, every GOPATH entry and CARGO_HOME', () => {
    const dirs = toolBinDirs('/h', 'linux', { GOBIN: '/gobin', GOPATH: ['/ga', '/gb'].join(path.delimiter), CARGO_HOME: '/cargo' });
    for (const d of ['/gobin', path.join('/ga', 'bin'), path.join('/gb', 'bin'), path.join('/cargo', 'bin')]) assert.ok(dirs.includes(d), d);
  });

  it('npmGlobalBinDir is the prefix itself on Windows and prefix/bin elsewhere', () => {
    assert.equal(npmGlobalBinDir('C:\\npm', 'win32'), 'C:\\npm');
    assert.equal(npmGlobalBinDir('/usr/local', 'linux'), path.join('/usr/local', 'bin'));
  });
});
