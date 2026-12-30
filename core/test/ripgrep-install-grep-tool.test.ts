import { systemTar } from '../src/utils/system-tar';
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'child_process';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { grepTool } from '../src/tools/grep';
import { globTool, GLOB_RIPGREP_ENV } from '../src/tools/glob';
import { ripgrepInstallHooks, resetRipgrepInstallState, setRipgrepAutoInstall } from '../src/tools/ripgrep-install';
import { managedRipgrepPath, resetRipgrepStatus } from '../src/tools/ripgrep-config';
import type { ToolContext } from '../src/types';

// The tests empty PATH, so tar is named in full.
const TAR = process.platform === 'win32' ? systemTar() : '/usr/bin/tar';

// Reproducer: on a machine with no ripgrep (and no grep) the Search tool used to fall back
// to the in-process walk on every call. It must now install ripgrep once and use it.
describe('grep/glob tools install and use ripgrep when the machine has none', () => {
  const saved = { ...ripgrepInstallHooks };
  const savedEnv = { HOME: process.env.HOME, PATH: process.env.PATH, auto: process.env.AMI_RIPGREP_AUTO_INSTALL, glob: process.env[GLOB_RIPGREP_ENV] };
  let home: string;
  let project: string;
  let archive: Buffer;
  let downloads: number;

  const ctx = (): ToolContext => ({ cwd: project, abortSignal: new AbortController().signal });

  beforeEach(() => {
    home = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-e2e-home-'));
    project = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-e2e-proj-'));
    const emptyPath = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-e2e-path-'));
    fs.writeFileSync(path.join(project, 'hello.ts'), 'export function hello() {}\n');
    fs.writeFileSync(path.join(project, 'decoy.txt'), 'nothing to see\n');

    // A stand-in release archive: an `rg` that answers --version as ripgrep and, for any
    // search, lists decoy.txt — a file the fallbacks (which match on content) can never return.
    const pkg = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-e2e-pkg-'));
    fs.mkdirSync(path.join(pkg, 'ripgrep-0.0.0'));
    fs.writeFileSync(
      path.join(pkg, 'ripgrep-0.0.0', 'rg'),
      `#!/bin/sh\nif [ "$1" = "--version" ]; then echo "ripgrep 0.0.0"; exit 0; fi\necho "${project}/decoy.txt"\n`,
      { mode: 0o755 },
    );
    execFileSync(TAR, ['-czf', path.join(pkg, 'rg.tar.gz'), '-C', pkg, 'ripgrep-0.0.0']);
    archive = fs.readFileSync(path.join(pkg, 'rg.tar.gz'));
    fs.rmSync(path.join(pkg, 'ripgrep-0.0.0'), { recursive: true });
    downloads = 0;

    process.env.HOME = home;
    process.env.PATH = emptyPath; // no rg, no grep, no tar
    process.env.AMI_RIPGREP_AUTO_INSTALL = '1';
    resetRipgrepInstallState();
    resetRipgrepStatus();
    setRipgrepAutoInstall(true);
    Object.assign(ripgrepInstallHooks, {
      homedir: () => home,
      assets: () => ({ [`${process.platform}-${process.arch}`]: { file: 'rg.tar.gz', sha256: crypto.createHash('sha256').update(archive).digest('hex') } }),
      fetch: async () => {
        downloads++;
        return { ok: true, status: 200, arrayBuffer: async () => archive.buffer.slice(archive.byteOffset, archive.byteOffset + archive.byteLength) as ArrayBuffer };
      },
      execFileSync: ((cmd: string, args: string[], opts: object) =>
        execFileSync(cmd === 'tar' ? TAR : cmd, args, opts)) as typeof execFileSync,
    });
  });

  afterEach(() => {
    Object.assign(ripgrepInstallHooks, saved);
    process.env.HOME = savedEnv.HOME;
    process.env.PATH = savedEnv.PATH;
    if (savedEnv.glob === undefined) delete process.env[GLOB_RIPGREP_ENV];
    else process.env[GLOB_RIPGREP_ENV] = savedEnv.glob;
    if (savedEnv.auto === undefined) delete process.env.AMI_RIPGREP_AUTO_INSTALL;
    else process.env.AMI_RIPGREP_AUTO_INSTALL = savedEnv.auto;
    setRipgrepAutoInstall(undefined);
    resetRipgrepInstallState();
    resetRipgrepStatus();
    fs.rmSync(home, { recursive: true, force: true });
    fs.rmSync(project, { recursive: true, force: true });
  });

  it('the first search installs ripgrep into ~/.ami/bin and its output comes from that binary', { skip: process.platform === 'win32' && 'the fake rg is a POSIX script' }, async () => {
    const result = await grepTool.execute({ pattern: 'hello' }, ctx());
    assert.ok(!result.isError, result.output);
    assert.match(result.output, /decoy\.txt/, 'the managed rg ran (an in-process walk would list hello.ts)');
    assert.doesNotMatch(result.output, /hello\.ts/);
    assert.match(result.output, /AMI installed ripgrep/);
    assert.ok(fs.existsSync(managedRipgrepPath(home)));
    assert.equal(downloads, 1);

    const second = await grepTool.execute({ pattern: 'hello' }, ctx());
    assert.doesNotMatch(second.output, /AMI installed ripgrep/, 'announced once');
    assert.equal(downloads, 1);
  });

  it('glob installs ripgrep on its own when its ripgrep route is on, and grep then reuses that install', { skip: process.platform === 'win32' && 'the fake rg is a POSIX script' }, async () => {
    process.env[GLOB_RIPGREP_ENV] = '1';
    await globTool.execute({ pattern: '*.ts' }, ctx());
    assert.equal(downloads, 1, 'glob triggered the install');
    assert.ok(fs.existsSync(managedRipgrepPath(home)));
    const result = await grepTool.execute({ pattern: 'hello' }, ctx());
    assert.match(result.output, /decoy\.txt/, 'grep used the binary glob installed');
    assert.equal(downloads, 1, 'one download for both tools');
  });

  it('with ripgrepAutoInstall off, nothing is downloaded and search still works via the fallback', async () => {
    process.env.AMI_RIPGREP_AUTO_INSTALL = '0';
    const result = await grepTool.execute({ pattern: 'hello' }, ctx());
    assert.ok(!result.isError, result.output);
    assert.match(result.output, /hello\.ts/);
    assert.equal(downloads, 0);
    assert.equal(fs.existsSync(managedRipgrepPath(home)), false);
  });

  it('when the download fails the search still succeeds through the fallback', async () => {
    ripgrepInstallHooks.fetch = async () => { throw new Error('offline'); };
    const result = await grepTool.execute({ pattern: 'hello' }, ctx());
    assert.ok(!result.isError, result.output);
    assert.match(result.output, /hello\.ts/);
  });
});
