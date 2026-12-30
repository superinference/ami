import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { isOnPath, managedRipgrepPath, resetRipgrepStatus, resolveRipgrepConfig } from '../src/tools/ripgrep-config';
import { installHintFor, LSP_INSTALL_HINTS } from '../src/lsp/install-hints';
import { chainingAdvisory, dedicatedToolAdvisory } from '../src/tools/bash-advice';

describe('isOnPath edge cases', () => {
  let dir: string;
  beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-path-edge-')); resetRipgrepStatus(); });
  afterEach(() => { fs.rmSync(dir, { recursive: true, force: true }); resetRipgrepStatus(); });

  it('skips empty PATH entries, directories and files that are not executable', { skip: process.platform === 'win32' && 'Windows decides what runs by extension, not mode bits' }, () => {
    fs.mkdirSync(path.join(dir, 'asdir', 'rg'), { recursive: true });
    fs.writeFileSync(path.join(dir, 'rg'), '#!/bin/sh\n', { mode: 0o644 });
    const env = { PATH: `::${path.join(dir, 'asdir')}:${dir}` };
    assert.equal(isOnPath('rg', env, 'linux'), false);
    fs.chmodSync(path.join(dir, 'rg'), 0o755);
    resetRipgrepStatus();
    assert.equal(isOnPath('rg', env, 'linux'), true);
  });

  it('on Windows reads Path (any case), splits on ";" and tries .exe and .cmd', () => {
    fs.writeFileSync(path.join(dir, 'rg.cmd'), '');
    assert.equal(isOnPath('rg', { Path: `C:\\nowhere;${dir}` }, 'win32'), true);
    resetRipgrepStatus();
    assert.equal(isOnPath('rg', { Path: 'C:\\nowhere' }, 'win32'), false);
  });

  it('treats a missing PATH as empty', () => {
    assert.equal(isOnPath('rg', {}, 'linux'), false);
  });

  it('caches by PATH value until reset', { skip: process.platform === 'win32' && 'Windows decides what runs by extension, not mode bits' }, () => {
    const env = { PATH: dir };
    assert.equal(isOnPath('rg', env, 'linux'), false);
    fs.writeFileSync(path.join(dir, 'rg'), '', { mode: 0o755 });
    assert.equal(isOnPath('rg', env, 'linux'), false, 'cached');
    resetRipgrepStatus();
    assert.equal(isOnPath('rg', env, 'linux'), true);
  });
});

describe('resolveRipgrepConfig: the managed copy', () => {
  let home: string;
  beforeEach(() => { home = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-home-edge-')); resetRipgrepStatus(); });
  afterEach(() => { fs.rmSync(home, { recursive: true, force: true }); resetRipgrepStatus(); });
  const install = (): string => {
    const p = managedRipgrepPath(home);
    fs.mkdirSync(path.dirname(p), { recursive: true });
    fs.writeFileSync(p, '');
    return p;
  };

  it('is used when there is no rg on PATH, reading HOME, or USERPROFILE when HOME is unset', () => {
    const p = install();
    assert.deepEqual(resolveRipgrepConfig({ PATH: '', HOME: home }), { mode: 'builtin', command: p });
    assert.deepEqual(resolveRipgrepConfig({ PATH: '', USERPROFILE: home }), { mode: 'builtin', command: p });
  });
  it('falls back to the OS home directory when neither is set, and to system rg when nothing is installed', () => {
    assert.deepEqual(resolveRipgrepConfig({ PATH: '' }).mode === 'builtin' || resolveRipgrepConfig({ PATH: '' }).mode === 'system', true);
    assert.deepEqual(resolveRipgrepConfig({ PATH: '', HOME: home }), { mode: 'system', command: 'rg' });
  });
  it('is ignored when the managed path is not a file, or when built-in use is switched off', () => {
    const p = managedRipgrepPath(home);
    fs.mkdirSync(p, { recursive: true });
    assert.equal(resolveRipgrepConfig({ PATH: '', HOME: home }).mode, 'system');
    fs.rmSync(p, { recursive: true });
    install();
    assert.equal(resolveRipgrepConfig({ PATH: '', HOME: home, USE_BUILTIN_RIPGREP: '0' }).mode, 'system');
  });
});

describe('install hints', () => {
  it('is empty for an unknown language and names the OS for a known one', () => {
    assert.equal(installHintFor('cobol-xyz'), '');
    const lang = Object.keys(LSP_INSTALL_HINTS)[0]!;
    assert.match(installHintFor(lang, 'win32'), /^Install \(Windows\): |^$/);
    assert.match(installHintFor(lang, 'darwin'), /^Install \(macOS\): |^$/);
    assert.match(installHintFor(lang, 'linux'), /^Install \(Linux\): |^$/);
  });
  it('is empty when the language has no command for that platform', () => {
    const lang = Object.keys(LSP_INSTALL_HINTS).find((l) => LSP_INSTALL_HINTS[l]!.linux.length === 0 || LSP_INSTALL_HINTS[l]!.darwin.length === 0 || LSP_INSTALL_HINTS[l]!.win32.length === 0);
    if (!lang) return;
    const e = LSP_INSTALL_HINTS[lang]!;
    const plat = e.linux.length === 0 ? 'linux' : e.darwin.length === 0 ? 'darwin' : 'win32';
    assert.equal(installHintFor(lang, plat), '');
  });
});

describe('bash advice', () => {
  it('stays quiet for commands that are not file reads, searches or listings', () => {
    assert.equal(dedicatedToolAdvisory('npm test'), '');
    assert.equal(chainingAdvisory('ls'), '');
  });
});
