import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { grepTool } from '../src/tools/grep';
import { ripgrepInstallHooks, resetRipgrepInstallState, setRipgrepAutoInstall } from '../src/tools/ripgrep-install';
import { resetRipgrepStatus } from '../src/tools/ripgrep-config';
import {
  describePrerequisite, getPrerequisites, onPrerequisiteChange, prerequisiteProblems,
  recordPrerequisite, resetPrerequisites, ripgrepInstallHint,
} from '../src/prerequisites';
import type { ToolContext } from '../src/types';

// A missing prerequisite must never be silent: the model's tool result, listeners (TUI, detached
// stderr) and the registry all report that ripgrep is missing, why, and how to install it.
describe('ripgrep that cannot be installed is reported, not swallowed', () => {
  const saved = { ...ripgrepInstallHooks };
  const savedEnv = { HOME: process.env.HOME, PATH: process.env.PATH, auto: process.env.AMI_RIPGREP_AUTO_INSTALL };
  let home: string;
  let project: string;
  const ctx = (): ToolContext => ({ cwd: project, abortSignal: new AbortController().signal });
  const search = () => grepTool.execute({ pattern: 'hello', path: project }, ctx());

  beforeEach(() => {
    home = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-vis-home-'));
    project = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-vis-proj-'));
    fs.writeFileSync(path.join(project, 'a.ts'), 'export function hello() {}\n');
    process.env.HOME = home;
    process.env.PATH = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-vis-path-')); // no rg anywhere
    process.env.AMI_RIPGREP_AUTO_INSTALL = '1';
    resetRipgrepInstallState();
    resetRipgrepStatus();
    resetPrerequisites();
    setRipgrepAutoInstall(true);
    Object.assign(ripgrepInstallHooks, {
      homedir: () => home,
      platform: () => 'linux' as NodeJS.Platform,
      assets: () => ({ 'linux-x64': { file: 'rg.tar.gz', sha256: 'a'.repeat(64) } }),
      arch: () => 'x64',
      fetch: async () => ({ ok: false, status: 503, arrayBuffer: async () => new ArrayBuffer(0) }),
    });
  });
  afterEach(() => {
    Object.assign(ripgrepInstallHooks, saved);
    process.env.HOME = savedEnv.HOME;
    process.env.PATH = savedEnv.PATH;
    if (savedEnv.auto === undefined) delete process.env.AMI_RIPGREP_AUTO_INSTALL;
    else process.env.AMI_RIPGREP_AUTO_INSTALL = savedEnv.auto;
    setRipgrepAutoInstall(undefined);
    resetRipgrepInstallState();
    resetRipgrepStatus();
    resetPrerequisites();
    fs.rmSync(home, { recursive: true, force: true });
    fs.rmSync(project, { recursive: true, force: true });
  });

  it('a failed download tells the model why and how to install ripgrep, once, and still returns results', async () => {
    const seen: string[] = [];
    const off = onPrerequisiteChange((s) => seen.push(`${s.id}:${s.state}`));
    const first = await search();
    assert.ok(!first.isError, 'the slower search still works');
    assert.match(first.output, /a\.ts/);
    assert.match(first.output, /ripgrep could not be installed \(download failed: HTTP 503\)/);
    assert.match(first.output, /install it yourself: apt install ripgrep/);
    assert.match(first.output, /slower fallback/);
    assert.deepEqual(seen, ['ripgrep:failed']);

    const second = await search();
    assert.doesNotMatch(second.output, /could not be installed/, 'the model is told once, not on every search');
    assert.equal(seen.length, 1, 'listeners are not re-notified for the same failure');
    off();

    const [problem] = prerequisiteProblems();
    assert.equal(problem!.id, 'ripgrep');
    assert.equal(problem!.state, 'failed');
  });

  it('opting out of the automatic install is reported as declined, with the manual command', async () => {
    process.env.AMI_RIPGREP_AUTO_INSTALL = '0';
    const out = (await search()).output;
    assert.match(out, /ripgrep is not installed \(automatic install is off/);
    assert.match(out, /to install it: apt install ripgrep/);
    assert.equal(getPrerequisites()[0]!.state, 'declined');
  });

  it('a platform with no pinned build is reported as unavailable, not as a transient failure', async () => {
    Object.assign(ripgrepInstallHooks, { assets: () => ({}) });
    const out = (await search()).output;
    assert.match(out, /ripgrep is not installed and AMI has no installer for this machine/);
    assert.equal(getPrerequisites()[0]!.state, 'unavailable');
  });

  it('a ripgrep that is already on PATH records ok and adds no note', async () => {
    const bin = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-vis-bin-'));
    fs.writeFileSync(path.join(bin, 'rg'), '#!/bin/sh\necho "$PWD/a.ts"\n', { mode: 0o755 });
    process.env.PATH = bin;
    const out = (await search()).output;
    assert.doesNotMatch(out, /ripgrep/i);
    assert.equal(getPrerequisites()[0]!.state, 'ok');
    assert.deepEqual(prerequisiteProblems(), []);
    fs.rmSync(bin, { recursive: true, force: true });
  });
});

describe('prerequisite registry', () => {
  beforeEach(() => resetPrerequisites());
  it('renders one line per state, with the fix only where the user must act', () => {
    const base = { id: 'lsp:go', label: 'Go language server' };
    assert.equal(describePrerequisite({ ...base, state: 'installing', at: 0 }), 'Installing Go language server…');
    assert.equal(describePrerequisite({ ...base, state: 'installed', at: 0 }), 'Installed Go language server');
    assert.equal(describePrerequisite({ ...base, state: 'ok', at: 0 }), 'Go language server is available');
    assert.equal(
      describePrerequisite({ ...base, state: 'failed', reason: 'exit 1', fix: 'go install golang.org/x/tools/gopls@latest', at: 0 }),
      'Go language server could not be installed (exit 1) — install it yourself: go install golang.org/x/tools/gopls@latest',
    );
  });
  it('per-OS ripgrep hints', () => {
    assert.match(ripgrepInstallHint('darwin'), /brew install ripgrep/);
    assert.match(ripgrepInstallHint('win32'), /winget install/);
    assert.match(ripgrepInstallHint('linux'), /apt install ripgrep/);
  });
  it('a throwing listener never breaks recording, and a state change is reported again', () => {
    const states: string[] = [];
    onPrerequisiteChange(() => { throw new Error('bad sink'); });
    onPrerequisiteChange((s) => states.push(s.state));
    recordPrerequisite({ id: 'x', label: 'x', state: 'installing' });
    recordPrerequisite({ id: 'x', label: 'x', state: 'failed', reason: 'boom' });
    recordPrerequisite({ id: 'x', label: 'x', state: 'failed', reason: 'boom' });
    recordPrerequisite({ id: 'x', label: 'x', state: 'failed', reason: 'other' });
    assert.deepEqual(states, ['installing', 'failed', 'failed']);
  });
});
