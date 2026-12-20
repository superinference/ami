/**
 * Tests for the persistent GitHub-repo -> local-clone-path registry with MRU ordering
 * (parity: the reference's `githubRepoPathMapping.ts`). All state lives in the GLOBAL
 * config (`~/.ami/config.json`); each test points HOME at a throwaway dir and builds
 * real temp git repos so detection/validation exercise actual `git` plumbing.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { execFileSync } from 'child_process';

import { updateGithubRepoPathMapping } from '../src/github-repo-path-mapping';
import {
  saveGlobalConfig,
  loadGlobalConfig,
  validateProjectConfigValues,
  KNOWN_CONFIG_KEYS,
} from '../src/config';
import { canonicalGitRoot } from '../src/reference-journal';
import { resetRepositoryCaches } from '../src/detect-repository';

const tmpDirs: string[] = [];

function makeRepo(remoteUrl?: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-ghrepo-path-'));
  tmpDirs.push(dir);
  const run = (args: string[]) =>
    execFileSync('git', args, { cwd: dir, stdio: ['ignore', 'ignore', 'ignore'] });
  run(['init', '-q']);
  if (remoteUrl !== undefined) run(['remote', 'add', 'origin', remoteUrl]);
  return dir;
}

describe('github repo path mapping (global config, MRU registry)', () => {
  let home: string;
  let prevHome: string | undefined;
  let prevUserProfile: string | undefined;

  beforeEach(() => {
    home = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-ghrepo-home-'));
    prevHome = process.env.HOME;
    prevUserProfile = process.env.USERPROFILE;
    process.env.HOME = home;
    delete process.env.USERPROFILE;
  });

  afterEach(() => {
    if (prevHome !== undefined) process.env.HOME = prevHome; else delete process.env.HOME;
    if (prevUserProfile !== undefined) process.env.USERPROFILE = prevUserProfile; else delete process.env.USERPROFILE;
    resetRepositoryCaches();
    fs.rmSync(home, { recursive: true, force: true });
    while (tmpDirs.length) {
      const d = tmpDirs.pop()!;
      try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* best effort */ }
    }
  });

  // --- getKnownPathsForRepo ------------------------------------------------
    // --- updateGithubRepoPathMapping -----------------------------------------
          it('no-ops when cwd has no origin remote', async () => {
    const repo = makeRepo();
    await updateGithubRepoPathMapping(repo);
    assert.equal(loadGlobalConfig()?.githubRepoPaths, undefined);
  });

  it('no-ops when the repo is not hosted on github.com', async () => {
    const repo = makeRepo('git@gitlab.com:acme/widget.git');
    await updateGithubRepoPathMapping(repo);
    assert.equal(loadGlobalConfig()?.githubRepoPaths, undefined);
  });

  it('records the canonical clone root under the lowercased owner/repo key', async () => {
    const repo = makeRepo('git@github.com:Acme/Widget.git');
    await updateGithubRepoPathMapping(repo);
    assert.deepEqual(loadGlobalConfig()?.githubRepoPaths, { 'acme/widget': [canonicalGitRoot(repo)] });
  });

  it('promotes the most recently used clone to the front without duplicating it', async () => {
    const a = makeRepo('https://github.com/acme/widget.git');
    const b = makeRepo('https://github.com/acme/widget.git');
    await updateGithubRepoPathMapping(a);
    await updateGithubRepoPathMapping(b);
    await updateGithubRepoPathMapping(a);
    assert.deepEqual(loadGlobalConfig()?.githubRepoPaths?.['acme/widget'], [canonicalGitRoot(a), canonicalGitRoot(b)]);
  });

  it('leaves the registry untouched when the clone is already first', async () => {
    const a = makeRepo('https://github.com/acme/widget.git');
    await updateGithubRepoPathMapping(a);
    const before = JSON.stringify(loadGlobalConfig()?.githubRepoPaths);
    await updateGithubRepoPathMapping(a);
    assert.equal(JSON.stringify(loadGlobalConfig()?.githubRepoPaths), before);
  });

  // --- filterExistingPaths -------------------------------------------------
      // --- validateRepoAtPath --------------------------------------------------
          // --- removePathFromRepo --------------------------------------------------
          // --- config schema -------------------------------------------------------
  it('githubRepoPaths is a recognized config key', () => {
    assert.ok(KNOWN_CONFIG_KEYS.has('githubRepoPaths'));
  });

  it('validateProjectConfigValues flags a non-array githubRepoPaths entry', () => {
    const issues = validateProjectConfigValues({
      githubRepoPaths: { 'acme/widget': 'not-an-array' },
    } as never);
    assert.ok(issues.some(i => i.field === 'githubRepoPaths.acme/widget'));
  });

  it('validateProjectConfigValues accepts a well-formed githubRepoPaths map', () => {
    const issues = validateProjectConfigValues({
      githubRepoPaths: { 'acme/widget': ['/p1', '/p2'] },
    } as never);
    assert.equal(issues.some(i => i.field.startsWith('githubRepoPaths')), false);
  });
});
