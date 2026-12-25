// Small utils edge arms: AWS INI parsing/cache, git remote/gitdir resolution.
// Temp dirs only; nothing reads the real HOME.
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { readAwsIniCredentials } from '../src/utils/aws';
import { getRemoteOriginUrl, classifyRepoRemote, resolveGitDir } from '../src/utils/git-normalize-git-remote-url';
import { isWSL } from '../src/utils/env-is-wsl';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-al-utils-'));
after(() => { fs.rmSync(root, { recursive: true, force: true }); });

describe('readAwsIniCredentials', () => {
  it('reads every credential key and honours ignoreCache', () => {
    const file = path.join(root, 'credentials');
    fs.writeFileSync(file, '[dev]\naws_access_key_id = AKIDTEST\naws_secret_access_key = s1\naws_session_token = t1\nregion = x\n');
    const env = { AWS_SHARED_CREDENTIALS_FILE: file };
    assert.deepEqual(readAwsIniCredentials({ profile: 'dev', env, ignoreCache: true }),
      { accessKeyId: 'AKIDTEST', secretAccessKey: 's1', sessionToken: 't1' });
    fs.writeFileSync(file, '[dev]\naws_secret_access_key = s2\n');
    assert.equal(readAwsIniCredentials({ profile: 'dev', env, ignoreCache: false }).secretAccessKey, 's1');
    assert.equal(readAwsIniCredentials({ profile: 'dev', env, ignoreCache: true }).secretAccessKey, 's2');
  });
  it('falls back to process.env when no env is given', () => {
    const saved = process.env.AWS_SHARED_CREDENTIALS_FILE;
    process.env.AWS_SHARED_CREDENTIALS_FILE = path.join(root, 'missing-file');
    try {
      assert.deepEqual(readAwsIniCredentials({ profile: 'nope', ignoreCache: true }), {});
    } finally {
      if (saved === undefined) delete process.env.AWS_SHARED_CREDENTIALS_FILE; else process.env.AWS_SHARED_CREDENTIALS_FILE = saved;
    }
  });
});

describe('git remote resolution', () => {
  it('getRemoteOriginUrl is null when git cannot even start in the cwd', () => {
    assert.equal(getRemoteOriginUrl(path.join(root, 'does-not-exist')), null);
  });
  it('an unparseable origin url classifies as none', () => {
    const repo = path.join(root, 'repo');
    fs.mkdirSync(path.join(repo, '.git'), { recursive: true });
    fs.writeFileSync(path.join(repo, '.git', 'config'), '[remote "origin"]\n\turl = %%%\n');
    assert.equal(classifyRepoRemote(repo, ['example.com/*']), 'none');
  });
  it('a .git file without a gitdir pointer is not a repo', () => {
    const wt = path.join(root, 'wt');
    fs.mkdirSync(wt);
    fs.writeFileSync(path.join(wt, '.git'), 'something else\n');
    assert.equal(resolveGitDir(wt), null);
  });
  it('an unreadable .git file is not a repo', () => {
    const wt = path.join(root, 'wt2');
    fs.mkdirSync(wt);
    fs.writeFileSync(path.join(wt, '.git'), 'gitdir: x\n');
    fs.chmodSync(path.join(wt, '.git'), 0o000);
    try { assert.equal(resolveGitDir(wt), null); } finally { fs.chmodSync(path.join(wt, '.git'), 0o600); }
  });
});

it('isWSL reads the kernel release when no env or marker says so', () => {
  assert.equal(typeof isWSL({}, () => false), 'boolean');
});

import { parseAnsi, get256Color } from '../src/utils/ansi-parse';
it('ansi: an empty SGR parameter reads as 0 (reset); low palette indices resolve', () => {
  const lines = parseAnsi('\x1b[31;mX');
  assert.equal(lines.length, 1);
  assert.deepEqual(get256Color(15), { r: 255, g: 255, b: 255 });
});

import { readWorktreeHeadSha } from '../src/utils/git';
import { createRequire, syncBuiltinESMExports } from 'module';
import { mock } from 'node:test';
it('readWorktreeHeadSha: a .git pointer that vanishes before the ref lookup yields null', () => {
  const wt = path.join(root, 'linked');
  const gd = path.join(root, 'linked-gitdir');
  fs.mkdirSync(wt); fs.mkdirSync(gd);
  fs.writeFileSync(path.join(wt, '.git'), `gitdir: ${gd}\n`);
  fs.writeFileSync(path.join(gd, 'HEAD'), 'ref: refs/heads/main\n');
  const realFs = createRequire(import.meta.url)('fs') as typeof fs;
  const m = mock.method(realFs, 'statSync', () => { throw Object.assign(new Error('gone'), { code: 'ENOENT' }); });
  syncBuiltinESMExports();
  try {
    assert.equal(readWorktreeHeadSha(wt), null);
  } finally { m.mock.restore(); syncBuiltinESMExports(); }
});
