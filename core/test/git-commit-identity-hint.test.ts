// With no git identity configured, git_commit returned git's own "Please tell me who
// you are" and nothing else. In a recorded scene the model then went looking outside
// the project for someone's ~/.gitconfig and committed under that person's name. The
// failure now says to ask the user which name and email to use.
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { execFileSync } from 'child_process';
import { gitCommitTool } from '../src/tools/git-commit';

const IDENTITY_ENV = ['GIT_AUTHOR_NAME', 'GIT_AUTHOR_EMAIL', 'GIT_COMMITTER_NAME', 'GIT_COMMITTER_EMAIL', 'EMAIL', 'GIT_CONFIG_NOSYSTEM', 'GIT_CONFIG_GLOBAL'];

describe('git_commit without a git identity', () => {
  let dir: string;
  const saved: Record<string, string | undefined> = {};

  before(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-git-identity-'));
    for (const k of IDENTITY_ENV) { saved[k] = process.env[k]; delete process.env[k]; }
    // No system or global config, and no identity guessed from the user and host name.
    process.env.GIT_CONFIG_NOSYSTEM = '1';
    process.env.GIT_CONFIG_GLOBAL = path.join(dir, 'no-global-config');
    execFileSync('git', ['init', '-q'], { cwd: dir });
    execFileSync('git', ['config', 'user.useConfigOnly', 'true'], { cwd: dir });
    fs.writeFileSync(path.join(dir, 'hello.py'), 'print("hi")\n');
  });

  after(() => {
    for (const k of IDENTITY_ENV) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('says to ask the user for the name and email rather than guess one', async () => {
    const res = await gitCommitTool.execute!({ message: 'Add hello.py', files: ['hello.py'] }, { cwd: dir, abortSignal: new AbortController().signal });
    assert.equal(res.isError, true);
    assert.match(res.output, /git commit failed/);
    assert.match(res.output, /Git has no author identity/);
    assert.match(res.output, /Ask the user which name and email to commit with/);
    assert.match(res.output, /do not invent one or copy it from another config file/);
  });
});
