/**
 * getSessionEnvironmentVars: the variables the assembled session script sets, as
 * /session-env reports them. (Moved from common's former duplicate of this module.)
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { getSessionEnvironmentVars, invalidateSessionEnvCache, sessionEnvDirPath, _sessionEnvHooks } from '../src/session-environment';

let dir: string;
let env: NodeJS.ProcessEnv;
const sid = 'vars-1';

beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-senv-vars-'));
  env = { SUPERINFERENCE_DATA_DIR: dir, AMI_CONFIG_DIR: dir };
  invalidateSessionEnvCache();
});
afterEach(() => {
  invalidateSessionEnvCache();
  _sessionEnvHooks.platform = process.platform;
  fs.rmSync(dir, { recursive: true, force: true });
});

describe('getSessionEnvironmentVars', () => {
  it('is empty when nothing is configured', async () => {
    assert.deepEqual(await getSessionEnvironmentVars(sid, env), {});
  });

  it('parses export / bare / quoted assignments and ignores other lines', { skip: process.platform === 'win32' && 'session env files are not supported on Windows' }, async () => {
    const envFile = path.join(dir, 'activate.sh');
    fs.writeFileSync(envFile, [
      '# a comment',
      'export VIRTUAL_ENV=/opt/venv',
      'PATH_EXTRA=/opt/venv/bin',
      'export QUOTED="a b c"',
      "export SINGLE='x y'",
      'export EQ=a=b',
      'source /opt/venv/bin/activate',
      '   ',
      'if [ -n "$X" ]; then :; fi',
      '1BAD=x',
    ].join('\n'));
    assert.deepEqual(await getSessionEnvironmentVars(sid, { ...env, AMI_ENV_FILE: envFile }), {
      VIRTUAL_ENV: '/opt/venv', PATH_EXTRA: '/opt/venv/bin', QUOTED: 'a b c', SINGLE: 'x y', EQ: 'a=b',
    });
  });

  it('a later hook fragment wins over the env file on a repeated name', { skip: process.platform === 'win32' && 'session env files are not supported on Windows' }, async () => {
    const envFile = path.join(dir, 'activate.sh');
    fs.writeFileSync(envFile, 'export A=1\nexport B=fromfile');
    const sessionDir = sessionEnvDirPath(sid, env);
    fs.mkdirSync(sessionDir, { recursive: true });
    fs.writeFileSync(path.join(sessionDir, 'setup-hook-0.sh'), 'export B=fromhook\nexport C=3');
    assert.deepEqual(await getSessionEnvironmentVars(sid, { ...env, AMI_ENV_FILE: envFile }), { A: '1', B: 'fromhook', C: '3' });
  });

  it('is empty on Windows', async () => {
    const envFile = path.join(dir, 'activate.sh');
    fs.writeFileSync(envFile, 'export A=1');
    _sessionEnvHooks.platform = 'win32';
    assert.deepEqual(await getSessionEnvironmentVars(sid, { ...env, AMI_ENV_FILE: envFile }), {});
  });
});
