import { describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { checkChromiumSandbox, applyNoSandboxEnv } from '../src/mcp/chromium-sandbox';
import { bedrockMessagesRoute } from '../src/bedrock-messages';
import { validateMcpServerConfigShape } from '../src/mcp/manager-mcp-server-validation';
import { _tmuxHooks } from '../src/worktree-manager-parse-pr-reference';
import { formatResult } from '../src/tools/grep-sort-files-with-matches-by-mtime';
import { classifyBashCommand } from '../src/permissions-bash-classifier';
import { extractBaseCommands, getSimpleCommandPrefix } from '../src/permissions-bash-decompose-prefix';

function withPath<T>(value: string, run: () => T): T {
  const before = process.env.PATH;
  process.env.PATH = value;
  try { return run(); } finally { process.env.PATH = before; }
}

describe('small paths', () => {
  it('finds Chrome on PATH and asks it whether its sandbox starts', { skip: process.platform !== 'linux' }, async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-chrome-'));
    const before = process.env.PATH;
    try {
      fs.writeFileSync(path.join(dir, 'google-chrome'), '#!/bin/sh\nexit 0\n', { mode: 0o755 });
      process.env.PATH = dir;
      assert.equal(await checkChromiumSandbox(), 'works');
    } finally {
      process.env.PATH = before;
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('leaves a variable the server already has', async () => {
    const env = { ZETA_NO_SANDBOX: 'mine' };
    const check = mock.fn(async () => 'blocked' as const);
    await applyNoSandboxEnv('zeta', env, { ZETA_NO_SANDBOX: '1' }, check);
    assert.equal(env.ZETA_NO_SANDBOX, 'mine');
    assert.equal(check.mock.callCount(), 0);
  });

  it('keeps a Bedrock address and name that are already in form', () => {
    const route = bedrockMessagesRoute({ provider: 'amazon-bedrock', baseUrl: 'https://zeta.invalid/anthropic/v1/' } as never, 'eu.anthropic.zeta-model-v1:0', {});
    assert.deepEqual(route, { baseURL: 'https://zeta.invalid/anthropic/v1', modelId: 'anthropic.zeta-model' });
  });

  it('refuses a no-sandbox setting that is not a map of strings', () => {
    assert.match(validateMcpServerConfigShape({ command: 'z', noSandboxEnv: { A: 1 } }).join(), /noSandboxEnv/);
  });

  it('says why tmux could not run when there is none', { skip: process.platform === 'win32' }, () => {
    const result = withPath('/nonexistent', () => _tmuxHooks.run(['ls']));
    assert.equal(result.ok, false);
    assert.match(result.error!, /tmux/);
  });

  it('counts a single match in the singular', () => {
    assert.match(formatResult('a.ts:1', 'zeta', 100, 0, 'count').output, /1 total occurrence\b/);
  });

  it('classifies and splits commands with wrappers, blanks and setters', () => {
    assert.equal(classifyBashCommand('date -s 2020-01-01'), 'unsafe');
    assert.equal(classifyBashCommand('ls | xargs chmod 777'), 'unsafe');
    assert.deepEqual(extractBaseCommands('nice 5 ls'), ['nice', 'ls']);
    assert.equal(getSimpleCommandPrefix('   '), null);
  });
});
