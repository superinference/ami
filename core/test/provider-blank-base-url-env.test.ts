// A base-URL variable exported blank means "not set". The OpenAI and Anthropic SDKs build a default
// instance when they load, read these variables, and reject an empty one, which aborted the whole
// process at start-up (`export OPENAI_BASE_URL=` was enough). Loading must survive it.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { ignoreBlankBaseUrlEnv } from '../src/sdk-env-hygiene';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

function loadsWith(env: Record<string, string>, entry: string): { ok: boolean; err: string } {
  try {
    execFileSync(process.execPath, ['--import', 'tsx', '-e', `import(${JSON.stringify(join(root, entry))}).then(() => process.exit(0), (e) => { console.error(String(e)); process.exit(3); })`], {
      cwd: root, env: { PATH: process.env.PATH ?? '', HOME: process.env.HOME ?? '', ...env }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 90_000,
    });
    return { ok: true, err: '' };
  } catch (e) {
    return { ok: false, err: String((e as { stderr?: string }).stderr ?? e) };
  }
}

describe('blank base-URL environment variables', () => {
  it('are dropped; set ones are kept', () => {
    const env: NodeJS.ProcessEnv = { OPENAI_BASE_URL: '  ', ANTHROPIC_BASE_URL: 'https://proxy.example/v1' };
    ignoreBlankBaseUrlEnv(env);
    assert.equal('OPENAI_BASE_URL' in env, false);
    assert.equal(env.ANTHROPIC_BASE_URL, 'https://proxy.example/v1');
    ignoreBlankBaseUrlEnv({});
  });

  it('do not stop the provider module from loading', () => {
    for (const env of [{ OPENAI_BASE_URL: '' }, { ANTHROPIC_BASE_URL: '' }, { OPENAI_BASE_URL: ' ', ANTHROPIC_BASE_URL: '' }]) {
      const r = loadsWith(env, 'src/provider-resolve-model.ts');
      assert.ok(r.ok, `${JSON.stringify(env)}: ${r.err.slice(0, 300)}`);
    }
  });
});
