import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { runHintInstall, type HintInstallPlan } from '../src/lsp/hint-install';

// Reproducer for the TypeScript Stress scene of the demo recorder (canary issues #82/#83 follow-up):
// ami installed typescript-language-server with `npm install -g`, the install succeeded, but the binary
// landed in npm's global bin directory, which was not on ami's PATH, so the server was "installed but
// not found" and the LSP tool kept answering "No LSP server available".
describe('a server installed with npm -g is found even when npm\'s bin dir is not on PATH', () => {
  const plan: HintInstallPlan = {
    language: 'typescript',
    argv: ['npm', 'install', '-g', 'typescript-language-server', 'typescript'],
    display: 'npm install -g typescript-language-server typescript',
  };

  function withEnv<T>(fn: (prefixBin: string) => Promise<T>): Promise<T> {
    const prefix = fs.mkdtempSync(path.join(os.tmpdir(), 'npm-prefix-'));
    const bin = path.join(prefix, process.platform === 'win32' ? '' : 'bin');
    fs.mkdirSync(bin, { recursive: true });
    const saved = process.env.PATH;
    process.env.PATH = '/usr/bin:/bin';
    return fn(bin).finally(() => { process.env.PATH = saved; fs.rmSync(prefix, { recursive: true, force: true }); });
  }

  it('adds the npm global bin dir to PATH after a successful npm install', () => withEnv(async (bin) => {
    const prefix = process.platform === 'win32' ? bin : path.dirname(bin);
    const r = await runHintInstall(plan, async () => ({ code: 0, output: '' }), 1000, () => prefix);
    assert.equal(r.ok, true);
    assert.ok((process.env.PATH ?? '').split(path.delimiter).includes(bin), `PATH should include ${bin}: ${process.env.PATH}`);
  }));

  it('does nothing extra for a non-npm install or a failed install', () => withEnv(async (bin) => {
    const prefix = process.platform === 'win32' ? bin : path.dirname(bin);
    await runHintInstall({ ...plan, argv: ['pip', 'install', 'pyright'] }, async () => ({ code: 0, output: '' }), 1000, () => prefix);
    await runHintInstall(plan, async () => ({ code: 1, output: 'boom' }), 1000, () => prefix);
    assert.ok(!(process.env.PATH ?? '').split(path.delimiter).includes(bin));
  }));

  it('survives npm not reporting a prefix', () => withEnv(async () => {
    const r = await runHintInstall(plan, async () => ({ code: 0, output: '' }), 1000, () => undefined);
    assert.equal(r.ok, true);
  }));
});
