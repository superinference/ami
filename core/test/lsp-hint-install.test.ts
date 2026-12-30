import * as path from 'node:path';
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { LSP_INSTALL_HINTS } from '../src/lsp/install-hints';
import {
  parseAutomatable, planHintInstall, runHintInstall, extendPathWithToolBins, type HintRunner,
} from '../src/lsp/hint-install';

describe('parseAutomatable', () => {
  it('accepts allowlisted package-manager commands and adds non-interactive flags', () => {
    assert.deepEqual(parseAutomatable('npm install -g bash-language-server'), ['npm', 'install', '-g', 'bash-language-server']);
    assert.deepEqual(parseAutomatable('cs install metals  (install Coursier first: https://x)'), ['cs', 'install', 'metals']);
    assert.ok(parseAutomatable('winget install LLVM.LLVM')!.includes('--accept-package-agreements'));
    assert.ok(parseAutomatable('choco install terraform-ls')!.includes('-y'));
  });
  it('rejects sudo, prose, compound shell and unknown programs', () => {
    for (const bad of ['sudo apt install clangd', 'Download https://x/releases', 'brew tap a/b && brew install c',
      'snap install marksman', 'npm install -g x; rm -rf /', 'curl https://x | sh', 'npm']) {
      assert.equal(parseAutomatable(bad), null, bad);
    }
  });
});

describe('planHintInstall', () => {
  const have = (...bins: string[]) => (c: string) => bins.includes(c);
  it('picks the first command whose package manager is present', () => {
    assert.equal(planHintInstall('python', 'linux', have('pip'))!.display, 'pip install pyright');
    assert.equal(planHintInstall('python', 'linux', have('npm', 'pip'))!.display, 'npm install -g pyright');
  });
  it('is per-OS', () => {
    assert.equal(planHintInstall('go', 'darwin', have('brew'))!.display, 'brew install gopls');
    assert.equal(planHintInstall('c', 'win32', have('winget'))!.argv[0], 'winget');
  });
  it('is undefined when no manager is present or only manual steps exist', () => {
    assert.equal(planHintInstall('typescript', 'linux', have()), undefined);
    assert.equal(planHintInstall('kotlin', 'linux', have('npm')), undefined);
    assert.equal(planHintInstall('nope', 'linux', have('npm')), undefined);
  });
  it('every npm/gem/dotnet-based server is automatable on every OS when its manager exists', () => {
    for (const lang of ['typescript', 'bash', 'yaml', 'json', 'php', 'ruby', 'csharp', 'haskell', 'ocaml']) {
      for (const os of ['linux', 'darwin', 'win32'] as const) {
        assert.ok(planHintInstall(lang, os, () => true), `${lang}/${os}`);
      }
    }
    assert.ok(Object.keys(LSP_INSTALL_HINTS).length > 20);
  });
});

describe('runHintInstall', () => {
  const plan = { language: 'bash', argv: ['npm', 'install', '-g', 'x'], display: 'npm install -g x' };
  it('reports success on exit 0 and failure with the output tail otherwise', async () => {
    const ok: HintRunner = async () => ({ code: 0, output: '' });
    assert.deepEqual(await runHintInstall(plan, ok), { ok: true, command: 'npm install -g x' });
    const bad: HintRunner = async () => ({ code: 243, output: 'EACCES: permission denied' });
    const r = await runHintInstall(plan, bad);
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /exited 243.*EACCES/);
  });
});

describe('extendPathWithToolBins', () => {
  it('appends only existing, missing dirs', () => {
    const env: NodeJS.ProcessEnv = { PATH: '/usr/bin' };
    extendPathWithToolBins(env, ['/usr/bin', '/definitely/not/here', process.cwd()]);
    assert.equal(env.PATH, `/usr/bin${path.delimiter}${process.cwd()}`);
  });
});
