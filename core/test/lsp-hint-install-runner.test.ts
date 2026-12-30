import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { runHintInstall, toolBinDirs, type HintInstallPlan } from '../src/lsp/hint-install';

const plan = (argv: string[]): HintInstallPlan => ({ language: 'x', argv, display: argv.join(' ') });
const node = (code: string): string[] => [process.execPath, '-e', code];

describe('hint install: the real process runner', () => {
  it('succeeds when the command exits 0', async () => {
    const r = await runHintInstall(plan(node('process.stdout.write("done")')));
    assert.equal(r.ok, true);
  });

  it('reports the exit code and the tail of the output when the command fails', async () => {
    const r = await runHintInstall(plan(node('process.stderr.write("boom: no network"); process.exit(3)')));
    assert.equal(r.ok, false);
    assert.match(r.ok ? '' : r.error, /exited 3: boom: no network/);
  });

  it('reports a program that cannot be started', async () => {
    const r = await runHintInstall(plan(['definitely-not-a-real-program-xyz', 'install']));
    assert.equal(r.ok, false);
    assert.match(r.ok ? '' : r.error, process.platform === 'win32' ? /exited 1: / : /exited abnormally: .*ENOENT/);
  });

  it('kills a command that runs past the timeout and says so', async () => {
    const r = await runHintInstall(plan(node('setInterval(() => {}, 1000)')), undefined, 200);
    assert.equal(r.ok, false);
    assert.match(r.ok ? '' : r.error, /\[timed out\]/);
  });

  it('keeps only the tail of very long output', async () => {
    const r = await runHintInstall(plan(node('process.stderr.write("A".repeat(10000) + "END"); process.exit(1)')));
    assert.equal(r.ok, false);
    const err = r.ok ? '' : r.error;
    assert.ok(err.endsWith('END'));
    assert.ok(err.length < 600);
  });
});

describe('hint install: tool bin directories', () => {
  it('adds the Homebrew prefixes on macOS only', () => {
    assert.ok(toolBinDirs('/h', 'darwin').includes('/opt/homebrew/bin'));
    assert.ok(!toolBinDirs('/h', 'linux').includes('/opt/homebrew/bin'));
    assert.ok(toolBinDirs('/h', 'win32').some((d) => d.endsWith('.cargo/bin') || d.endsWith('.cargo\\bin')));
  });
  it('defaults to the current home and platform', () => {
    assert.ok(toolBinDirs().length >= 7);
  });
});
