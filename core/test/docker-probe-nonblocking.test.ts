/**
 * The Docker probe that runs while the app is interactive must not stop the
 * event loop: timers, key handling and redraws go on while the daemon answers.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';

import { probeDockerAvailability, getSandboxUnavailableReasonAsync, _resetDockerAvailableCache } from '../src/tools/docker-sandbox';
import { shellHooks } from '../src/utils/shell';
import { bashTool, _bashHooks } from '../src/tools/bash';
import type { ToolContext } from '../src/types';

type Done = (err: Error | null, stdout?: string, stderr?: string) => void;

/** A docker CLI that answers (or fails with `err`) after `ms`, without blocking. */
function dockerAnswersAfter(ms: number, err: Error | null = null) {
  return mock.method(shellHooks, 'execFile', ((_f: string, _a: string[], _o: unknown, done: Done) => {
    setTimeout(() => done(err, '29.0.0', ''), ms);
  }) as unknown as typeof shellHooks.execFile);
}

beforeEach(() => _resetDockerAvailableCache());
afterEach(() => { mock.restoreAll(); _resetDockerAvailableCache(); });

describe('Docker probe without blocking', () => {
  it('keeps timers firing while bash asks a slow daemon before a container command', async () => {
    // A daemon that takes 120 ms either way: waited for synchronously, nothing else runs.
    mock.method(shellHooks, 'execSync', () => {
      const until = Date.now() + 120;
      while (Date.now() < until) { /* the event loop is stopped, as a real execSync stops it */ }
      return Buffer.from('29.0.0');
    });
    dockerAnswersAfter(120);
    mock.method(_bashHooks, 'execCommand', async () => ({ stdout: 'ran', stderr: '', exitCode: 0 }));
    let ticks = 0;
    const timer = setInterval(() => ticks++, 10);
    const result = await bashTool.execute({ command: 'echo ran' }, {
      cwd: process.cwd(),
      abortSignal: new AbortController().signal,
      sandbox: { mode: 'container', projectDir: process.cwd() },
    } as unknown as ToolContext);
    clearInterval(timer);
    assert.equal(result.isError, false, String(result.output));
    assert.ok(ticks >= 3, `the timer fired ${ticks} times while bash waited for the daemon`);
  });

  it('lets timers fire while the daemon is slow to answer', async () => {
    dockerAnswersAfter(120);
    let ticks = 0;
    const timer = setInterval(() => ticks++, 10);
    const result = await probeDockerAvailability();
    clearInterval(timer);
    assert.deepEqual(result, { available: true });
    assert.ok(ticks >= 3, `the timer fired ${ticks} times during a 120 ms probe`);
  });

  it('remembers a positive answer and asks the daemon once', async () => {
    const docker = dockerAnswersAfter(0);
    await probeDockerAvailability();
    await probeDockerAvailability();
    assert.equal(docker.mock.callCount(), 1);
  });

  it('classifies a failure and reuses it instead of asking again at once', async () => {
    const docker = dockerAnswersAfter(0, Object.assign(new Error('spawn docker ENOENT'), { code: 'ENOENT' }));
    assert.equal((await probeDockerAvailability()).cause, 'cli-missing');
    assert.equal((await probeDockerAvailability()).cause, 'cli-missing');
    assert.equal(docker.mock.callCount(), 1);
  });

  it('does not start a probe for an aborted turn, and does not remember an abort', async () => {
    const docker = dockerAnswersAfter(0);
    const aborted = new AbortController();
    aborted.abort();
    assert.equal((await probeDockerAvailability({ signal: aborted.signal })).cause, 'aborted');
    assert.equal(docker.mock.callCount(), 0);
    mock.restoreAll();
    dockerAnswersAfter(0, Object.assign(new Error('The operation was aborted'), { name: 'AbortError' }));
    assert.equal((await probeDockerAvailability({ timeoutMs: 50 })).cause, 'aborted');
    mock.restoreAll();
    dockerAnswersAfter(0);
    assert.deepEqual(await probeDockerAvailability(), { available: true });
  });

  it('only asks the daemon when the policy wants a container on this platform', async () => {
    const docker = dockerAnswersAfter(0, new Error('Cannot connect to the Docker daemon'));
    assert.equal(await getSandboxUnavailableReasonAsync(undefined), null);
    assert.equal(await getSandboxUnavailableReasonAsync({ mode: 'off' }), null);
    assert.match((await getSandboxUnavailableReasonAsync({ mode: 'container', enabledPlatforms: ['zeta-os'] }))!, /excluded/);
    assert.equal(docker.mock.callCount(), 0);
    assert.match((await getSandboxUnavailableReasonAsync({ mode: 'container' }))!, /UNsandboxed/);
    assert.equal(docker.mock.callCount(), 1);
  });
});
