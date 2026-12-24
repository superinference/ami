/**
 * A failing test run piped into another command (`pytest | tail`) must be
 * reported as a failure, while other pipelines keep the last stage's status.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { ProcessManager } from '../src/process-manager';
import { bashTool } from '../src/tools/bash';
import { pipesTestRunnerOutput } from '../src/tools/test-log';
import type { ToolContext } from '../src/types';

let pm: ProcessManager | undefined;
let tmp = '';
const prevSandbox = process.env.AMI_SANDBOX;
afterEach(() => {
  try { pm?.cleanup(); } catch { /* ignore */ }
  pm = undefined;
  if (tmp) fs.rmSync(tmp, { recursive: true, force: true });
  if (prevSandbox === undefined) delete process.env.AMI_SANDBOX; else process.env.AMI_SANDBOX = prevSandbox;
});

function setup(): ToolContext {
  process.env.AMI_SANDBOX = 'off';
  tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'pipefail-')));
  // A stand-in test runner that fails.
  fs.writeFileSync(path.join(tmp, 'pytest'), '#!/bin/sh\necho "1 failed"\nexit 3\n', { mode: 0o755 });
  pm = new ProcessManager(tmp);
  return { cwd: tmp, abortSignal: new AbortController().signal, processManager: pm } as unknown as ToolContext;
}

describe('bash: test runner output piped into another command', { skip: process.platform === 'win32' }, () => {
  it('reports a failing test run as an error even when piped', async () => {
    const res = await bashTool.execute({ command: './pytest | cat' }, setup());
    assert.equal(res.isError, true, res.output);
    assert.match(res.output, /1 failed/);
  });
  it('leaves other pipelines on the last stage status', async () => {
    const res = await bashTool.execute({ command: 'false | cat' }, setup());
    assert.notEqual(res.isError, true, res.output);
  });
  it('detects only earlier-stage test runners, outside quotes and ||', () => {
    assert.equal(pipesTestRunnerOutput('npm test | tee log'), true);
    assert.equal(pipesTestRunnerOutput('go test ./... 2>&1 | tail -20'), true);
    assert.equal(pipesTestRunnerOutput('cat log | grep pytest'), false);
    assert.equal(pipesTestRunnerOutput('npm test'), false);
    assert.equal(pipesTestRunnerOutput('npm test || echo failed'), false);
    assert.equal(pipesTestRunnerOutput('echo "pytest | x"'), false);
  });
});
