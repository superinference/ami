// The host sandbox's limits let ordinary commands run. Found in recorded demos on an Ubuntu host (unprivileged user
// namespaces blocked, so the ulimits backend): `node -e "…"` died with "Fatal process out of memory: Failed to reserve
// virtual memory for CodeRange" under `ulimit -v 524288`, because V8 and Go reserve far more address space than they
// use; and every fork failed ("fork: retry: Resource temporarily unavailable", 110 s of retries) once the user ran more
// than 8192 threads in total, because `ulimit -u` counts all of the user's processes and threads, not the command's.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { bashTool } from '../src/tools/bash';
import { buildUlimits, _ulimitHooks } from '../src/tools/bash-sandbox-build-network-allowlist';
import { getDefaultMemoryMB } from '../src/tools/bash-sandbox-sandbox-config';
import type { SandboxConfig } from '../src/tools/bash-sandbox-sandbox-config';

const cfg = (over: Partial<SandboxConfig> = {}): SandboxConfig =>
  ({ allowNetwork: false, readOnlyPaths: [], writablePaths: [], maxMemoryMB: 0, maxProcesses: 8192, timeout: 30000, ...over });

describe('host sandbox limits', () => {
  it('caps processes above the tasks already running, so a busy machine can still fork', () => {
    const saved = _ulimitHooks.liveTaskCount;
    _ulimitHooks.liveTaskCount = () => 12_000;
    try {
      assert.match(buildUlimits(cfg()), /ulimit -u 20192 /);
      assert.match(buildUlimits(cfg({ maxProcesses: 100 })), /ulimit -u 12100 /);
    } finally {
      _ulimitHooks.liveTaskCount = saved;
    }
  });

  it('reads the live task count on Linux', { skip: process.platform !== 'linux' }, () => {
    assert.ok(_ulimitHooks.liveTaskCount() > 1);
  });

  it('sets no virtual-memory cap unless one is configured', () => {
    const saved = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    try {
      assert.equal(getDefaultMemoryMB(), 0);
      assert.doesNotMatch(buildUlimits(cfg({ maxMemoryMB: getDefaultMemoryMB() })), /ulimit -v/);
      assert.match(buildUlimits(cfg({ maxMemoryMB: 2048 })), /ulimit -v 2097152 /);
    } finally {
      if (saved !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = saved;
    }
  });

  it('runs node -e and a forking pipeline through the bash tool', { skip: process.platform !== 'linux' }, async () => {
    const savedSandbox = process.env.AMI_SANDBOX;
    delete process.env.AMI_SANDBOX;
    const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'sbx-limits-'));
    try {
      for (const [command, expected] of [
        ['node -e "console.log(\'node ran\')"', 'node ran'],
        ['bash -c "seq 1 40 | xargs -n1 echo | wc -l"', '40'],
      ] as const) {
        const r = await bashTool.execute!({ command }, { cwd, abortSignal: new AbortController().signal } as never);
        assert.equal(r.isError, false, `${command}: ${r.output.slice(0, 200)}`);
        assert.match(r.output, new RegExp(expected));
      }
    } finally {
      if (savedSandbox !== undefined) process.env.AMI_SANDBOX = savedSandbox;
      fs.rmSync(cwd, { recursive: true, force: true });
    }
  });
});
