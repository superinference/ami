import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  shouldUseSandbox,
  buildSandboxExemptPatterns,
  wrapWithSandbox,
  wrapWithUnshare,
  getSandboxStatus,
  resetSandboxCache,
  validateSandboxEnabled,
  buildNetworkAllowlist,
  getDefaultMemoryMB,
} from '../src/tools/bash-sandbox';
import { _ulimitHooks } from '../src/tools/bash-sandbox-build-network-allowlist';
import { bashTool, _bashHooks } from '../src/tools/bash';
import type { ToolContext } from '../src/types';

describe('shouldUseSandbox', () => {
  it('triggers on curl', () => {
    assert.equal(shouldUseSandbox('curl https://example.com'), true);
  });

  it('triggers on wget', () => {
    assert.equal(shouldUseSandbox('wget https://example.com/file'), true);
  });

  it('triggers on python execution', () => {
    assert.equal(shouldUseSandbox('python -c "print(1)"'), true);
    assert.equal(shouldUseSandbox('python3 script.py'), true);
  });

  it('triggers on node -e', () => {
    assert.equal(shouldUseSandbox('node -e "console.log(1)"'), true);
  });

  it('triggers on perl -e', () => {
    assert.equal(shouldUseSandbox('perl -e "print 1"'), true);
  });

  it('triggers on ruby -e', () => {
    assert.equal(shouldUseSandbox('ruby -e "puts 1"'), true);
  });

  it('triggers on eval', () => {
    assert.equal(shouldUseSandbox('eval "$(curl example.com)"'), true);
  });

  it('triggers on sh -c', () => {
    assert.equal(shouldUseSandbox('sh -c "echo hello"'), true);
  });

  it('triggers on bash -c', () => {
    assert.equal(shouldUseSandbox('bash -c "echo hello"'), true);
  });

  it('exempts git commands', () => {
    assert.equal(shouldUseSandbox('git status'), false);
    assert.equal(shouldUseSandbox('git push origin main'), false);
  });

  it('exempts npm/npx/yarn/pnpm', () => {
    assert.equal(shouldUseSandbox('npm test'), false);
    assert.equal(shouldUseSandbox('npx tsx --test'), false);
    assert.equal(shouldUseSandbox('yarn build'), false);
    assert.equal(shouldUseSandbox('pnpm install'), false);
  });

  it('exempts make/cargo/go', () => {
    assert.equal(shouldUseSandbox('make all'), false);
    assert.equal(shouldUseSandbox('cargo build'), false);
    assert.equal(shouldUseSandbox('go test ./...'), false);
  });

  it('returns false for safe commands', () => {
    assert.equal(shouldUseSandbox('ls -la'), false);
    assert.equal(shouldUseSandbox('cat file.txt'), false);
    assert.equal(shouldUseSandbox('echo hello'), false);
    assert.equal(shouldUseSandbox('grep pattern file'), false);
  });

  it('ignores trigger patterns inside quotes', () => {
    assert.equal(shouldUseSandbox('echo "curl is a tool"'), false);
  });

  it('does not sandbox project test runners, including ones hidden in bash -c', () => {
    assert.equal(shouldUseSandbox('python -m unittest discover'), false);
    assert.equal(shouldUseSandbox('python tests/runtests.py'), false);
    assert.equal(shouldUseSandbox('python manage.py test app'), false);
    assert.equal(shouldUseSandbox('bash -c "pytest tests/test_client.py -q"'), false);
    assert.equal(shouldUseSandbox('python -c "print(1)"'), true);
    assert.equal(shouldUseSandbox('bash -c "echo hello"'), true);
  });
});

// ---------------------------------------------------------------------------
// M11: configurable excludedCommands — operators/policy can control which
// command prefixes bypass the sandbox. Defaults are unchanged when no config
// is given.
// ---------------------------------------------------------------------------

describe('shouldUseSandbox — configurable excludedCommands (M11)', () => {
  it('keeps default exemptions unchanged when no config is given', () => {
    // Defaults still exempt git/npm/go; still sandbox curl/python -c.
    assert.equal(shouldUseSandbox('git status'), false);
    assert.equal(shouldUseSandbox('curl https://example.com'), true);
    // Empty options object = no behavior change.
    assert.equal(shouldUseSandbox('git status', {}), false);
    assert.equal(shouldUseSandbox('curl https://example.com', {}), true);
    // An empty excludedCommands list = no behavior change either.
    assert.equal(shouldUseSandbox('curl https://example.com', { excludedCommands: [] }), true);
  });

  it('additive excludedCommands exempts a command that defaults would sandbox', () => {
    // `curl` triggers the sandbox by default...
    assert.equal(shouldUseSandbox('curl https://example.com'), true);
    // ...but an operator can additively exempt it.
    assert.equal(
      shouldUseSandbox('curl https://example.com', { excludedCommands: ['curl'] }),
      false,
    );
    // Defaults still apply alongside the custom entry.
    assert.equal(shouldUseSandbox('git status', { excludedCommands: ['curl'] }), false);
  });

  it('additive excludedCommands supports multi-word prefixes', () => {
    // A non-default trigger wrapped so the inner command is a sandbox trigger.
    assert.equal(shouldUseSandbox('python -c "print(1)"'), true);
    assert.equal(
      shouldUseSandbox('python -c "print(1)"', { excludedCommands: ['python -c'] }),
      false,
    );
  });

  it('overrideDefaults replaces the hardcoded exemptions entirely', () => {
    // With override + empty list, nothing is exempt — previously-exempt build
    // commands that also match a trigger are now sandboxed, and the defaults no
    // longer apply. `git` alone is not a trigger, so still false; but a command
    // that was ONLY exempt via defaults + is a trigger now gets sandboxed.
    // `pip install` matches no trigger, so stays false; use a trigger-matching
    // case: `npx tsx` is exempt by default and not a trigger (false both ways),
    // so assert on the override semantics via a custom allowlist instead.
    assert.equal(
      shouldUseSandbox('curl https://example.com', { excludedCommands: ['git'], overrideDefaults: true }),
      true,
    );
    // With override, the default `git` exemption is gone but our custom `git`
    // entry restores it.
    assert.equal(
      shouldUseSandbox('git status', { excludedCommands: ['git'], overrideDefaults: true }),
      false,
    );
  });

  it('overrideDefaults with empty list disables all exemptions', () => {
    // A command that the DEFAULT exemptions would let bypass AND that is a
    // sandbox trigger: `python3 -m pytest` is exempt by default, but pytest is
    // not a trigger. Use `bash -c "pytest ..."` which defaults exempt but is a
    // trigger via `bash -c`.
    assert.equal(shouldUseSandbox('bash -c "pytest tests/ -q"'), false);
    assert.equal(
      shouldUseSandbox('bash -c "pytest tests/ -q"', { excludedCommands: [], overrideDefaults: true }),
      true,
    );
  });

  it('ignores empty/whitespace-only custom entries', () => {
    assert.equal(
      shouldUseSandbox('curl https://example.com', { excludedCommands: ['', '   '] }),
      true,
    );
  });

  it('treats custom entries as literal (regex metacharacters escaped)', () => {
    // A '.' in an entry must match literally, not as "any char".
    assert.equal(
      shouldUseSandbox('curl https://example.com', { excludedCommands: ['c.rl'] }),
      true,
      'c.rl must not match curl — metacharacters are escaped',
    );
  });
});

describe('buildSandboxExemptPatterns (M11)', () => {
  it('returns the hardcoded defaults when no options supplied', () => {
    const patterns = buildSandboxExemptPatterns();
    assert.ok(patterns.some(p => p.test('git status')));
    assert.ok(patterns.some(p => p.test('npm test')));
  });

  it('keeps the hardcoded defaults regardless of custom excludedCommands', () => {
    // User excludedCommands are now matched as structured rules (NOT folded into
    // the hardcoded default regex set), so this returns only the defaults.
    const patterns = buildSandboxExemptPatterns({ excludedCommands: ['docker'] });
    assert.ok(patterns.some(p => p.test('git status')), 'defaults retained');
  });

  it('drops the hardcoded defaults when overrideDefaults is true', () => {
    const patterns = buildSandboxExemptPatterns({ excludedCommands: ['docker'], overrideDefaults: true });
    assert.equal(patterns.length, 0, 'only structured user rules apply under override');
  });
});

describe('wrapWithSandbox', () => {
  it('wraps command with ulimits on non-linux', () => {
    const original = process.platform;
    if (original !== 'linux') {
      const wrapped = wrapWithSandbox('curl https://example.com', '/tmp');
      assert.ok(wrapped.includes('ulimit'));
      assert.ok(wrapped.includes('curl'));
    }
  });

  it('includes resource limits', () => {
    const wrapped = wrapWithSandbox('echo test', '/tmp', {
      maxMemoryMB: 256,
      maxProcesses: 32,
    });
    assert.ok(wrapped.includes('ulimit'));
    assert.ok(wrapped.includes('echo test'));
  });

  it('wraps with unshare on linux when available', () => {
    if (process.platform === 'linux') {
      resetSandboxCache();
      const wrapped = wrapWithSandbox('curl https://example.com', '/tmp');
      if (wrapped.includes('unshare')) {
        assert.ok(wrapped.includes('--net'));
        assert.ok(wrapped.includes('--mount'));
        assert.ok(wrapped.includes('--pid'));
      } else {
        assert.ok(wrapped.includes('ulimit'));
      }
    }
  });

  it('allows network when configured', () => {
    if (process.platform === 'linux') {
      resetSandboxCache();
      const wrapped = wrapWithSandbox('curl https://example.com', '/tmp', {
        allowNetwork: true,
      });
      if (wrapped.includes('unshare')) {
        assert.ok(!wrapped.includes('--net'));
      }
    }
  });
});

// Finding [10]: the unshare wrapper advertises readOnlyPaths/writablePaths
// isolation but never realizes it. Tested directly against wrapWithUnshare so
// the reproducer is deterministic regardless of whether unshare is available
// on the host running the test.
describe('sandbox filesystem isolation — advertised but unenforced', () => {
  const cfg = {
    allowNetwork: false,
    readOnlyPaths: ['/home', '/etc'],
    writablePaths: ['/tmp'],
    maxMemoryMB: 512,
    maxProcesses: 8192,
    timeout: 30000,
  };

  it('remounts readOnlyPaths read-only inside the mount namespace', () => {
    const wrapped = wrapWithUnshare(
      "python3 -c 'open(\"/home/user/.ssh/authorized_keys\",\"a\")'",
      '/tmp',
      cfg,
    );
    // RED: current wrapWithUnshare emits only namespace flags + ulimits + cd,
    // so no bind/remount directive is present and these assertions fail.
    assert.match(
      wrapped,
      /mount\s+-o\s+remount,ro|mount\s+--bind/,
      'sandbox must remount readOnlyPaths read-only inside the mount namespace',
    );
    assert.ok(
      /mount[^&|;]*\/home/.test(wrapped),
      'readOnlyPaths entries must be passed to a mount directive',
    );
    assert.ok(
      /mount[^&|;]*\/etc/.test(wrapped),
      'every readOnlyPaths entry must be remounted',
    );
    // the actual command must still run after the remounts
    assert.ok(wrapped.includes('unshare'));
    assert.ok(wrapped.includes('authorized_keys'));
  });
});

describe('getSandboxStatus', () => {
  it('returns available status', () => {
    resetSandboxCache();
    const status = getSandboxStatus();
    assert.ok(typeof status.available === 'boolean');
    assert.ok(typeof status.method === 'string');
    assert.ok(['unshare', 'ulimits'].includes(status.method));
  });
});

describe('bash tool sandbox integration', () => {
  it('sandbox does not alter safe commands', async () => {
    const { bashTool } = await import('../src/tools/bash');
    const result = await bashTool.execute(
      { command: 'echo hello' },
      { cwd: '/tmp', abortSignal: new AbortController().signal },
    );
    assert.ok(!result.isError);
    assert.ok(result.output.includes('hello'));
  });

  it('dangerouslyDisableSandbox is accepted without error', async () => {
    const { bashTool } = await import('../src/tools/bash');
    const result = await bashTool.execute(
      { command: 'echo safe', dangerouslyDisableSandbox: true },
      { cwd: '/tmp', abortSignal: new AbortController().signal },
    );
    assert.ok(!result.isError);
    assert.ok(result.output.includes('safe'));
  });
});

describe('resetSandboxCache', () => {
  it('clears the unshare detection cache', () => {
    resetSandboxCache();
    const s1 = getSandboxStatus();
    resetSandboxCache();
    const s2 = getSandboxStatus();
    assert.equal(s1.method, s2.method);
  });
});

describe('sandbox maxProcesses — fork exhaustion regression', () => {
  it('BUG: ulimit -u 64 kills fork on any machine with >64 threads', () => {
    // ROOT CAUSE: The sandbox set maxProcesses:64, which translates to
    // `ulimit -u 64`. ulimit -u is a PER-USER limit counting ALL threads
    // across the entire UID — Chrome, Slack, Claude sessions, everything.
    // A typical desktop has 2000+ threads. Setting ulimit -u 64 causes
    // every fork() inside the sandbox to fail with EAGAIN (exit 254):
    //
    //   bash: fork: retry: Resource temporarily unavailable
    //   bash: fork: Resource temporarily unavailable
    //   [exit code: 254]
    //
    // FIX: Raised maxProcesses to 8192.

    resetSandboxCache();
    const wrapped = wrapWithSandbox('python3 test.py', '/home/user');

    const match = wrapped.match(/ulimit -u (\d+)/);
    assert.ok(match, 'sandbox must set ulimit -u');
    const nproc = parseInt(match[1], 10);

    assert.ok(nproc > 64,
      `ulimit -u ${nproc} is too low — causes fork exhaustion when user has >64 threads`);
    assert.ok(nproc >= 4096,
      `ulimit -u ${nproc} must be >= 4096 to handle typical desktop thread counts (2000+)`);
  });

  it('default maxProcesses allows sandboxed commands to fork on busy systems', () => {
    resetSandboxCache();
    // Commands that trigger the sandbox (python, curl, bash -c)
    // must be able to fork even when the user has thousands of threads
    for (const cmd of ['python3 test.py', 'curl https://example.com', 'bash -c "echo hi"']) {
      const wrapped = wrapWithSandbox(cmd, '/tmp');
      const match = wrapped.match(/ulimit -u (\d+)/);
      assert.ok(match, `sandbox for "${cmd}" must set ulimit -u`);
      const nproc = parseInt(match[1], 10);
      assert.ok(nproc >= 4096,
        `"${cmd}": ulimit -u ${nproc} too low — needs >= 4096`);
    }
  });

  it('custom maxProcesses sets the headroom above the running tasks', () => {
    resetSandboxCache();
    const saved = _ulimitHooks.liveTaskCount;
    _ulimitHooks.liveTaskCount = () => 3000;
    try {
      const wrapped = wrapWithSandbox('python3 test.py', '/tmp', { maxProcesses: 16384 });
      const match = wrapped.match(/ulimit -u (\d+)/);
      assert.ok(match);
      assert.equal(parseInt(match[1], 10), 3000 + 16384);
    } finally {
      _ulimitHooks.liveTaskCount = saved;
    }
  });
});

// ---------------------------------------------------------------------------
// validateSandboxEnabled — fail-closed when deps missing
// ---------------------------------------------------------------------------

describe('validateSandboxEnabled', () => {
  it('returns a SandboxValidation object', () => {
    const result = validateSandboxEnabled();
    assert.equal(typeof result.valid, 'boolean');
    if (result.valid) {
      assert.equal(result.method, 'unshare');
      assert.equal(result.error, undefined);
    } else {
      assert.equal(typeof result.error, 'string');
      assert.ok(result.error!.length > 0);
    }
  });

  it('on Linux with unshare, reports valid', () => {
    if (process.platform !== 'linux') return;
    resetSandboxCache();
    const result = validateSandboxEnabled();
    // On Linux CI with unshare available, this should be valid
    if (result.valid) {
      assert.equal(result.method, 'unshare');
    }
  });

  it('error message mentions Linux when not on Linux', () => {
    if (process.platform === 'linux') return;
    const result = validateSandboxEnabled();
    assert.equal(result.valid, false);
    assert.ok(result.error!.includes('Linux'));
    assert.ok(result.error!.includes(process.platform));
  });

  it('error message mentions unshare when unavailable', () => {
    if (process.platform !== 'linux') return;
    resetSandboxCache();
    const result = validateSandboxEnabled();
    if (!result.valid) {
      assert.ok(result.error!.includes('unshare'));
    }
  });
});

// ---------------------------------------------------------------------------
// buildNetworkAllowlist — trailing dot FQDN normalization (Gap #38)
// ---------------------------------------------------------------------------

describe('buildNetworkAllowlist — trailing dot normalization (Gap #38)', () => {
  it('returns empty string for empty domains', () => {
    assert.equal(buildNetworkAllowlist([]), '');
  });

  it('strips trailing dot from domain', () => {
    const rules = buildNetworkAllowlist(['example.com.']);
    assert.ok(rules.includes("'example.com'"), `Expected 'example.com' in rules but got: ${rules}`);
    assert.ok(!rules.includes("'example.com.'"));
  });

  it('handles domain without trailing dot', () => {
    const rules = buildNetworkAllowlist(['example.com']);
    assert.ok(rules.includes("'example.com'"));
  });

  it('handles multiple domains with mixed trailing dots', () => {
    const rules = buildNetworkAllowlist(['a.com.', 'b.org', 'c.net.']);
    assert.ok(rules.includes("'a.com'"));
    assert.ok(rules.includes("'b.org'"));
    assert.ok(rules.includes("'c.net'"));
  });

  it('includes loopback and DNS rules', () => {
    const rules = buildNetworkAllowlist(['example.com']);
    assert.ok(rules.includes('-o lo'));
    assert.ok(rules.includes('--dport 53'));
    assert.ok(rules.includes('DROP'));
  });
});

describe('AMI_TOOL_MEMORY_LIMIT_MB env var', () => {
  it('sets no memory cap when the env var is not set', () => {
    const orig = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    try {
      assert.equal(getDefaultMemoryMB(), 0);
    } finally {
      if (orig !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = orig;
    }
  });

  it('reads custom limit from env var', () => {
    const orig = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    process.env.AMI_TOOL_MEMORY_LIMIT_MB = '1024';
    try {
      assert.equal(getDefaultMemoryMB(), 1024);
    } finally {
      if (orig !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = orig;
      else delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    }
  });

  it('accepts boundary value 64MB', () => {
    const orig = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    process.env.AMI_TOOL_MEMORY_LIMIT_MB = '64';
    try {
      assert.equal(getDefaultMemoryMB(), 64);
    } finally {
      if (orig !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = orig;
      else delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    }
  });

  it('accepts boundary value 65536MB', () => {
    const orig = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    process.env.AMI_TOOL_MEMORY_LIMIT_MB = '65536';
    try {
      assert.equal(getDefaultMemoryMB(), 65536);
    } finally {
      if (orig !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = orig;
      else delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    }
  });

  it('rejects too-low value (falls back to no cap)', () => {
    const orig = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    process.env.AMI_TOOL_MEMORY_LIMIT_MB = '32';
    try {
      assert.equal(getDefaultMemoryMB(), 0);
    } finally {
      if (orig !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = orig;
      else delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    }
  });

  it('rejects too-high value (falls back to no cap)', () => {
    const orig = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    process.env.AMI_TOOL_MEMORY_LIMIT_MB = '100000';
    try {
      assert.equal(getDefaultMemoryMB(), 0);
    } finally {
      if (orig !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = orig;
      else delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    }
  });

  it('rejects non-numeric value (falls back to no cap)', () => {
    const orig = process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    process.env.AMI_TOOL_MEMORY_LIMIT_MB = 'abc';
    try {
      assert.equal(getDefaultMemoryMB(), 0);
    } finally {
      if (orig !== undefined) process.env.AMI_TOOL_MEMORY_LIMIT_MB = orig;
      else delete process.env.AMI_TOOL_MEMORY_LIMIT_MB;
    }
  });

  it('custom limit applies in ulimit output', () => {
    const wrapped = wrapWithSandbox('echo test', '/tmp', { maxMemoryMB: 2048 });
    const memKB = 2048 * 1024;
    assert.ok(wrapped.includes(`ulimit -v ${memKB}`), `expected ulimit -v ${memKB} in: ${wrapped}`);
  });
});

// ---------------------------------------------------------------------------
// M11 — context.sandboxExcludedCommands is threaded from ToolContext through
// bashTool.execute into shouldUseSandbox (bash.ts, non-container host path).
//
// This proves the WIRING, not just shouldUseSandbox's own option handling
// (covered above). We drive the real bashTool.execute and intercept the exact
// command string handed to the shell via `_bashHooks.execCommand` (the same
// capture seam docker-sandbox.test.ts uses). A sandbox-trigger command
// (`curl ...`) is normally WRAPPED; listing its prefix in
// `sandboxExcludedCommands` must make it run UNWRAPPED — which can only happen
// if the context field actually reaches shouldUseSandbox.
//
// Discriminating: if bash.ts dropped the field (passed `undefined`), the
// excluded run would still be wrapped and the "unwrapped" assertion fails.
// ---------------------------------------------------------------------------
describe('bashTool.execute — sandboxExcludedCommands threading (M11)', () => {
  const TRIGGER = 'curl https://example.com';

  function baseCtx(overrides: Partial<ToolContext> = {}): ToolContext {
    // No `sandbox` → the non-container host path runs shouldUseSandbox.
    return {
      cwd: process.cwd(),
      abortSignal: new AbortController().signal,
      ...overrides,
    } as ToolContext;
  }

  async function captureExecuted(ctx: ToolContext): Promise<string> {
    let captured = '';
    const spy = mock.method(_bashHooks, 'execCommand', async (cmd: string) => {
      captured = cmd;
      return { stdout: '', stderr: '', exitCode: 0 };
    });
    try {
      const result = await bashTool.execute({ command: TRIGGER }, ctx);
      assert.equal(result.isError, false, `execute should succeed: ${JSON.stringify(result)}`);
      assert.equal(spy.mock.callCount(), 1, 'execCommand should run exactly once');
      return captured;
    } finally {
      mock.restoreAll();
    }
  }

  afterEach(() => mock.restoreAll());

  it('sanity: the trigger command is sandboxed by default', () => {
    // Guards the premise — if curl ever stops triggering the sandbox the
    // discriminating assertions below would pass vacuously.
    assert.equal(shouldUseSandbox(TRIGGER), true);
    assert.equal(shouldUseSandbox(TRIGGER, { excludedCommands: ['curl'] }), false);
  });

  it('WRAPS the command when no exclusion is configured', async () => {
    const executed = await captureExecuted(baseCtx());
    assert.notEqual(executed, TRIGGER, 'a sandbox trigger must not run raw');
    assert.match(
      executed,
      /unshare|ulimit/,
      `expected a sandbox wrapper (unshare/ulimit), got: ${executed}`,
    );
  });

  it('runs UNWRAPPED when the command prefix is in context.sandboxExcludedCommands', async () => {
    const executed = await captureExecuted(baseCtx({ sandboxExcludedCommands: ['curl'] }));
    // Can only be unwrapped if context.sandboxExcludedCommands reached
    // shouldUseSandbox — i.e. the bash.ts threading is honored.
    assert.equal(
      executed,
      TRIGGER,
      `exclusion must bypass the sandbox and run the raw command, got: ${executed}`,
    );
  });

  it('an unrelated exclusion still wraps the trigger (field is honored, not ignored)', async () => {
    // Proves the field is genuinely consulted: excluding `docker` (not `curl`)
    // leaves curl sandboxed, so a non-empty field does not blanket-disable.
    const executed = await captureExecuted(baseCtx({ sandboxExcludedCommands: ['docker'] }));
    assert.notEqual(executed, TRIGGER);
    assert.match(executed, /unshare|ulimit/, executed);
  });
});
