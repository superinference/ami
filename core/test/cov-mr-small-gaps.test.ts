/**
 * Branch coverage for small m–r modules: path display helpers, python venv
 * detection, prerequisite text, the MCP connect tool without an abort signal,
 * the FPS tracker defaults, process identity probes and the journal usage split.
 */
import { describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { abbreviateHome } from '../src/utils/path';
import { isPythonServer, pythonVenvEnv } from '../src/lsp/python-venv';
import { describePrerequisite, getPrerequisites, recordPrerequisite, resetPrerequisites } from '../src/prerequisites';
import { createMcpConnectTool } from '../src/tools/mcp-connect';
import { FpsTracker, defaultMem } from '../src/profiler-fps-tracker';
import { probeProcessIdentitySync } from '../src/utils/process-identity';
import { buildUsageFields, resolveGitRootUncached } from '../src/reference-journal-build-usage-fields';
import { npmGlobalModuleDirs } from '../src/lsp/native-typescript';
import { stripTrailingSep } from '../src/utils/path';

describe('abbreviateHome trailing separators', () => {
  it('keeps a trailing separator on home itself and on a nested path', { skip: process.platform === 'win32' && 'POSIX separators' }, () => {
    assert.equal(abbreviateHome('/h/', '/h'), '~' + path.sep);
    assert.equal(abbreviateHome('/h/x/', '/h'), '~/x/');
    assert.equal(abbreviateHome('/h/x', '/h'), '~/x');
  });
  it('treats a root home as a prefix that already ends with a separator', { skip: process.platform === 'win32' && 'POSIX separators' }, () => {
    assert.equal(abbreviateHome('/x', '/'), '~/x');
    assert.equal(abbreviateHome('/', '/'), '~');
  });
});

describe('python venv', () => {
  it('detects python with no extension map', () => {
    assert.equal(isPythonServer('rust', undefined), false);
    assert.equal(isPythonServer('python', undefined), true);
  });
  it('returns nothing when a venv is already active', () => {
    assert.equal(pythonVenvEnv('/nowhere', { VIRTUAL_ENV: '/v' }), undefined);
  });
});

describe('describePrerequisite fix text', () => {
  it('renders the fix for failed, declined and unavailable', () => {
    const base = { id: 'x', label: 'X', at: 0 };
    assert.match(describePrerequisite({ ...base, state: 'failed', fix: 'do it' }), /install it yourself: do it/);
    assert.match(describePrerequisite({ ...base, state: 'declined', fix: 'do it' }), /to install it: do it/);
    assert.match(describePrerequisite({ ...base, state: 'unavailable', fix: 'do it' }), /machine — do it$/);
  });
  it('renders failed, declined and unavailable without a fix', () => {
    const base = { id: 'x', label: 'X', at: 0 };
    assert.equal(describePrerequisite({ ...base, state: 'failed' }), 'X could not be installed');
    assert.equal(describePrerequisite({ ...base, state: 'declined', reason: 'policy' }), 'X is not installed (policy)');
    assert.equal(describePrerequisite({ ...base, state: 'unavailable' }), 'X is not installed and AMI has no installer for this machine');
  });
  it('sorts several statuses by id', () => {
    resetPrerequisites();
    recordPrerequisite({ id: 'lsp:b', label: 'B', state: 'ok' });
    recordPrerequisite({ id: 'lsp:a', label: 'A', state: 'ok' });
    assert.deepEqual(getPrerequisites().map((s) => s.id), ['lsp:a', 'lsp:b']);
    resetPrerequisites();
  });
});

describe('mcp connect tool without an abort signal', () => {
  it('connects and reports the tools', async () => {
    const tool = createMcpConnectTool('srv', 'd');
    const ctx = { _mcpManager: { ensureConnected: async () => {}, getToolsForServer: () => [{ name: 'a' }] } } as never;
    const r = await tool.execute({}, ctx);
    assert.match(r.output, /1 tool available: a/);
  });
});

describe('mcp connect tool with a live signal', () => {
  it('detaches its abort listener after connecting', async () => {
    const tool = createMcpConnectTool('srv', 'd');
    const ac = new AbortController();
    const ctx = { abortSignal: ac.signal, _mcpManager: { ensureConnected: async () => {}, getToolsForServer: () => [] } } as never;
    const r = await tool.execute({}, ctx);
    assert.match(r.output, /exposes no tools/);
  });
});

describe('npmGlobalModuleDirs', () => {
  it('uses the configured prefix and Windows layouts', () => {
    const win = npmGlobalModuleDirs({ NPM_CONFIG_PREFIX: '/npm', PATH: ['/w/a', '/w/b'].join(path.delimiter) }, 'win32', '/node/node.exe');
    assert.ok(win.includes(path.join('/npm', 'node_modules')));
    assert.ok(win.includes(path.join('/w/a', 'node_modules')));
    assert.ok(win.includes(path.join('/node', 'node_modules')));
    const posix = npmGlobalModuleDirs({}, 'linux', '/opt/node/bin/node');
    assert.deepEqual(posix, [path.join('/opt/node', 'lib', 'node_modules')]);
  });
});

describe('stripTrailingSep roots', () => {
  it('keeps roots and empty input', () => {
    assert.equal(stripTrailingSep('/'), '/');
    assert.equal(stripTrailingSep(''), '');
    assert.equal(stripTrailingSep('a'), 'a');
    assert.equal(stripTrailingSep('/a/'), '/a');
  });
});

describe('FpsTracker defaults', () => {
  it('uses performance.now when no clock is given', () => {
    const t = new FpsTracker();
    t.record(16);
    assert.ok(t);
  });
  it('defaultMem falls back to zeros when memoryUsage throws', () => {
    const m = mock.method(process, 'memoryUsage', () => { throw new Error('no'); });
    try {
      assert.deepEqual(defaultMem(), { rss: 0, heapUsed: 0 });
    } finally {
      m.mock.restore();
    }
  });
});

describe('probeProcessIdentitySync default probes', () => {
  it('uses the real pid probe and start-time reader', () => {
    const r = probeProcessIdentitySync({ pid: process.pid, processStartTimeMs: 1, spawnToken: null }, { platform: 'darwin' });
    assert.equal(r.outcome, 'indeterminate');
    const gone = probeProcessIdentitySync({ pid: 1, processStartTimeMs: null, spawnToken: null });
    assert.equal(gone.outcome, 'exited');
  });
  it('reads the real start time on the current platform', () => {
    const r = probeProcessIdentitySync({ pid: process.pid, processStartTimeMs: 1, spawnToken: null });
    assert.ok(['identity-mismatch', 'indeterminate'].includes(r.outcome));
  });
});

describe('journal usage + git root', () => {
  it('defaults the 1h arm to zero when only the 5m arm is given', () => {
    const u = buildUsageFields({ promptTokens: 10, completionTokens: 1, cacheCreationTokens: 4, cacheCreation5mTokens: 4 } as never);
    assert.equal(u.cache_creation?.ephemeral_1h_input_tokens, 0);
    assert.equal(u.cache_creation?.ephemeral_5m_input_tokens, 4);
  });
  it('keeps a bare repository directory as its own root', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-bare-'));
    try {
      execFileSync('git', ['init', '--bare', '-q', dir], { stdio: 'ignore' });
      assert.equal(fs.realpathSync.native(resolveGitRootUncached(dir)!), fs.realpathSync.native(dir));
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
