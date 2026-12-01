import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { readMcpServerMap } from '../src/mcp/manager-mcp-read-server-map';
import { buildMcpConfigDiagnostics } from '../src/mcp/manager-mcp-build-config-diagnostics';
import { expandMcpServerConfigEnv } from '../src/mcp/manager-mcp-expand-config-env';
import { planMcpConfigReload } from '../src/mcp/manager-mcp-reload-config-diff';
import { deriveMcpToolAnnotationHints } from '../src/mcp/manager-mcp-tool-annotation-hints';
import { hashMcpServerEntry } from '../src/mcp/manager-find-mcp-config-scopes';

describe('readMcpServerMap', () => {
  it('returns null for a missing file without recording an error', () => {
    const errors: string[] = [];
    const out = readMcpServerMap(path.join(os.tmpdir(), 'missing-mcp-' + Date.now()), {
      clearFileError: () => {},
      recordFatalError: () => { errors.push('fatal'); },
      log: () => {},
    });
    assert.equal(out, null);
    assert.equal(errors.length, 0);
  });

  it('surfaces malformed JSON as a fatal diagnostic', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mcp-read-'));
    const configPath = path.join(dir, '.mcp.json');
    fs.writeFileSync(configPath, '{ broken');
  const recorded: string[] = [];
    const out = readMcpServerMap(configPath, {
      clearFileError: () => {},
      recordFatalError: (d) => recorded.push(d.path),
      log: () => {},
    });
    assert.equal(out, null);
    assert.deepEqual(recorded, [configPath]);
    fs.rmSync(dir, { recursive: true, force: true });
  });
});

describe('buildMcpConfigDiagnostics', () => {
  it('orders fatal before warning and sorts by server name', () => {
    const list = buildMcpConfigDiagnostics({
      fileErrors: [],
      validationErrors: [['zebra', 'bad shape'], ['alpha', 'bad url']],
      validationSources: new Map(),
      serverSources: new Map([['alpha', '/a.json']]),
      configWarnings: [['beta', ['unset ${MISSING}']]],
      suppressedDuplicates: [],
    });
    assert.equal(list[0].serverName, 'alpha');
    assert.equal(list[0].severity, 'fatal');
    assert.equal(list[1].serverName, 'zebra');
    assert.equal(list[2].serverName, 'beta');
    assert.equal(list[2].severity, 'warning');
  });
});

describe('expandMcpServerConfigEnv', () => {
  it('collects missing env vars and expands command', () => {
    const prev = process.env.MCP_WAVE_TEST_VAR;
    delete process.env.MCP_WAVE_TEST_VAR;
    const missing = new Set<string>();
    expandMcpServerConfigEnv(
      { command: 'echo ${MCP_WAVE_TEST_VAR}', url: 'https://example.invalid' },
      missing,
    );
    assert.ok(missing.has('MCP_WAVE_TEST_VAR'));
    if (prev !== undefined) process.env.MCP_WAVE_TEST_VAR = prev;
  });
});

describe('planMcpConfigReload', () => {
  it('classifies unchanged entries by config hash', () => {
    const entryA = { command: 'true' };
    const servers = { a: entryA, b: { url: 'https://x' } };
    const plan = planMcpConfigReload('/cfg.json', servers, {
      isLive: (n) => n === 'a',
      configHash: (n) => (n === 'a' ? hashMcpServerEntry(entryA) : undefined),
      namesFromSourcePath: () => ['a'],
    });
    assert.deepEqual(plan.unchanged, ['a']);
    assert.deepEqual(plan.added, ['b']);
    assert.deepEqual(plan.tearDownBeforeLoad, []);
  });
});

describe('deriveMcpToolAnnotationHints', () => {
  it('marks list_* tools read-only', () => {
    const hints = deriveMcpToolAnnotationHints('list_resources');
    assert.equal(hints.readOnlyHint, true);
  });
});