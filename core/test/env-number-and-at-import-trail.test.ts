import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { parseEnvNumber } from '../src/utils/env-number';
import { getMcpConnectTimeout, getMaxMcpOutputTokens, getMcpToolHeartbeatIntervalMs } from '../src/mcp/client-mcp-elicitation-request';
import { MemoryManager } from '../src/memory';

describe('numeric environment settings', () => {
  const saved = { MCP_TIMEOUT: process.env.MCP_TIMEOUT, MAX_MCP_OUTPUT_TOKENS: process.env.MAX_MCP_OUTPUT_TOKENS, MCP_TOOL_HEARTBEAT_INTERVAL_MS: process.env.MCP_TOOL_HEARTBEAT_INTERVAL_MS };
  afterEach(() => { for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; } });

  it('ignores a value with a unit it does not understand (60s is not 60 ms)', () => {
    delete process.env.MCP_TIMEOUT;
    const fallback = getMcpConnectTimeout();
    process.env.MCP_TIMEOUT = '60s';
    assert.equal(getMcpConnectTimeout(), fallback);
    process.env.MCP_TIMEOUT = '45000';
    assert.equal(getMcpConnectTimeout(), 45000);
  });
  it('reads 64k output tokens as 64000', () => {
    process.env.MAX_MCP_OUTPUT_TOKENS = '64k';
    assert.equal(getMaxMcpOutputTokens(), 64000);
  });
  it('does not accept k for millisecond settings', () => {
    delete process.env.MCP_TOOL_HEARTBEAT_INTERVAL_MS;
    const fallback = getMcpToolHeartbeatIntervalMs();
    process.env.MCP_TOOL_HEARTBEAT_INTERVAL_MS = '5k';
    assert.equal(getMcpToolHeartbeatIntervalMs(), fallback);
  });
  it('parseEnvNumber: digits only, optional k, positive', () => {
    assert.equal(parseEnvNumber(' 12 '), 12);
    assert.equal(parseEnvNumber('2K', { allowK: true }), 2000);
    for (const bad of [undefined, '', '0', '1.5', '10ms', '-3', 'k', '9'.repeat(20)]) assert.equal(parseEnvNumber(bad, { allowK: true }), undefined, String(bad));
  });
});

describe('@import followed by sentence punctuation', () => {
  const dirs: string[] = [];
  afterEach(() => { for (const d of dirs.splice(0)) fs.rmSync(d, { recursive: true, force: true }); });
  const project = () => { const d = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'at-trail-'))); dirs.push(d); return d; };

  it('imports @b.md. and keeps the period', () => {
    const d = project();
    fs.writeFileSync(path.join(d, 'b.md'), 'IMPORTED-B');
    const mm = new MemoryManager(d);
    const out = mm.resolveAtImports('Read @b.md. Then continue.', path.join(d, 'CLAUDE.md'));
    assert.match(out, /IMPORTED-B\./);
  });
  it('imports (see @c.md) inside parentheses', () => {
    const d = project();
    fs.writeFileSync(path.join(d, 'c.md'), 'IMPORTED-C');
    const out = new MemoryManager(d).resolveAtImports('Rules (see @c.md).', path.join(d, 'CLAUDE.md'));
    assert.match(out, /IMPORTED-C\)\./);
  });
  it('keeps the period when a file with that exact name exists', () => {
    const d = project();
    fs.writeFileSync(path.join(d, 'odd.'), 'DOTTED');
    fs.writeFileSync(path.join(d, 'odd'), 'PLAIN');
    const out = new MemoryManager(d).resolveAtImports('Use @odd.', path.join(d, 'CLAUDE.md'));
    assert.match(out, /odd\.\]/);
    assert.doesNotMatch(out, /PLAIN/);
  });
  it('leaves an unresolved token untouched', () => {
    const d = project();
    assert.equal(new MemoryManager(d).resolveAtImports('Ping @nobody.', path.join(d, 'CLAUDE.md')), 'Ping @nobody.');
  });
});
