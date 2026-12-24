import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  defaultHeadersHelperRunner, formatMcpConnectivitySummary, MCP_SERVER_STATES,
} from '../src/mcp/manager-mcp-server-config';

describe('manager-mcp-server-config', () => {
  it('defaultHeadersHelperRunner resolves stdout and rejects on failure', async () => {
    const out = await defaultHeadersHelperRunner('echo \'{"a":"b"}\'', { ...process.env });
    assert.equal(out.trim(), '{"a":"b"}');
    await assert.rejects(defaultHeadersHelperRunner('exit 3', { ...process.env }));
  });

  it('formatMcpConnectivitySummary', () => {
    assert.ok(MCP_SERVER_STATES.includes('needs-auth'));
    assert.deepEqual(formatMcpConnectivitySummary({ failed: [], needsAuth: [] } as never), []);
    assert.deepEqual(formatMcpConnectivitySummary({ failed: ['a'], needsAuth: ['b'] } as never), [
      { key: 'mcp-failed', severity: 'error', message: '1 MCP server failed · /mcp' },
      { key: 'mcp-needs-auth', severity: 'warning', message: '1 MCP server needs auth · /mcp' },
    ]);
    const many = formatMcpConnectivitySummary({ failed: ['a', 'b'], needsAuth: ['c', 'd'] } as never);
    assert.equal(many[0]!.message, '2 MCP servers failed · /mcp');
    assert.equal(many[1]!.message, '2 MCP servers need auth · /mcp');
  });
});
