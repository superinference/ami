import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { MAX_MCP_TOOLS_PER_SERVER } from '../src/mcp/manager';

describe('MCP schema validation constants', () => {
  it('MAX_MCP_TOOLS_PER_SERVER is 200', () => {
    assert.equal(MAX_MCP_TOOLS_PER_SERVER, 200);
  });

  });

