import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { sanitizeMcpToolSchema } from '../src/mcp/manager-mcp-server-validation';
import { validateMcpToolSchema } from '../src/mcp/manager-resolve-mcp-server-headers';

// Upstream changelog triage 2026-12-06: an MCP tool whose input schema starts with anyOf/oneOf/allOf was
// reduced to an empty schema (every parameter lost). Red-green: without the change `anyOf` is dropped.
describe('MCP tool schemas with a composition-only root', () => {
  for (const key of ['anyOf', 'oneOf', 'allOf']) {
    it(`keeps ${key} and adds type: object`, () => {
      const schema = { [key]: [{ type: 'object', properties: { a: { type: 'string' } } }, { type: 'object', properties: { b: { type: 'number' } } }] };
      assert.equal(validateMcpToolSchema(schema).valid, true);
      const out = sanitizeMcpToolSchema(schema) as Record<string, unknown>;
      assert.equal(out.type, 'object');
      assert.deepEqual(out[key], schema[key]);
    });
  }
  it('still rejects a non-object root and a typeless schema with no composition', () => {
    assert.equal(validateMcpToolSchema({ type: 'string' }).valid, false);
    assert.equal(validateMcpToolSchema({ properties: {} }).valid, false);
    assert.equal(validateMcpToolSchema({ anyOf: 'nope' }).valid, false);
    assert.deepEqual(sanitizeMcpToolSchema({ type: 'string' }), { type: 'object', properties: {} });
  });
});
