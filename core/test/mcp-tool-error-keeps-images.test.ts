import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { createMcpTool } from '../src/tools/mcp-tool';
import { parseFileImagesOutput } from '../src/tools/file-read';
import type { ToolContext } from '../src/types';

class Manager extends EventEmitter {
  constructor(public callTool: (name: string, input: unknown) => Promise<unknown>) { super(); }
}
const ctx = (m: Manager) => ({ cwd: process.cwd(), abortSignal: new AbortController().signal, filesRead: new Set(), _mcpManager: m } as unknown as ToolContext);

describe('MCP tool: a failed result that carries images', () => {
  it('keeps the image and still reports the failure', async () => {
    const m = new Manager(async () => ({ isError: true, content: [{ type: 'text', text: 'bad selector' }, { type: 'image', data: 'aGk=', mimeType: 'image/png' }] }));
    const res = await createMcpTool('srv', 'shot', 'desc', {}).execute({}, ctx(m));
    assert.equal(res.isError, true);
    const parsed = parseFileImagesOutput(res.output);
    assert.ok(parsed, 'the output carries the image envelope');
    assert.equal(parsed!.kind, 'mcp');
    assert.match(parsed!.text, /bad selector/);
    assert.equal(parsed!.images.length, 1);
  });
  it('a failed text-only result is unchanged', async () => {
    const m = new Manager(async () => ({ isError: true, content: [{ type: 'text', text: 'nope' }] }));
    const res = await createMcpTool('srv', 'shot', 'desc', {}).execute({}, ctx(m));
    assert.equal(res.isError, true);
    assert.equal(parseFileImagesOutput(res.output), null);
    assert.match(res.output, /nope/);
  });
});
