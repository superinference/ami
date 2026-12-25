// The advisor tool with no injected stream impl uses the real streaming client.
// A local OpenAI-compatible SSE server (port 0) stands in for the reviewer API.
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'node:http';
import { advisorTool, ADVISOR_MODEL_ENV } from '../src/tools/advisor';
import type { ToolContext, ProviderConfig } from '../src/types';

describe('advisor tool: default streaming client', () => {
  let server: http.Server;
  let port = 0;
  let lastBody: Record<string, unknown> | null = null;
  const savedModel = process.env[ADVISOR_MODEL_ENV];

  before(async () => {
    delete process.env[ADVISOR_MODEL_ENV];
    server = http.createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      try { lastBody = JSON.parse(Buffer.concat(chunks).toString('utf-8')); } catch { lastBody = null; }
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' });
      const lines = [
        'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant"},"index":0}]}',
        'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"delta":{"content":"Check the null case first."},"index":0}]}',
        'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}',
        'data: [DONE]',
      ];
      for (const line of lines) res.write(line + '\n\n');
      res.end();
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
    port = (server.address() as { port: number }).port;
  });

  after(() => {
    server.close();
    if (savedModel === undefined) delete process.env[ADVISOR_MODEL_ENV];
    else process.env[ADVISOR_MODEL_ENV] = savedModel;
  });

  it('streams the review from the configured endpoint', async () => {
    const context = {
      cwd: process.cwd(),
      abortSignal: new AbortController().signal,
      _providerConfig: { baseUrl: `http://127.0.0.1:${port}/v1`, apiKey: 'test-key', model: 'local-test-model' } as ProviderConfig,
      _parentMessages: [{ role: 'user', content: 'Fix the failing test in foo.ts' }],
    } as ToolContext;
    const result = await advisorTool.execute({}, context);
    assert.equal(result.isError, undefined);
    assert.equal(result.output, 'Check the null case first.');
    assert.equal(lastBody?.model, 'local-test-model');
    assert.equal((result.metadata as { advisorModel: string }).advisorModel, 'local-test-model');
  });
});
