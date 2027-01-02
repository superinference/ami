// A Hugging Face model must be told what its tool calls returned.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { resolveModel } from '../src/provider-resolve-model';

test('the tool call and its result are sent to Hugging Face', async () => {
  const seen: Array<{ url: string; body: string }> = [];
  const server = http.createServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      seen.push({ url: req.url ?? '', body });
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        id: 'c', object: 'chat.completion', created: 0, model: 'zeta/model',
        choices: [{ index: 0, message: { role: 'assistant', content: 'done' }, finish_reason: 'stop' }],
        usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 },
      }));
    });
  });
  await new Promise<void>((ok) => server.listen(0, '127.0.0.1', ok));
  const { port } = server.address() as { port: number };
  try {
    const model = resolveModel({ provider: 'huggingface', model: 'zeta/model', apiKey: 'k', baseUrl: `http://127.0.0.1:${port}/v1` } as never) as unknown as {
      doGenerate: (o: unknown) => Promise<unknown>;
    };
    await model.doGenerate({
      prompt: [
        { role: 'user', content: [{ type: 'text', text: 'list it' }] },
        { role: 'assistant', content: [{ type: 'tool-call', toolCallId: 't1', toolName: 'bash', input: { command: 'ls' } }] },
        { role: 'tool', content: [{ type: 'tool-result', toolCallId: 't1', toolName: 'bash', output: { type: 'text', value: 'zz-listing' } }] },
      ],
    });
  } finally {
    server.close();
  }
  assert.equal(seen[0]?.url, '/v1/chat/completions');
  const messages = (JSON.parse(seen[0]!.body) as { messages: Array<{ role: string; content?: string; tool_calls?: unknown[] }> }).messages;
  assert.ok(messages.some((m) => m.role === 'assistant' && m.tool_calls?.length), 'the call is in the history');
  assert.ok(messages.some((m) => m.role === 'tool' && m.content === 'zz-listing'), 'its result is in the history');
});
