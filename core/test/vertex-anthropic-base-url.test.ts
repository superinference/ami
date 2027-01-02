// A base URL the user sets for Claude on Vertex is where the request goes.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { resolveModel } from '../src/provider-resolve-model';

test('anthropic-vertex sends the request to the configured base URL', async () => {
  const seen: string[] = [];
  const server = http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      if (req.url?.startsWith('/computeMetadata/')) { // stands in for the Google metadata server
        res.writeHead(200, { 'content-type': 'application/json', 'metadata-flavor': 'Google' });
        res.end(req.url.includes('token') ? JSON.stringify({ access_token: 'zeta-token', expires_in: 3600, token_type: 'Bearer' }) : 'zeta-project');
        return;
      }
      seen.push(req.url ?? '');
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ id: 'm', type: 'message', role: 'assistant', model: 'claude-zeta', content: [{ type: 'text', text: 'ok' }], stop_reason: 'end_turn', usage: { input_tokens: 1, output_tokens: 1 } }));
    });
  });
  await new Promise<void>((ok) => server.listen(0, '127.0.0.1', ok));
  const host = `127.0.0.1:${(server.address() as { port: number }).port}`;
  const env = { GCE_METADATA_HOST: host, GCE_METADATA_IP: host, ANTHROPIC_VERTEX_PROJECT_ID: 'zeta-project', CLOUD_ML_REGION: 'us-east5' };
  const saved = Object.keys(env).map((k) => [k, process.env[k]] as const);
  Object.assign(process.env, env);
  try {
    const model = resolveModel({ provider: 'anthropic-vertex', model: 'claude-zeta', apiKey: '', baseUrl: `http://${host}/gateway/v1/` } as never) as unknown as {
      doGenerate: (o: unknown) => Promise<unknown>;
    };
    await model.doGenerate({ prompt: [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }] });
  } finally {
    for (const [k, v] of saved) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
    server.close();
  }
  assert.deepEqual(seen, ['/gateway/v1/projects/zeta-project/locations/us-east5/publishers/anthropic/models/claude-zeta:rawPredict']);
});
