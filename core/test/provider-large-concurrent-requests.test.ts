/**
 * Several large requests at once (a turn and its side requests, each carrying pictures) must all
 * reach a server that offers HTTP/2. Sharing one HTTP/2 connection, Node fails some of them itself
 * with NGHTTP2_ENHANCE_YOUR_CALM once their bodies fill the session's memory.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import * as fs from 'node:fs';
import * as http2 from 'node:http2';
import * as os from 'node:os';
import * as path from 'node:path';
import { streamChatCompletion } from '../src/provider';

const reply = [
  { choices: [{ index: 0, delta: { role: 'assistant', content: 'ok' } }] },
  { choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] },
].map((c) => `data: ${JSON.stringify({ id: 'x', object: 'chat.completion.chunk', created: 0, model: 'zeta-1', ...c })}\n\n`).join('') + 'data: [DONE]\n\n';

describe('large concurrent model requests to an HTTP/2 server', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-h2-'));
  const previous = process.env.NODE_TLS_REJECT_UNAUTHORIZED;
  let server: http2.Http2SecureServer;
  let baseUrl = '';

  before(async () => {
    const key = path.join(dir, 'key.pem');
    const cert = path.join(dir, 'cert.pem');
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', key, '-out', cert, '-days', '1', '-subj', '/CN=localhost'], { stdio: 'ignore' });
    process.env.NODE_TLS_REJECT_UNAUTHORIZED = '0'; // the certificate above is self-signed
    server = http2.createSecureServer({ key: fs.readFileSync(key), cert: fs.readFileSync(cert), allowHTTP1: true });
    server.on('request', (req, res) => {
      req.resume();
      // As a model does: the reply starts at once and streams for a while, so the streams overlap.
      req.on('end', () => { res.writeHead(200, { 'content-type': 'text/event-stream' }); setTimeout(() => res.end(reply), 300); });
    });
    await new Promise<void>((resolve) => server.listen(0, resolve));
    baseUrl = `https://localhost:${(server.address() as { port: number }).port}/v1`;
  });

  after(() => {
    if (previous === undefined) delete process.env.NODE_TLS_REJECT_UNAUTHORIZED;
    else process.env.NODE_TLS_REJECT_UNAUTHORIZED = previous;
    server.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('delivers every one of them', async () => {
    const config = { baseUrl, apiKey: 'test-key', model: 'zeta-1', provider: 'openai-compatible' };
    const ask = async (content = 'x'.repeat(8 * 1024 * 1024)): Promise<string> => {
      let out = '';
      for await (const chunk of streamChatCompletion(config, [{ role: 'user', content }], [], new AbortController().signal)) {
        if (chunk.type === 'content_delta') out += chunk.text;
        if (chunk.type === 'error') out += chunk.error;
      }
      return out;
    };
    assert.equal(await ask('hi'), 'ok'); // as in a session, the connection is already open
    assert.deepEqual(await Promise.all(Array.from({ length: 6 }, () => ask())), Array(6).fill('ok'));
  });
});
