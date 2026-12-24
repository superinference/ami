import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'http';
import type { AddressInfo } from 'net';
import { webFetchTool } from '../src/tools/web-fetch';
import { isBinaryContentType } from '../src/tools/web-fetch-http-status-text';
import type { ToolContext } from '../src/types';

const ctx = (): ToolContext => ({ cwd: process.cwd(), abortSignal: new AbortController().signal, _allowLocalhostForTesting: true } as ToolContext);

let server: http.Server;
let base = '';
before(async () => {
  server = http.createServer((req, res) => {
    const types: Record<string, string> = { '/install.sh': 'application/x-sh', '/conf.yaml': 'application/yaml', '/pyproject.toml': 'application/toml' };
    res.writeHead(200, { 'Content-Type': types[req.url ?? ''] ?? 'application/octet-stream' });
    res.end(req.url === '/install.sh' ? '#!/bin/sh\necho hi from the script\n' : req.url === '/conf.yaml' ? 'name: demo\nport: 8080\n' : '[project]\nname = "demo"\n');
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
after(() => server.close());

describe('web_fetch: scripts and config served under application/ types', () => {
  it('shows a shell script served as application/x-sh to the model', async () => {
    const res = await webFetchTool.execute({ url: `${base}/install.sh` }, ctx());
    assert.match(res.output, /echo hi from the script/);
    assert.doesNotMatch(res.output, /Binary content/);
  });
  it('shows YAML and TOML as text', async () => {
    assert.match((await webFetchTool.execute({ url: `${base}/conf.yaml` }, ctx())).output, /port: 8080/);
    assert.match((await webFetchTool.execute({ url: `${base}/pyproject.toml` }, ctx())).output, /name = "demo"/);
  });
  it('still treats real binary types as binary', () => {
    for (const t of ['application/octet-stream', 'application/zip', 'application/vnd.openxmlformats-officedocument.wordprocessingml.document', 'image/png']) {
      assert.equal(isBinaryContentType(t), true, t);
    }
    assert.equal(isBinaryContentType('application/vnd.api+yaml; charset=utf-8'), false);
  });
});
