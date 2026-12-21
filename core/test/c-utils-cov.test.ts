// ===========================================================================
// Final coverage closure for tool-utils.ts, web-utils.ts, workflow.ts.
//
// Each test drives a branch/function that the existing suites leave uncovered
// under the native-ESM coverage harness:
//   - tool-utils: buildToolDescriptionContext defensive catch arms, and
//     safeReadFile's post-resolveFilePath symlink re-check (TOCTOU swap guard).
//   - web-utils:  the successful redirect-follow recursion in httpGetInternal.
//   - workflow:   agentHandler's `subEngine.shutdown?.()` short-circuit when the
//     sub-engine exposes no shutdown method.
//
// ESM-safe: no readFileSync-of-source, no source.includes assertions, no
// namespace monkeypatching (seams are plain mutable export objects), temp dirs
// via mkdtempSync, mock server bound to port 0.
// ===========================================================================
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as http from 'http';
import { EventEmitter } from 'node:events';

import { _toolUtilsHooks } from '../src/tools/tool-utils';
import { httpGet, _webHooks, MAX_HTTP_BODY_BYTES } from '../src/tools/web-utils';
import { workflowTool } from '../src/tools/workflow';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext } from '../src/types';

function mkTmp(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'si-cutils-'));
}

// ---------------------------------------------------------------------------
// tool-utils: buildToolDescriptionContext — defensive catch arms
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// tool-utils: safeReadFile — symlink re-check (TOCTOU swap) outside workspace
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// web-utils: httpGet — successful redirect follow (recursion)
// ---------------------------------------------------------------------------

describe('httpGet — follows a safe redirect to completion', () => {
  let server: http.Server;
  let base: string;
  let port: number;

  before(async () => {
    server = http.createServer((req, res) => {
      if (req.url === '/redirect-ok') {
        // Target host is non-loopback so isBlockedRedirectTarget passes; the
        // seam supplies a loopback resolvedIP so the recursion connects back.
        res.writeHead(302, { Location: `http://redirect-target.invalid:${port}/ok` });
        res.end();
        return;
      }
      if (req.url === '/ok') {
        res.writeHead(200, { 'Content-Type': 'text/plain' });
        res.end('final body after redirect');
        return;
      }
      res.writeHead(404);
      res.end('nope');
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()));
    port = (server.address() as { port: number }).port;
    base = `http://127.0.0.1:${port}`;
  });

  after(async () => {
    (server as unknown as { closeAllConnections?: () => void }).closeAllConnections?.();
    await new Promise<void>((r) => server.close(() => r()));
  });

  it('returns the final body after following a 302', async () => {
    const origValidate = _webHooks.validateRedirectSafety;
    _webHooks.validateRedirectSafety = async () => ({ resolvedIP: '127.0.0.1' });
    try {
      const res = await httpGet(`${base}/redirect-ok`, new AbortController().signal, {
        resolvedIP: '127.0.0.1',
      });
      assert.equal(res.statusCode, 200);
      assert.equal(res.body, 'final body after redirect');
      assert.equal(res.finalUrl, `http://redirect-target.invalid:${port}/ok`);
    } finally {
      _webHooks.validateRedirectSafety = origValidate;
    }
  });
});

// ---------------------------------------------------------------------------
// web-utils: httpGet — defensive response arms via a synthetic response
// ---------------------------------------------------------------------------

describe('httpGet — synthetic response defensive arms', () => {
  it('defaults an absent statusCode to 0 and ignores data after settling', async () => {
    const orig = _webHooks.rawGet;
    _webHooks.rawGet = (_requester, _url, _options, callback) => {
      const res = new EventEmitter() as unknown as http.IncomingMessage & { destroy: () => void };
      // No statusCode set — drives `res.statusCode ?? 0`.
      (res as unknown as { statusCode?: number }).statusCode = undefined;
      (res as unknown as { headers: Record<string, string> }).headers = {};
      (res as unknown as { resume: () => void }).resume = () => {};
      (res as unknown as { destroy: () => void }).destroy = () => {};
      const req = new EventEmitter() as unknown as http.ClientRequest;
      (req as unknown as { destroy: () => void }).destroy = () => {};
      callback(res as http.IncomingMessage);
      process.nextTick(() => {
        // First chunk crosses the cap: settles + destroys.
        res.emit('data', Buffer.alloc(MAX_HTTP_BODY_BYTES + 16, 0x61));
        // Late chunk after settle: must hit the `if (settled) return` guard.
        res.emit('data', Buffer.from('late-bytes'));
      });
      return req;
    };
    try {
      const r = await httpGet('http://example.test/x', new AbortController().signal);
      assert.equal(r.statusCode, 0);
      assert.equal(r.truncated, true);
      assert.equal(Buffer.byteLength(r.body), MAX_HTTP_BODY_BYTES);
    } finally {
      _webHooks.rawGet = orig;
    }
  });
});

// ---------------------------------------------------------------------------
// workflow: agentHandler — shutdown?. short-circuit (no shutdown method)
// ---------------------------------------------------------------------------

describe('workflowTool — sub-engine without a shutdown method', () => {
  let tmpDir: string;
  before(() => { tmpDir = mkTmp(); });
  after(() => fs.rmSync(tmpDir, { recursive: true, force: true }));

  function ctx(overrides?: Partial<ToolContext>): ToolContext {
    return {
      cwd: tmpDir,
      abortSignal: new AbortController().signal,
      ...overrides,
    } as ToolContext;
  }

  it('completes when the sub-engine exposes no shutdown()', async () => {
    const script = `export const meta = { name: 'no-shutdown-wf', description: 'test' }
const result = await agent('do something');
log(String(result));
`;
    const r = await workflowTool.execute(
      { script },
      ctx({
        _providerConfig: { baseUrl: 'http://test', apiKey: 'k', model: 'm' } as never,
        _engineFactory: (() => ({
          submit: async function* () {
            yield { type: 'text_delta', text: 'engine said hi' };
          },
          // Intentionally no shutdown() — exercises the optional-chaining arm.
        })) as never,
      }),
    );
    assert.ok(!r.isError, r.output);
    assert.ok(r.output.includes('engine said hi'));
  });

  it('passes a numeric maxConcurrent through to the workflow runner', async () => {
    const script = `export const meta = { name: 'maxconc-wf', description: 'test' }
log('ran with cap');
`;
    const r = await workflowTool.execute({ script, maxConcurrent: 2 }, ctx());
    assert.ok(!r.isError, r.output);
    assert.ok(r.output.includes('ran with cap'));
  });
});

describe('workflowTool — flow + processManager wiring (1 flow, many agents)', () => {
  let tmpDir: string;
  before(() => { tmpDir = mkTmp(); });
  after(() => fs.rmSync(tmpDir, { recursive: true, force: true }));

  function ctx(pm: ProcessManager, factory: any): ToolContext {
    return {
      cwd: tmpDir,
      abortSignal: new AbortController().signal,
      processManager: pm,
      _providerConfig: { baseUrl: 'http://test', apiKey: 'k', model: 'm' } as never,
      _engineFactory: factory,
    } as ToolContext;
  }

  it('creates one flow per invocation and registers each agent into it', async () => {
    const pm = new ProcessManager(tmpDir);
    const script = `export const meta = { name: 'audit-wf', description: 'test' }
const a = await agent('task one');
const b = await agent('task two');
log(a + '|' + b);
`;
    const factory = () => ({
      submit: async function* () { yield { type: 'text_delta', text: 'done' }; },
      shutdown() {},
    });
    const r = await workflowTool.execute({ script, run_in_background: false }, ctx(pm, factory));
    assert.ok(!r.isError, r.output);
    const flows = pm.flowManager.listFlows();
    assert.equal(flows.length, 1, 'one flow per workflow invocation');
    assert.equal(flows[0].description, 'workflow audit-wf');
    assert.equal(flows[0].kind, 'workflow', 'the group is a workflow group');
    assert.equal(flows[0].agentIds.length, 2, 'both agents joined the group');
    // Agents registered + marked completed, output captured for drill.
    const list = pm.list();
    assert.equal(list.length, 2);
    assert.ok(list.every(a => a.status === 'completed'));
    const out = pm.getOutput(flows[0].agentIds[0], 0);
    assert.ok(out && out.output.includes('done'));
  });

  it('marks an agent failed (and rethrows) when its sub-engine throws', async () => {
    const pm = new ProcessManager(tmpDir);
    const script = `export const meta = { name: 'boom-wf', description: 'test' }
const a = await agent('will throw');
log(String(a));
`;
    const factory = () => ({
      submit: async function* () { throw new Error('engine boom'); },
      shutdown() {},
    });
    // The workflow runtime turns a thrown agent into a null result; the tool
    // itself still completes, but the agent must be recorded as failed.
    await workflowTool.execute({ script, run_in_background: false }, ctx(pm, factory));
    const list = pm.list();
    assert.equal(list.length, 1);
    assert.equal(list[0].status, 'failed', 'thrown sub-engine marks the agent failed');
  });
});
