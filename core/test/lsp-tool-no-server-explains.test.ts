import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { lspTool, _lspToolHooks } from '../src/tools/lsp';
import { recordPrerequisite, resetPrerequisites } from '../src/prerequisites';
import type { ToolContext } from '../src/types';

// On a clean machine the model's first lsp call lands while the language server is still being installed (or
// after the install failed). "No LSP server available for file type: .ts" alone sent the model off to grep
// instead of retrying, and told a user nothing about why (ui#87). The answer now says what is happening.

let dir: string;
beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-lsp-explain-'));
  fs.writeFileSync(path.join(dir, 'a.ts'), 'export const x = 1;\n');
  // The client has no server and nothing to answer with.
  mock.method(_lspToolHooks, 'getLSPClient', () => new Proxy({}, {
    get: (_t, name) => (name === 'then' ? undefined : async () => undefined),
  }) as never);
});
afterEach(() => { mock.restoreAll(); resetPrerequisites(); fs.rmSync(dir, { recursive: true, force: true }); });

const ctx = (): ToolContext => ({ cwd: dir, abortSignal: new AbortController().signal } as unknown as ToolContext);
const ask = () => lspTool.execute({ operation: 'hover', file_path: path.join(dir, 'a.ts'), line: 1, character: 14 }, ctx());
const TS = { id: 'lsp:typescript', label: 'typescript language server' };

describe('the lsp tool when no language server answers', () => {
  it('keeps the plain message when nothing is known about the server', async () => {
    assert.equal((await ask()).output, 'No LSP server available for file type: .ts');
  });

  it('says it is being installed and to retry', async () => {
    recordPrerequisite({ ...TS, state: 'installing' });
    const out = (await ask()).output;
    assert.match(out, /^No LSP server available for file type: \.ts/);
    assert.match(out, /Installing typescript language server/);
    assert.match(out, /retry/i);
  });

  it('says why the install failed and how to install it by hand', async () => {
    recordPrerequisite({ ...TS, state: 'failed', reason: 'EACCES: permission denied', fix: 'npm install -g typescript-language-server typescript' });
    const out = (await ask()).output;
    assert.match(out, /could not be installed/);
    assert.match(out, /EACCES: permission denied/);
    assert.match(out, /npm install -g typescript-language-server typescript/);
    assert.doesNotMatch(out, /retry/i, 'a failed install is not worth retrying');
  });

  it('tells the model to retry once the install has finished', async () => {
    recordPrerequisite({ ...TS, state: 'installed' });
    assert.match((await ask()).output, /retry/i);
  });

  it('ignores the state of a different language', async () => {
    recordPrerequisite({ id: 'lsp:python', label: 'pyright language server', state: 'failed', reason: 'x' });
    assert.equal((await ask()).output, 'No LSP server available for file type: .ts');
  });
});
