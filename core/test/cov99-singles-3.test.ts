import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { readAwsIniCredentials, resetAwsIniCache } from '../src/utils/aws';
import { logMcpError } from '../src/mcp/log-sink';
import { writeNeedsAuthCache, readNeedsAuthCache } from '../src/mcp/needs-auth-cache';
import { LSPDiagnosticRegistry } from '../src/lsp/diagnostic-registry';
import { isAttributionSnapshotLine } from '../src/session-session';
import { isDuplicateComponentPath } from '../src/plugins-derive-command-description';
import { FileCache } from '../src/file-cache';
import { createLibsecretStorage } from '../src/secure-storage';
import { resetFaultInjection, maybeThrowFault } from '../src/fault-injection';
import { getPdfInvalidErrorMessage } from '../src/error-classifier-safety-classifier-failure';
const withTemp = (fn: (dir: string) => void) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-singles3-'));
  try { fn(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
};

describe('credential and log files', () => {
  it('ignores keys that appear before any profile section', () => {
    withTemp((dir) => {
      const file = path.join(dir, 'credentials');
      fs.writeFileSync(file, 'aws_access_key_id=orphan\n[default]\nnot-a-pair\naws_access_key_id=A\n');
      resetAwsIniCache();
      assert.deepEqual(readAwsIniCredentials({ env: { AWS_SHARED_CREDENTIALS_FILE: file } }), { accessKeyId: 'A' });
      resetAwsIniCache();
    });
  });

  it('logs failures that are not Error objects, and Errors without a stack', () => {
    withTemp((dir) => {
      const bare = new Error('no stack here');
      bare.stack = '';
      for (const failure of ['text failure', bare]) logMcpError('srv', failure, { configDir: dir, cwd: dir });
      const logged = fs.readdirSync(dir, { recursive: true, withFileTypes: true }).filter((e) => e.isFile())
        .map((e) => fs.readFileSync(path.join(e.parentPath, e.name), 'utf-8')).join('');
      assert.match(logged, /text failure/);
      assert.match(logged, /no stack here/);
    });
  });

  it('never lets cache persistence failures escape', () => {
    withTemp((dir) => {
      fs.writeFileSync(path.join(dir, 'blocker'), '');
      const target = path.join(dir, 'blocker', 'cache.json');
      assert.doesNotThrow(() => writeNeedsAuthCache(target, {}));
      assert.deepEqual(readNeedsAuthCache(target), {});
    });
  });
});

describe('record predicates', () => {
  it('rejects a torn attribution line', () => {
    assert.equal(isAttributionSnapshotLine('{"type":"attribution-snapshot"'), false);
  });

  it('compares unresolvable component paths literally', () => {
    const loaded = new Set<string>();
    assert.equal(isDuplicateComponentPath('/nonexistent/a', loaded), false);
    assert.equal(isDuplicateComponentPath('/nonexistent/a', loaded), true);
  });

  it('assumes UTF-8 for a cached read without an encoding', () => {
    const cache = new FileCache();
    (cache as unknown as { cache: Map<string, unknown>; norm(p: string): string }).cache.set(
      (cache as unknown as { norm(p: string): string }).norm('/a'), { content: 'c', mtime: 1 });
    assert.deepEqual(cache.getCachedRead('/a', 1), { content: 'c', encoding: 'utf-8' });
  });

  it('merges diagnostics that share a file', () => {
    const registry = new LSPDiagnosticRegistry() as unknown as { deduplicate(f: unknown[]): unknown[] };
    const file = (message: string) => ({ uri: 'file:///a', diagnostics: [{ message, severity: 'Error', range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } } }] });
    assert.equal(registry.deduplicate([file('x'), file('y')]).length, 1);
  });

  });

describe('construction defaults and messages', () => {
  it('builds a keyring store without touching the keyring', () => {
    const storage = createLibsecretStorage({ service: 's', account: 'a', serialize: String, deserialize: (raw: string) => raw }) as unknown as Record<string, unknown>;
    assert.ok(Object.values(storage).some((member) => typeof member === 'function'));
  });

    it('words the invalid-document guidance for non-interactive use', () => {
    assert.match(getPdfInvalidErrorMessage(true), /pdftotext/);
  });

    });
