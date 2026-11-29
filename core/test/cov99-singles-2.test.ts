import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { isGitInvocationReadOnly } from '../src/git-invocation';
import { sortJobsForDisplay } from '../src/tools/cron-list';
import { registerFormatter, listRegisteredFormatters, clearCustomFormatters } from '../src/formatter';
import { probePort } from '../src/mcp/oauth-port';
import { isProcessRunning } from '../src/memory-consolidation-build-consolidation-prompt';
import { isCommandAvailable } from '../src/tools/bash-sandbox-sandbox-config';
import { BashLexer } from '../src/tools/bash-parser-bash-lexer';
import { scanOutputRedirections } from '../src/tools/bash-parser-resolve-shell-word';
import { matchSnippet } from '../src/session-search-match-snippet';
import { detectVcs } from '../src/tools/tool-utils-parse-file-mode';
import { validateSubagentCwd } from '../src/tools/task-select-exact-fork-tool-pool';
import { isWSL } from '../src/utils/env-is-wsl';
import { gitIndexMtime } from '../src/workspace-indexer-gitignore-to-ignore-globs';
import { hookEntrySignature } from '../src/hook-protection';
import { unwrapWrapperChain } from '../src/tools/command-prefix';

const withTemp = (fn: (dir: string) => void) => {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-singles2-')));
  try { fn(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
};

describe('classification fallbacks', () => {
  it('treats context-changing git globals as unsafe and other flags as skippable', () => {
    assert.equal(isGitInvocationReadOnly(['git', '--no-pager', 'status']), true);
    assert.equal(isGitInvocationReadOnly(['git', '-C', '/x', 'status']), false);
  });

  it('does not probe unusable names or process ids', () => {
    assert.equal(isCommandAvailable('a;b'), false);
    assert.equal(isProcessRunning(0), false);
    assert.equal(isProcessRunning(1.5), false);
  });

  it('handles lexing and redirections at the edges of input', () => {
    assert.equal(new BashLexer('   ').peek(), null);
    assert.equal(scanOutputRedirections('> out').length, 1);
    assert.doesNotThrow(() => unwrapWrapperChain('sudo --user=me ls'));
  });

  it('omits the trailing ellipsis when a snippet reaches the end', () => {
    const snippet = matchSnippet(`${'a'.repeat(100)} needle`, ['needle'], 'needle', 40);
    assert.ok(snippet.startsWith('…') && !snippet.endsWith('…'), snippet);
  });

  it('signs hooks that have no source or matcher', () => {
    assert.equal(hookEntrySignature({ event: 'stop', content: 'c' }), 'stop\u0000\u0000\u0000c');
  });
});

describe('ordering and registration', () => {
  it('orders inactive jobs by id, including identical ones', () => {
    const job = (id: string) => ({ id, cron: '* * * * *', prompt: 'p', recurring: false, durable: false, createdAt: 1 });
    assert.deepEqual(sortJobsForDisplay([job('b'), job('a'), job('a')] as never).map((j) => j.id), ['a', 'a', 'b']);
  });

  it('registers a formatter without arguments', () => {
    try {
      registerFormatter({ extensions: ['zzfmt'], command: 'fmt' } as never);
      assert.deepEqual(listRegisteredFormatters().find((f) => f.command === 'fmt')?.args, []);
    } finally { clearCustomFormatters(); }
  });

  it('reports the port the system chose', async () => {
    assert.ok(await probePort(0, '127.0.0.1') > 0);
  });
});

describe('environment probes', () => {
  it('detects marker directories and survives a failing WSL probe', () => {
    withTemp((dir) => {
      fs.mkdirSync(path.join(dir, '.hg'));
      assert.deepEqual(detectVcs(dir), ['mercurial']);
      assert.equal(typeof isWSL({}, () => { throw new Error('denied'); }), 'boolean');
      fs.mkdirSync(path.join(dir, '.git', 'index'), { recursive: true });
      assert.equal(gitIndexMtime(dir), null);
    });
  });

  it('keeps a missing extra root from widening the allowed area', () => {
    withTemp((dir) => {
      const outside = path.join(dir, 'outside');
      const parent = path.join(dir, 'parent');
      fs.mkdirSync(outside);
      fs.mkdirSync(parent);
      assert.ok(validateSubagentCwd(outside, parent, [path.join(dir, 'missing')]));
      assert.equal(validateSubagentCwd(parent, parent, []), null);
    });
  });
});
