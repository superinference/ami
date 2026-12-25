import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { classifyToolGroupKind, isGitOpBashCommand } from '../src/tool-group-counts';
import { sanitizeSandboxPolicy } from '../src/types-delivery-hold';
import type { SandboxPolicy } from '../src/types';

describe('tool-group-counts — remaining shapes', () => {
  it('search over a memory dir named via `path` is a memory search', () => {
    assert.equal(classifyToolGroupKind('grep', { path: '/mem/x' }, { isMemoryPath: (p) => p.startsWith('/mem') }), 'memorySearch');
    assert.equal(classifyToolGroupKind('grep', { path: 7 }, { isMemoryPath: () => true }), 'search');
  });

  it('skips boolean git flags before the subcommand', () => {
    assert.equal(isGitOpBashCommand('git --no-pager push origin main'), true);
    assert.equal(isGitOpBashCommand('git --no-pager status'), false);
  });

  it('a bare `gh pr` / `glab mr` with no action is not a PR operation', () => {
    assert.equal(isGitOpBashCommand('gh pr'), false);
    assert.equal(isGitOpBashCommand('glab mr'), false);
    assert.equal(isGitOpBashCommand('glab mr create'), true);
  });
});

describe('sanitizeSandboxPolicy — remaining shapes', () => {
  it('drops non-string list entries and an invalid socks port, keeps a valid one', () => {
    const out = sanitizeSandboxPolicy({
      network: { allowedHosts: [' a.example ', 5 as unknown as string, 'a.example'], socksProxyPort: 70000 },
    } as SandboxPolicy);
    assert.deepEqual(out.network?.allowedHosts, ['a.example']);
    assert.equal('socksProxyPort' in (out.network ?? {}), false);
    const ok = sanitizeSandboxPolicy({ network: { socksProxyPort: 1080 } } as SandboxPolicy);
    assert.equal(ok.network?.socksProxyPort, 1080);
  });

  it('removes a ripgrep override whose command is not a string', () => {
    const out = sanitizeSandboxPolicy({ ripgrep: { command: 42 } } as unknown as SandboxPolicy);
    assert.equal('ripgrep' in out, false);
  });
});
