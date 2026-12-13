import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { readWorktreeHeadSha, getStagedDiffSize } from '../src/utils/git';
import { probeProcessIdentitySync, probeProcessIdentity } from '../src/utils/process-identity';
import { HeadlessTerminalGrid } from '../src/tools/bash/headless-grid';
import { normalizeBaseCommand, interpretExitCode } from '../src/tools/bash-interpret-exit-code';
import { hasUnescapedWildcard, matchesExcludedRule } from '../src/tools/bash-sandbox-host-sandbox-config-from-policy';
import { resolveOfficialMarketplaces, looksLikeHungPrompt } from '../src/tools/bash-strip-redundant-cd-prefix';
import { ipv6ToBigInt, hostMatchesNoProxy, connectOptionsCacheTag } from '../src/provider-record-network-trust-diagnostics';
import { readDumpSseChunks, withEagerToolStreaming, resolveExtraBodyFromEnv, EXTRA_BODY_ENV_VARS } from '../src/provider-with-eager-tool-streaming';
import { legacyBudgetClaude } from './helpers/catalog-pricing';
import { parseMaxTokensContextOverflowError, recoverMaxTokensFromContextOverflow, generateTextToStreamAdapter } from '../src/provider-generate-text-to-stream-adapter';
import { isMemoryFileAccess } from '../src/memory-file-detection';
import { isSubsequence, surrogateSafeEnd } from '../src/session-search-match-snippet';
import { factSimilarity } from '../src/session-memory-session-memory-config';

const withTemp = (fn: (dir: string) => void) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-tail2-'));
  try { fn(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
};

describe('worktree head resolution', () => {
  it('returns nothing for a pointer that leads nowhere useful', () => {
    withTemp((dir) => {
      const pointer = path.join(dir, '.git');
      fs.writeFileSync(pointer, 'not a pointer');
      assert.equal(readWorktreeHeadSha(dir), null);
      fs.mkdirSync(path.join(dir, 'meta'));
      fs.writeFileSync(path.join(dir, 'meta', 'HEAD'), 'garbage');
      fs.writeFileSync(pointer, 'gitdir: meta');
      assert.equal(readWorktreeHeadSha(dir), null);
      fs.writeFileSync(path.join(dir, 'meta', 'HEAD'), 'ref: refs/heads/none');
      assert.equal(readWorktreeHeadSha(dir), null);
    });
  });

  it('sizes a staged change that only adds or only removes lines', () => {
    withTemp((dir) => {
      const git = (...args: string[]) => execFileSync('git', ['-c', 'user.email=t@example.test', '-c', 'user.name=t', ...args], { cwd: dir, stdio: 'ignore' });
      git('init', '-q');
      fs.writeFileSync(path.join(dir, 'f'), 'a\nb\n');
      git('add', 'f');
      assert.equal(getStagedDiffSize(dir), 80);
      git('commit', '-q', '-m', 'c');
      fs.writeFileSync(path.join(dir, 'f'), 'a\n');
      git('add', 'f');
      assert.equal(getStagedDiffSize(dir, 'f'), 40);
    });
  });
});

describe('process identity probes', () => {
  const identity = { pid: 12345, processStartTimeMs: null, spawnToken: null };

  it('believes an observed exit or an absent pid', async () => {
    assert.deepEqual(probeProcessIdentitySync(identity, { observedExit: true }), { outcome: 'exited' });
    assert.deepEqual(probeProcessIdentitySync(identity, { isPidPresent: () => false }), { outcome: 'exited' });
    assert.deepEqual(await probeProcessIdentity(identity, { observedExit: true }), { outcome: 'exited' });
    assert.deepEqual(await probeProcessIdentity(identity, { isPidPresent: () => false }), { outcome: 'exited' });
  });
});

describe('terminal grid parameters', () => {
  it('treats blank and non-numeric parameters as defaults', () => {
    const grid = new HeadlessTerminalGrid({ cols: 20, rows: 4 });
    grid.write('abc\x1b[;Hx\x1b[?:h');
    assert.match(grid.getPlainText(), /^xbc/);
  });
});

describe('command interpretation', () => {
  it('normalises quoted and empty command names', () => {
    assert.equal(normalizeBaseCommand(undefined as never), '');
    assert.equal(normalizeBaseCommand("& 'C:\\bin\\tool.EXE'"), 'tool');
    assert.doesNotThrow(() => interpretExitCode('grep x |', 1));
  });

  it('counts escaping backslashes and rejects an empty prefix rule', () => {
    assert.equal(hasUnescapedWildcard('a\\*'), false);
    assert.equal(hasUnescapedWildcard('a\\\\*'), true);
    assert.equal(matchesExcludedRule({ type: 'prefix', prefix: '' }, 'anything'), false);
  });

  it('has no marketplace override for blank settings and sees no prompt in silence', () => {
    assert.equal(resolveOfficialMarketplaces({}), undefined);
    assert.equal(resolveOfficialMarketplaces({ [Object.keys({})[0] ?? 'AMI_PLUGIN_HINT_MARKETPLACES']: ' , ' }), undefined);
    assert.equal(looksLikeHungPrompt(''), false);
  });
});

describe('proxy and transport helpers', () => {
  it('rejects malformed addresses and empty exclusion lists', () => {
    assert.equal(ipv6ToBigInt('10.0.0.1'), null);
    assert.equal(ipv6ToBigInt('1::2::3'), null);
    assert.equal(hostMatchesNoProxy(undefined, 'a.test'), false);
    assert.equal(hostMatchesNoProxy('a.test:81', 'a.test'), false);
    assert.equal(hostMatchesNoProxy('a.test:81', 'a.test', '81'), true);
    assert.equal(connectOptionsCacheTag(undefined), '');
    assert.equal(connectOptionsCacheTag({ ca: ['a', 'b'] } as never), 'cert:0|ca:2|dns:0');
  });

  it('skips malformed stream lines', async () => {
    const body = new Response('data: {"a":1}\n\ndata: {torn\n\ndata: [DONE]\n\n').body!;
    assert.deepEqual(await readDumpSseChunks(body), [{ a: 1 }]);
  });

  it('leaves non-object tool entries alone', async () => {
    let sent = '';
    const wrapped = withEagerToolStreaming((async (_i: unknown, init: { body: string }) => { sent = init.body; return new Response(''); }) as never);
    await wrapped('http://localhost/x', { body: JSON.stringify({ tools: [1, { name: 'a' }] }) });
    assert.deepEqual(JSON.parse(sent).tools, [1, { name: 'a', eager_input_streaming: true }]);
  });

  it('ignores extra request fields that are not a JSON object', () => {
    const name = EXTRA_BODY_ENV_VARS[0];
    assert.equal(resolveExtraBodyFromEnv({ [name]: '{torn' }), undefined);
    assert.equal(resolveExtraBodyFromEnv({ [name]: '[1]' }), undefined);
    assert.deepEqual(resolveExtraBodyFromEnv({ [name]: '{"a":1}' }), { a: 1 });
  });
});

describe('overflow recovery and non-streaming replay', () => {
  it('parses only well-formed overflow errors and honours a thinking budget', () => {
    assert.equal(parseMaxTokensContextOverflowError(undefined), null);
    assert.equal(parseMaxTokensContextOverflowError('input length and `max_tokens` exceed context limit'), null);
    const roomy = { inputTokens: 1000, contextLimit: 100_000 };
    const legacy = legacyBudgetClaude();
    const kept = recoverMaxTokensFromContextOverflow(roomy, { enabled: true, level: 'low', budgetTokens: 5000 }, legacy)!;
    assert.equal(kept.thinking?.budgetTokens, 5000);
    assert.equal(kept.maxTokens + 5000, kept.wireMaxTokens);
    assert.ok(recoverMaxTokensFromContextOverflow(roomy, { enabled: true, level: 'low' }, 'claude-sonnet-4-5')!.maxTokens > 0);
  });

  it('replays a bare result without tool calls or usage', async () => {
    const stream = generateTextToStreamAdapter((async () => ({ text: '', finishReason: 'stop' })) as never)({} as never) as unknown;
    const source = (stream as { stream: AsyncIterable<{ type: string; usage?: unknown }> }).stream;
    const events: Array<{ type: string; usage?: unknown }> = [];
    for await (const e of source) events.push(e);
    assert.deepEqual(events.find((e) => e.type === 'finish-step')?.usage, {});
  });
});

describe('memory access and text matching', () => {
  it('ignores tool calls without a usable path', () => {
    for (const input of [null, 'x', {}, { file_path: 3 }]) assert.equal(isMemoryFileAccess('file_read', input, [] as never), false);
  });

  it('matches an empty query and avoids splitting surrogate pairs', () => {
    assert.equal(isSubsequence('abc', ''), true);
    assert.equal(surrogateSafeEnd('a😀', 2), 1);
    assert.equal(surrogateSafeEnd('ab', 0), 0);
    assert.equal(factSimilarity('', '   '), 1);
    assert.equal(factSimilarity('alpha', ''), 0);
  });
});
