// REPL sandbox value/error edges, MCP content rendering fallbacks and the
// feature-flag gate resolution order.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { filterReplOnlyTools, runReplCode, REPL_TOOL_NAME } from '../src/tools/repl-tool';
import { extractMcpErrorText, processMcpContent } from '../src/tools/mcp-tool';
import { featureFlagEnvName, isFeatureEnabled, isTeammatesEnabled, subsystemEnabled } from '../src/tools/tool-gates';
import { suggestPathCorrection, suggestPathUnderCwd, suggestSimilarPaths } from '../src/tools/path-suggest';
import { detectUnsafeNewObject, detectUnsafeTypeCast, isReadOnlyPowerShellCommand } from '../src/tools/powershell-security';
import { FAST_PATH_MAX_SIZE, readFileInRange } from '../src/tools/read-file-range';
import type { ToolContext } from '../src/types';

function replCtx(signal?: AbortSignal): ToolContext {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-repl-'));
  return { cwd, detachedMode: true, ...(signal ? { abortSignal: signal } : {}) } as unknown as ToolContext;
}

describe('runReplCode value and error rendering', () => {
  it('stringifies a thrown primitive and keeps earlier logs', async () => {
    const r = await runReplCode('console.log("before"); throw 5;', replCtx(), 5_000);
    assert.equal(r.isError, true);
    assert.equal(r.output, 'before\nREPL error: 5');
  });
  it('falls back to String() for values JSON cannot encode', async () => {
    const big = await runReplCode('return 10n;', replCtx(), 5_000);
    assert.equal(big.output, '=> 10');
    const fn = await runReplCode('return function named() {};', replCtx(), 5_000);
    assert.match(fn.output, /^=> function named/);
    const undef = await runReplCode('console.log(undefined, "x"); return undefined;', replCtx(), 5_000);
    assert.equal(undef.output, 'undefined x');
  });
  it('rejects when the signal is already aborted', async () => {
    const ac = new AbortController();
    ac.abort();
    const r = await runReplCode('return 1;', replCtx(ac.signal), 5_000);
    assert.equal(r.output, 'REPL error: REPL execution aborted');
  });
  it('aborts a block that never settles', async () => {
    const ac = new AbortController();
    const p = runReplCode('await new Promise(() => {}); return 2;', replCtx(ac.signal), 5_000);
    setTimeout(() => ac.abort(), 5);
    const r = await p;
    assert.equal(r.output, 'REPL error: REPL execution aborted');
  });
  it('passes an empty input to a tool called with null', async () => {
    const r = await runReplCode('const res = await tools.glob(null); return res.isError === true || typeof res.output === "string";', replCtx(), 10_000);
    assert.equal(r.output, '=> true');
  });
});

describe('filterReplOnlyTools', () => {
  const tools = [{ name: 'glob' }, { name: 'other' }];
  it('keeps every tool when REPL mode is on but the REPL tool is absent', () => {
    assert.deepEqual(filterReplOnlyTools(tools, { AMI_REPL: '1' }).map(t => t.name), ['glob', 'other']);
  });
  it('strips the primitives when the REPL tool is present', () => {
    const out = filterReplOnlyTools([...tools, { name: REPL_TOOL_NAME }], { AMI_REPL: '1' }).map(t => t.name);
    assert.deepEqual(out, ['other', REPL_TOOL_NAME]);
  });
});

describe('MCP content fallbacks', () => {
  it('uses the generic message when no text or error field exists', () => {
    assert.equal(extractMcpErrorText(null), 'MCP tool returned an error');
    assert.equal(extractMcpErrorText([1]), 'MCP tool returned an error');
    assert.equal(extractMcpErrorText({ content: [{ type: 'image' }] }), 'MCP tool returned an error');
    assert.equal(extractMcpErrorText({ content: [], error: 'boom' }), 'boom');
  });
  it('labels a resource link without a uri as unknown', () => {
    const out = processMcpContent({ content: [{ type: 'resource_link' }] });
    assert.equal(out?.text, '[Resource link: unknown] unknown');
  });
  it('decodes a text-ish blob resource without a uri', () => {
    const blob = Buffer.from('hello').toString('base64');
    const out = processMcpContent({ content: [{ type: 'resource', resource: { mimeType: 'text/plain', blob } }] }, undefined, 'zeta');
    assert.equal(out?.text, '[Resource from zeta at unknown] hello');
  });
});

describe('feature-flag gates', () => {
  const name = featureFlagEnvName('zeta-flag');
  const compat = featureFlagEnvName('zeta-flag', 'CLAUDE_CODE');
  it('skips blank values and falls through to the compatibility alias, then the default', () => {
    assert.equal(isFeatureEnabled('zeta-flag', { [name]: '  ', [compat]: 'off' }), false);
    assert.equal(isFeatureEnabled('zeta-flag', { [name]: '', [compat]: ' ' }, false), false);
    assert.equal(isFeatureEnabled('zeta-flag', { [name]: 'yes' }, false), true);
  });
  it('lets a non-blank dedicated switch win and ignores a blank one', () => {
    assert.equal(subsystemEnabled('0', 'zeta-flag', { [name]: '1' }), false);
    assert.equal(subsystemEnabled(' ', 'zeta-flag', { [name]: '0' }), false);
    assert.equal(subsystemEnabled(undefined, 'zeta-flag', {}), true);
  });
  it('honors the teammate CLI flags before the env', () => {
    assert.equal(isTeammatesEnabled({}, ['--no-agent-teams', '--agent-teams']), false);
    assert.equal(isTeammatesEnabled({ AMI_AGENT_TEAMS: '0' }, ['--agent-teams']), true);
    assert.equal(isTeammatesEnabled({ AMI_AGENT_TEAMS: '0' }, []), false);
  });
});

describe('path suggestions', () => {
  it('ranks case corrections, then same-stem files, then typos', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-ps-'));
    for (const n of ['confog.ts', 'config.toml', 'config.ts', 'conf.ts', 'config.json']) fs.writeFileSync(path.join(dir, n), '');
    const out = suggestSimilarPaths(path.join(dir, 'CONFIG.ts'), dir, 5, 3).map(p => path.basename(p));
    assert.equal(out[0], 'config.ts');
    assert.ok(out.indexOf('config.toml') < out.indexOf('confog.ts'));
    assert.ok(out.indexOf('config.json') < out.indexOf('conf.ts'));
  });
  it('reports none when a corrected directory holds nothing similar', () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-ps-'));
    fs.mkdirSync(path.join(root, 'src'));
    fs.writeFileSync(path.join(root, 'src', 'unrelated.md'), '');
    const r = suggestPathCorrection(path.join(root, 'srcc', 'zzzzzzzz.ts'), root);
    assert.deepEqual(r, { kind: 'none', suggestions: [] });
  });
  it('stops once enough corrected directories are found', () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-ps-'));
    for (const d of ['srca', 'srcb']) {
      fs.mkdirSync(path.join(root, d));
      fs.writeFileSync(path.join(root, d, 'main.ts'), '');
    }
    const r = suggestPathCorrection(path.join(root, 'srcc', 'main.ts'), root, { maxResults: 1 });
    assert.equal(r.kind, 'missing-dir');
    assert.equal(r.suggestions.length, 1);
  });
  it('maps a path under the filesystem root into a cwd whose parent is the root', { skip: !fs.existsSync('/usr/bin') }, () => {
    const real = fs.realpathSync('/usr');
    if (path.dirname(real) !== path.sep) return;
    assert.equal(suggestPathUnderCwd(path.join(path.sep, 'bin'), '/usr'), path.join(real, 'bin'));
  });
});

describe('PowerShell classifiers', () => {
  it('keeps a read-only cmdlet carrying an unsafe type literal from auto-allowing', () => {
    const cmd = 'Get-Item [Diagnostics.Process]::Start';
    assert.equal(detectUnsafeTypeCast(cmd).blocked, true);
    assert.equal(isReadOnlyPowerShellCommand(cmd), false);
  });
  it('skips switch and colon-bound parameters to reach a positional type name', () => {
    const r = detectUnsafeNewObject('New-Object -Strict -Arg:1 System.Net.WebClient');
    assert.equal(r.blocked, true);
    assert.match(r.reason ?? '', /System\.Net\.WebClient/);
  });
});

describe('readFileInRange streaming path', () => {
  it('drops an unterminated final line that would exceed the byte cap', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-rfr-'));
    const file = path.join(dir, 'big.txt');
    fs.writeFileSync(file, 'x'.repeat(FAST_PATH_MAX_SIZE + 16));
    try {
      const r = await readFileInRange(file, 0, undefined, 8, undefined, { truncateOnByteLimit: true });
      assert.equal(r.content, '');
      assert.equal(r.truncatedByBytes, true);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
