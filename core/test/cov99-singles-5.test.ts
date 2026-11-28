import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { collectToolInputText } from '../src/permissions-permission-prompt-result';
import { validatePluginContents } from '../src/plugins-validate-plugin-contents';
import { injectAnthropicCacheControl, SYSTEM_PROMPT_DYNAMIC_BOUNDARY } from '../src/provider-inject-anthropic-cache-control';
import { resolveExternalMemoryImportConsent, EXTERNAL_IMPORT_ROOTS_ENV } from '../src/memory-memory-diagnostic';
import { writeModelCapabilitiesCache } from '../src/model-capabilities';
import { agentMemoryScopeOptions } from '../src/skills';
import { ToolRegistry } from '../src/tools/index';
import { softFailTimedEnumeration } from '../src/tools/tool-gates';
import { fetchZdrModelIds } from '../src/openrouter-zdr';
import { estimateBlockTokens, estimateImageTokens } from '../src/token-estimator';

const withTemp = (fn: (dir: string) => void) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-singles5-'));
  try { fn(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
};

describe('plugin and prompt payload edges', () => {
  it('passes plain text through and reports a broken server file', () => {
    assert.equal(collectToolInputText('as is'), 'as is');
    withTemp((dir) => {
      fs.writeFileSync(path.join(dir, '.mcp.json'), '{ broken');
      assert.match(validatePluginContents(dir).errors.map((e) => e.message).join(), /Invalid MCP servers JSON/);
    });
  });

  it('omits an empty dynamic block after the cache boundary', () => {
    const out = JSON.parse(injectAnthropicCacheControl(JSON.stringify({ system: `static${SYSTEM_PROMPT_DYNAMIC_BOUNDARY}`, messages: [] }), { type: 'ephemeral' }));
    assert.deepEqual(out.system, [{ type: 'text', text: 'static', cache_control: { type: 'ephemeral' } }]);
  });
});

describe('configuration edges', () => {
  it('expands home-relative import roots', () => {
    withTemp((dir) => {
      const consent = resolveExternalMemoryImportConsent(dir, { [EXTERNAL_IMPORT_ROOTS_ENV]: '~/shared' });
      assert.ok(consent.roots.includes(path.join(os.homedir(), '/shared')));
    });
  });

  it('reports a cache directory that cannot be written', () => {
    withTemp((dir) => {
      fs.writeFileSync(path.join(dir, 'blocker'), '');
      assert.equal(writeModelCapabilitiesCache(path.join(dir, 'blocker'), [{ id: 'm' }]), false);
    });
  });

  it('always recommends a memory scope', () => {
    assert.equal(agentMemoryScopeOptions(undefined)[0].recommended, true);
  });
});

describe('tool pool and enumeration', () => {
  it('treats a tool with no recorded source as built in', () => {
    const registry = new ToolRegistry();
    registry.register({ name: 'zzz', description: 'd', inputSchema: { type: 'object', properties: {} }, execute: async () => ({ output: '' }) } as never);
    (registry as unknown as { sources: Map<string, string> }).sources.delete('zzz');
    assert.ok(registry.assembleToolPool().some((t) => t.name === 'zzz'));
  });

  it('falls back when the producer fails before or after returning', async () => {
    assert.equal(await softFailTimedEnumeration(() => { throw new Error('sync'); }, 'fallback'), 'fallback');
    assert.equal(await softFailTimedEnumeration(async () => { throw new Error('async'); }, 'fallback', 60_000), 'fallback');
  });
});

describe('estimates and listings', () => {
  it('returns no ids for a refused listing', async () => {
    const ids = await fetchZdrModelIds({ fetchImpl: (async () => new Response('', { status: 403 })) as never, timeoutMs: -1 });
    assert.equal(ids.size, 0);
  });

  it('reads image dimensions from the source block', () => {
    assert.equal(estimateBlockTokens({ type: 'image', source: { width: 750, height: 10 } }), estimateImageTokens(750, 10));
  });
});
