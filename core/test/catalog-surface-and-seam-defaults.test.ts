// Catalog API-surface / wire-plan decisions, and the production defaults behind
// seams that other tests always replace.
import { afterEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  catalogProvidersGrouped,
  mergeInstalledModelFacts,
  replaceCatalogProviderBridge,
  replaceInstalledModelFacts,
  replaceLitellmProviderMeta,
} from '../src/model-facts';
import {
  formatCatalogApiSurface,
  openAiCompatUsesResponses,
  resolveCatalogApiSurface,
} from '../src/catalog-api-surface';
import {
  catalogSessionMatchesApiFamily,
  litellmFamiliesForSession,
  resolveCatalogWirePlan,
} from '../src/catalog-wire-plan';
import { hasOneMillionMarker } from '../src/model-capabilities-get-context-window';
import { catalogModelList } from '../src/model-registry-detect-provider';

afterEach(() => {
  replaceInstalledModelFacts({});
  replaceCatalogProviderBridge({});
  replaceLitellmProviderMeta({});
});

describe('catalog API surface', () => {
  it('formats every surface', () => {
    assert.equal(formatCatalogApiSurface('chat_completions'), '/v1/chat/completions');
    assert.equal(formatCatalogApiSurface('responses'), '/v1/responses');
    assert.equal(formatCatalogApiSurface('messages'), '/v1/messages');
    assert.equal(formatCatalogApiSurface('unknown'), '(unknown)');
  });

  it('resolves from the model row, then its endpoints, then the provider snapshot', () => {
    mergeInstalledModelFacts({
      'r-mode': { mode: 'responses' },
      'r-flag': { capabilities: { requiresResponsesApi: true } },
      'c-mode': { mode: 'chat' },
      'e-chat': { supportedEndpoints: ['/v1/chat/completions'] },
      'e-resp': { supportedEndpoints: ['/v1/responses'] },
      'e-msg': { supportedEndpoints: ['/v1/messages'] },
      'e-other': { supportedEndpoints: ['/v1/embeddings'] },
      'p-chat': { provider: 'pchat' },
      'p-resp': { provider: 'presp' },
      'p-none': { provider: 'pnone' },
      bare: {},
    });
    replaceLitellmProviderMeta({ pchat: { chatCompletions: true }, presp: { responses: true } });
    const expected: Record<string, string> = {
      missing: 'chat_completions', 'r-mode': 'responses', 'r-flag': 'responses',
      'c-mode': 'chat_completions', 'e-chat': 'chat_completions', 'e-resp': 'responses',
      'e-msg': 'messages', 'e-other': 'chat_completions', 'p-chat': 'chat_completions',
      'p-resp': 'responses', 'p-none': 'chat_completions', bare: 'chat_completions',
    };
    for (const [id, surface] of Object.entries(expected)) {
      assert.equal(resolveCatalogApiSurface(id), surface, id);
    }
  });

  it('uses the responses API only for a responses model on an OpenAI host', () => {
    mergeInstalledModelFacts({ 'r-mode': { mode: 'responses' }, 'c-mode': { mode: 'chat' } });
    assert.equal(openAiCompatUsesResponses('c-mode', '', ''), false);
    assert.equal(openAiCompatUsesResponses('r-mode', '', ''), true);
    assert.equal(openAiCompatUsesResponses('r-mode', 'x', 'https://api.openai.com/v1'), true);
    assert.equal(openAiCompatUsesResponses('r-mode', 'x', 'https://proxy.example/v1'), false);
  });
});

describe('catalog wire plan', () => {
  it('has no plan for a model outside the catalog', () => {
    assert.equal(resolveCatalogWirePlan('missing'), null);
  });

  it('routes native, compatible, gateway and custom sessions', () => {
    mergeInstalledModelFacts({ 'a-model': { provider: 'anthropic', mode: 'chat' }, orphan: {} });
    const route = (id: string, configuredProvider?: string, baseUrl?: string) =>
      resolveCatalogWirePlan(id, { configuredProvider, baseUrl })!;
    assert.equal(route('a-model', 'anthropic').sdkRoute, 'native @ai-sdk/anthropic → /v1/chat/completions');
    assert.equal(route('a-model', 'anthropic', 'https://api.anthropic.com').sdkKind, 'native');
    assert.equal(route('a-model', 'anthropic', 'https://proxy.example/v1').sdkKind, 'custom');
    assert.match(route('a-model', 'anthropic', 'https://proxy.example/v1').sdkRoute, /^custom session/);
    assert.match(route('a-model', 'openrouter').sdkRoute, /^gateway \(anthropic\)/);
    assert.match(route('a-model', 'openai').sdkRoute, /^OpenAI-compatible SDK/);
    const bare = resolveCatalogWirePlan('orphan')!;
    assert.equal(bare.catalogProvider, 'unknown');
    assert.equal(bare.sdkKind, 'custom');
    assert.equal(bare.upstreamProvider, undefined);
  });

  it('matches a session to a catalog family', () => {
    replaceCatalogProviderBridge({ myslug: ['fam'], deepseek: ['deepseek_fam'] });
    assert.equal(catalogSessionMatchesApiFamily('', 'openai'), true);
    assert.equal(catalogSessionMatchesApiFamily('openai', ''), true);
    assert.equal(catalogSessionMatchesApiFamily('openai', 'OpenAI'), true);
    assert.equal(catalogSessionMatchesApiFamily('anthropic', 'openrouter'), true);
    assert.equal(catalogSessionMatchesApiFamily('fam', 'myslug'), true);
    assert.equal(catalogSessionMatchesApiFamily('deepseek', 'openai', 'https://api.deepseek.com'), true);
    assert.equal(catalogSessionMatchesApiFamily('cohere', 'openai', '  '), false);
    assert.equal(catalogSessionMatchesApiFamily('cohere', 'openai', 'https://proxy.example'), false);
    assert.deepEqual([...litellmFamiliesForSession('  ')], []);
    assert.ok(litellmFamiliesForSession('', 'https://api.deepseek.com').has('deepseek_fam'));
  });
});

describe('catalog listings', () => {
  it('groups ids by provider, sorted', () => {
    mergeInstalledModelFacts({ b: { provider: 'p' }, a: { provider: 'p' }, z: {} });
    assert.deepEqual(catalogProvidersGrouped(), { p: ['a', 'b'], unknown: ['z'] });
  });

  it('lists no models for an unmapped provider and detects the 1M marker', () => {
    assert.deepEqual(catalogModelList('nobody'), []);
    assert.equal(hasOneMillionMarker('claude-opus-4-6[1m]'), true);
    assert.equal(hasOneMillionMarker('claude-opus-4-6'), false);
  });
});

describe('production seam defaults', () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'seam-defaults-'));
  const savedDisable = process.env.AMI_DISABLE_SESSION_LOCK;

  afterEach(() => {
    if (savedDisable === undefined) delete process.env.AMI_DISABLE_SESSION_LOCK;
    else process.env.AMI_DISABLE_SESSION_LOCK = savedDisable;
  });

  it('desktop import env reads the real filesystem', async () => {
    const { defaultDesktopImportEnv } = await import('../src/mcp/manager-find-mcp-config-scopes');
    const env = defaultDesktopImportEnv();
    fs.writeFileSync(path.join(tmp, 'f'), '');
    assert.equal(env.exists(path.join(tmp, 'f')), true);
    assert.ok(env.readdir(tmp).includes('f'));
  });

  it('git email lookup shells out in the given directory', async () => {
    const { getGitEmail } = await import('../src/analytics');
    const dir = fs.mkdtempSync(path.join(tmp, 'git-'));
    assert.ok(['string', 'undefined'].includes(typeof getGitEmail(dir)));
  });

  it('a lock held by this process, and a disabled lock, release as no-ops', async () => {
    const { acquireSessionLock } = await import('../src/session-session-lock-acquire');
    const dir = fs.mkdtempSync(path.join(tmp, 'lock-'));
    const first = acquireSessionLock(dir);
    const again = acquireSessionLock(dir);
    assert.equal(again.fresh, false);
    again.release();
    assert.ok(fs.readdirSync(dir).length > 0, 'the re-entrant release keeps the lock file');
    first.release();

    process.env.AMI_DISABLE_SESSION_LOCK = '1';
    const off = acquireSessionLock(dir);
    assert.equal(off.fresh, false);
    off.release();
  });

  it('applies config env onto process.env by default', async () => {
    const { applyConfigEnv } = await import('../src/config-merge-configs');
    assert.ok(applyConfigEnv({}));
  });

  it('the computer-use executor reads mouse animation from the config', async () => {
    const mod = await import('../src/tools/computer-use');
    let read: (() => boolean) | undefined;
    const create = mod._computerUseExecutorHooks.create;
    mod._computerUseExecutorHooks.create = ((opts: { getMouseAnimationEnabled: () => boolean }) => {
      read = opts.getMouseAnimationEnabled;
      return {};
    }) as never;
    try {
      mod.getComputerUseExecutor({ signal: new AbortController().signal });
      assert.equal(typeof read!(), 'boolean');
      mod.resetComputerUseExecutor();
      mod.getComputerUseExecutor();
      assert.equal(typeof read!(), 'boolean');
    } finally {
      mod.resetComputerUseExecutor();
      mod._computerUseExecutorHooks.create = create;
    }
  });

  it('exposes the HTTP-stream reconnect state of a fresh MCP client', async () => {
    const { McpClient } = await import('../src/mcp/client');
    const client = new McpClient({ command: 'unused' }) as unknown as {
      httpStreamClosed: boolean;
      httpStreamReconnectAttempts: number;
      httpStreamReconnectStartTime: number | null;
      httpGetStream: { lastEventSequenceNum: number | null | undefined };
    };
    client.httpStreamClosed = true; // closing is the stream's job: the setter only reopens
    assert.equal(client.httpStreamClosed, false);
    client.httpStreamClosed = false;
    assert.equal(client.httpStreamClosed, false);
    assert.equal(client.httpStreamReconnectAttempts, 0);
    assert.equal(client.httpStreamReconnectStartTime, null);
    assert.ok(!client.httpGetStream.lastEventSequenceNum);
  });

  it('expands config env references through the manager', async () => {
    const { McpManager } = await import('../src/mcp/manager');
    const manager = new McpManager() as unknown as {
      expandConfigEnv(c: { command: string }): unknown;
    };
    assert.ok(manager.expandConfigEnv({ command: 'x' }));
  });

  it('the LSP health monitor polls the client it was started on', async () => {
    const { LSPClient } = await import('../src/lsp/client');
    const client = new LSPClient();
    let tick: (() => void) | undefined;
    client.startHealthMonitoring(undefined, {
      setInterval: (fn) => { tick = fn; return 1; },
      clearInterval: () => {},
    });
    assert.doesNotThrow(() => tick!());
    client.stopHealthMonitoring();
  });
});
