import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'http';

import {
  toolDefinitionsToOpenAI,
  streamChatCompletion,
  resolveModel,
  convertMessages,
  buildAnthropicCacheControl,
  convertToolsForSDK,
  markLastToolCacheControl,
  injectAnthropicCacheControl,
  buildThinkingOptions,
  extractReasoningTokens,
  resolveContextWindow,
  fetchAdvertisedContextWindow,
  fetchHuggingFaceContextWindow,
  buildRepairToolCall,
  buildRequestIdHeader,
  requestIdHooks,
  REQUEST_ID_HEADER,
  resolveCacheTtl,
  PROMPT_CACHE_TTL_ENV,
  streamChatCompletionWithRetry,
  withDynamicBoundaryStrip,
  SYSTEM_PROMPT_DYNAMIC_BOUNDARY,
  hoistSystemPrompt,
} from '../src/provider';
import type { StreamChunk } from '../src/types';
import { fitOutputTokens, DEFAULT_MAX_OUTPUT_TOKENS } from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { estimateTokens } from '../src/utils/tokens';
import type { ToolDefinition, ProviderConfig, Message } from '../src/types';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeMockTool(name: string, description: string): ToolDefinition {
  return {
    name,
    description,
    inputSchema: {
      type: 'object',
      properties: {
        value: { type: 'string', description: 'A value' },
      },
      required: ['value'],
    },
    isReadOnly: true,
    execute: async () => ({ output: 'ok' }),
  };
}

function makeConfig(overrides?: Partial<ProviderConfig>): ProviderConfig {
  return {
    baseUrl: 'https://api.openai.com/v1',
    apiKey: 'test-key',
    model: 'gpt-4o',
    maxTokens: 100,
    temperature: 0,
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// toolDefinitionsToOpenAI
// ---------------------------------------------------------------------------
describe('toolDefinitionsToOpenAI', () => {
  it('converts tool definitions to OpenAI function format', () => {
    const tools = [
      makeMockTool('file_read', 'Read a file'),
      makeMockTool('bash', 'Run a command'),
    ];

    const result = toolDefinitionsToOpenAI(tools);
    assert.equal(result.length, 2);

    // FUNCTIONAL CHANGE (U069/w74, prompt-cache stability): built-in tools are
    // emitted in a deterministic alphabetical order (partitionAndSortTools), so
    // `bash` now precedes `file_read` regardless of input order. This keeps the
    // advertised tool-schema cache prefix stable across turns/runs.
    assert.equal(result[0].type, 'function');
    assert.equal(result[0].function.name, 'bash');
    assert.equal(result[0].function.description, 'Run a command');
    assert.deepEqual(result[0].function.parameters.type, 'object');
    assert.ok(result[0].function.parameters.properties.value);

    assert.equal(result[1].function.name, 'file_read');
    assert.equal(result[1].function.description, 'Read a file');
  });

  it('returns empty array for empty tools', () => {
    const result = toolDefinitionsToOpenAI([]);
    assert.deepEqual(result, []);
  });

  it('preserves required fields', () => {
    const tools = [makeMockTool('test', 'Test tool')];
    const result = toolDefinitionsToOpenAI(tools);
    assert.deepEqual(result[0].function.parameters.required, ['value']);
  });
});

// ---------------------------------------------------------------------------
// resolveModel - provider detection
// ---------------------------------------------------------------------------
describe('resolveModel - provider detection', () => {
  it('detects OpenAI as default for standard OpenAI base URL', () => {
    const config = makeConfig({
      baseUrl: 'https://api.openai.com/v1',
      model: 'gpt-4o',
    });
    const result = resolveModel(config);

    assert.ok(result, 'resolveModel should return a result');
    // AI SDK provider IDs are namespaced (e.g. 'openai.chat', 'anthropic.messages')
    assert.ok(result.provider.startsWith('openai'), `Expected provider starting with 'openai', got '${result.provider}'`);
  });

  it('detects Anthropic by model name prefix', () => {
    // Clear vertex env vars so the test can verify model-name-based detection
    const savedVertex = process.env.CLAUDE_CODE_USE_VERTEX;
    const savedProjectId = process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    delete process.env.CLAUDE_CODE_USE_VERTEX;
    delete process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    try {
      const config = makeConfig({
        baseUrl: 'https://api.openai.com/v1', // URL doesn't matter for Anthropic detection
        model: 'claude-sonnet-4-20250514',
      });
      const result = resolveModel(config);

      assert.ok(result);
      assert.ok(result.provider.startsWith('anthropic'), `Expected provider starting with 'anthropic', got '${result.provider}'`);
    } finally {
      if (savedVertex !== undefined) process.env.CLAUDE_CODE_USE_VERTEX = savedVertex;
      else delete process.env.CLAUDE_CODE_USE_VERTEX;
      if (savedProjectId !== undefined) process.env.ANTHROPIC_VERTEX_PROJECT_ID = savedProjectId;
      else delete process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    }
  });

  it('detects Anthropic for claude-3.5 model names', () => {
    const savedVertex = process.env.CLAUDE_CODE_USE_VERTEX;
    const savedProjectId = process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    delete process.env.CLAUDE_CODE_USE_VERTEX;
    delete process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    try {
      const config = makeConfig({
        model: 'claude-3-5-sonnet-20241022',
      });
      const result = resolveModel(config);

      assert.ok(result);
      assert.ok(result.provider.startsWith('anthropic'), `Expected provider starting with 'anthropic', got '${result.provider}'`);
    } finally {
      if (savedVertex !== undefined) process.env.CLAUDE_CODE_USE_VERTEX = savedVertex;
      else delete process.env.CLAUDE_CODE_USE_VERTEX;
      if (savedProjectId !== undefined) process.env.ANTHROPIC_VERTEX_PROJECT_ID = savedProjectId;
      else delete process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    }
  });

  it('detects Google/Gemini by URL', () => {
    const config = makeConfig({
      baseUrl: 'https://generativelanguage.googleapis.com/v1beta',
      model: 'gemini-2.0-flash',
    });
    const result = resolveModel(config);

    assert.ok(result);
    assert.ok(result.provider.startsWith('google'), `Expected provider starting with 'google', got '${result.provider}'`);
  });

  it('detects Ollama by localhost URL', () => {
    const config = makeConfig({
      baseUrl: 'http://localhost:11434/v1',
      model: 'llama3',
    });
    const result = resolveModel(config);

    assert.ok(result);
    // Ollama uses OpenAI-compatible format
    assert.ok(
      result.provider.startsWith('openai'),
      `Expected provider starting with 'openai', got '${result.provider}'`,
    );
  });

  // Note: removed 'uses explicit provider hint when set' test — ProviderConfig does not have a provider field.

  it('falls back to openai for unknown base URLs', () => {
    const config = makeConfig({
      baseUrl: 'https://custom-provider.example.com/v1',
      model: 'some-model',
    });
    const result = resolveModel(config);

    assert.ok(result);
    assert.ok(result.provider.startsWith('openai'), `Expected provider starting with 'openai', got '${result.provider}'`);
  });

  it('detects OpenRouter by URL', () => {
    const config = makeConfig({
      baseUrl: 'https://openrouter.ai/api/v1',
      model: 'anthropic/claude-sonnet-4',
    });
    const result = resolveModel(config);

    assert.ok(result);
    // OpenRouter uses OpenAI-compatible format
    assert.ok(
      result.provider.startsWith('openai'),
      `Expected provider starting with 'openai', got '${result.provider}'`,
    );
  });
});

describe('resolveModel - native provider custom baseUrl (regression)', () => {
  const withVertexUnset = (fn: () => void) => {
    const sv = process.env.CLAUDE_CODE_USE_VERTEX;
    const sp = process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    const sg = process.env.GOOGLE_VERTEX_PROJECT;
    delete process.env.CLAUDE_CODE_USE_VERTEX;
    delete process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    delete process.env.GOOGLE_VERTEX_PROJECT;
    try { fn(); } finally {
      if (sv !== undefined) process.env.CLAUDE_CODE_USE_VERTEX = sv; else delete process.env.CLAUDE_CODE_USE_VERTEX;
      if (sp !== undefined) process.env.ANTHROPIC_VERTEX_PROJECT_ID = sp; else delete process.env.ANTHROPIC_VERTEX_PROJECT_ID;
      if (sg !== undefined) process.env.GOOGLE_VERTEX_PROJECT = sg; else delete process.env.GOOGLE_VERTEX_PROJECT;
    }
  };

  it('forwards custom baseUrl to the native Anthropic SDK', () => {
    withVertexUnset(() => {
      const m = resolveModel({ provider: 'anthropic', apiKey: 'proxy-key', baseUrl: 'https://claude-proxy.internal/v1', model: 'claude-sonnet-4-6' } as any);
      assert.ok(m.provider.startsWith('anthropic'));
      assert.strictEqual((m as any).config.baseURL, 'https://claude-proxy.internal/v1');
    });
  });

  it('forwards custom baseUrl to the native Google SDK', () => {
    withVertexUnset(() => {
      const m = resolveModel({ provider: 'google', apiKey: 'proxy-key', baseUrl: 'https://gemini-proxy.internal/v1beta', model: 'gemini-2.5-pro' } as any);
      assert.ok(m.provider.startsWith('google'));
      assert.strictEqual((m as any).config.baseURL, 'https://gemini-proxy.internal/v1beta');
    });
  });
});

// ---------------------------------------------------------------------------
// resolveModel - all native Vercel AI SDK providers
// ---------------------------------------------------------------------------
describe('resolveModel - native Vercel AI SDK provider routing', () => {
  const NATIVE_PROVIDERS: Array<{ provider: string; model: string; sdkPrefix: string; defaultUrl: string }> = [
    { provider: 'xai', model: 'grok-3', sdkPrefix: 'xai', defaultUrl: 'https://api.x.ai/v1' },
    { provider: 'mistral', model: 'mistral-large-latest', sdkPrefix: 'mistral', defaultUrl: 'https://api.mistral.ai/v1' },
    { provider: 'cohere', model: 'command-a-03-2025', sdkPrefix: 'cohere', defaultUrl: 'https://api.cohere.com/compatibility/v1' },
    { provider: 'deepseek', model: 'deepseek-chat', sdkPrefix: 'deepseek', defaultUrl: 'https://api.deepseek.com/v1' },
    { provider: 'groq', model: 'llama-3.3-70b-versatile', sdkPrefix: 'groq', defaultUrl: 'https://api.groq.com/openai/v1' },
    { provider: 'togetherai', model: 'meta-llama/Llama-3-70b-chat-hf', sdkPrefix: 'togetherai', defaultUrl: 'https://api.together.xyz/v1' },
    { provider: 'fireworks', model: 'accounts/fireworks/models/llama-v3p1-70b-instruct', sdkPrefix: 'fireworks', defaultUrl: 'https://api.fireworks.ai/inference/v1' },
    { provider: 'alibaba', model: 'qwen-plus', sdkPrefix: 'alibaba', defaultUrl: 'https://dashscope-intl.aliyuncs.com/compatible-mode/v1' },
    { provider: 'deepinfra', model: 'meta-llama/Llama-3-70b-chat', sdkPrefix: 'deepinfra', defaultUrl: 'https://api.deepinfra.com/v1/openai' },
    { provider: 'cerebras', model: 'llama3.1-70b', sdkPrefix: 'cerebras', defaultUrl: 'https://api.cerebras.ai/v1' },
    { provider: 'huggingface', model: 'deepseek-ai/DeepSeek-V3-0324', sdkPrefix: 'huggingface', defaultUrl: 'https://router.huggingface.co/v1' },
  ];

  for (const { provider, model, sdkPrefix, defaultUrl } of NATIVE_PROVIDERS) {
    it(`routes ${provider} through its native SDK adapter (not OpenAI)`, () => {
      const m = resolveModel({ provider, apiKey: 'test-key', baseUrl: defaultUrl, model } as any);
      assert.ok(m, `resolveModel should return a result for ${provider}`);
      assert.ok(
        m.provider.startsWith(sdkPrefix),
        `Expected provider starting with '${sdkPrefix}', got '${m.provider}'`,
      );
      assert.ok(
        !m.provider.startsWith('openai'),
        `${provider} should NOT route through OpenAI compat, got '${m.provider}'`,
      );
    });

    it(`routes ${provider} without baseUrl (SDK uses built-in default)`, () => {
      const m = resolveModel({ provider, apiKey: 'test-key', baseUrl: '', model } as any);
      assert.ok(m.provider.startsWith(sdkPrefix),
        `${provider} without baseUrl should still route natively, got '${m.provider}'`);
    });

    it(`${provider} with custom baseUrl forwards it to the native SDK`, () => {
      const customUrl = `https://${provider}-proxy.internal/v1`;
      const m = resolveModel({ provider, apiKey: 'test-key', baseUrl: customUrl, model } as any);
      assert.ok(m.provider.startsWith(sdkPrefix));
      const cfg = (m as any).config;
      if (cfg.baseURL !== undefined) {
        assert.ok(
          cfg.baseURL === customUrl || cfg.baseURL.includes(provider),
          `${provider}: baseURL should reflect custom or provider default, got '${cfg.baseURL}'`,
        );
      } else if (typeof cfg.url === 'function') {
        const resolved = cfg.url({ path: '/chat/completions' });
        assert.ok(
          resolved.startsWith(customUrl),
          `${provider}: url() should use custom base, got '${resolved}'`,
        );
      }
    });
  }

  it('OpenAI-compat providers still route through createOpenAI', () => {
    for (const p of ['openrouter', 'perplexity', 'nvidia', 'luma', 'ollama']) {
      const m = resolveModel({
        provider: p,
        apiKey: 'test-key',
        baseUrl: 'https://proxy.example.com/v1',
        model: 'test-model',
      } as any);
      assert.ok(
        m.provider.startsWith('openai'),
        `${p} should route through OpenAI compat, got '${m.provider}'`,
      );
    }
  });
});

// ---------------------------------------------------------------------------
// resolveModel - key prefix detection for new providers
// ---------------------------------------------------------------------------
describe('resolveModel - key prefix auto-detection', () => {
  it('detects cohere_ prefix as cohere provider', () => {
    const m = resolveModel({ apiKey: 'cohere_test123', model: 'command-a-03-2025' } as any);
    assert.ok(m.provider.startsWith('cohere'), `Expected cohere, got '${m.provider}'`);
  });

  it('detects sk-di- prefix as deepinfra provider', () => {
    const m = resolveModel({ apiKey: 'sk-di-test123', model: 'meta-llama/Llama-3-70b-chat' } as any);
    assert.ok(m.provider.startsWith('deepinfra'), `Expected deepinfra, got '${m.provider}'`);
  });

  it('detects gsk_ prefix as groq provider', () => {
    const m = resolveModel({ apiKey: 'gsk_test123', model: 'llama-3.3-70b-versatile' } as any);
    assert.ok(m.provider.startsWith('groq'), `Expected groq, got '${m.provider}'`);
  });

  it('detects xai- prefix as xai provider', () => {
    const m = resolveModel({ apiKey: 'xai-test123', model: 'grok-3' } as any);
    assert.ok(m.provider.startsWith('xai'), `Expected xai, got '${m.provider}'`);
  });

  it('detects hf_ prefix as huggingface provider', () => {
    const m = resolveModel({ apiKey: 'hf_test123', model: 'deepseek-ai/DeepSeek-V3-0324' } as any);
    assert.ok(m.provider.startsWith('huggingface'), `Expected huggingface, got '${m.provider}'`);
  });
});

// ---------------------------------------------------------------------------
// convertMessages - message format conversion
// ---------------------------------------------------------------------------
// hoistSystemPrompt — H3: keep the cached system prefix stable across turns
// ---------------------------------------------------------------------------
describe('hoistSystemPrompt (H3)', () => {
  it('hoists the leading system prompt and drops it from the stream', () => {
    const messages: Message[] = [
      { role: 'system', content: 'BASE PROMPT' },
      { role: 'user', content: 'hi' },
    ];
    const { system, rest, demoted } = hoistSystemPrompt(messages);
    assert.equal(system, 'BASE PROMPT');
    assert.equal(demoted, 0);
    assert.deepEqual(rest, [{ role: 'user', content: 'hi' }]);
  });

  it('concatenates a leading RUN of system messages', () => {
    const messages: Message[] = [
      { role: 'system', content: 'A' },
      { role: 'system', content: 'B' },
      { role: 'user', content: 'hi' },
    ];
    const { system, demoted } = hoistSystemPrompt(messages);
    assert.equal(system, 'A\n\nB');
    assert.equal(demoted, 0);
  });

  it('demotes a mid-conversation system nudge to a user <system-reminder> block, NOT the cached prefix', () => {
    const messages: Message[] = [
      { role: 'system', content: 'BASE PROMPT' },
      { role: 'user', content: 'hi' },
      { role: 'assistant', content: 'ok' },
      { role: 'system', content: 'token budget 90% used' },
    ];
    const { system, rest, demoted } = hoistSystemPrompt(messages);
    // The cached prefix is ONLY the base prompt — the nudge is not hoisted.
    assert.equal(system, 'BASE PROMPT');
    assert.equal(demoted, 1);
    const last = rest[rest.length - 1];
    assert.equal(last.role, 'user');
    assert.equal(last.content, '<system-reminder>token budget 90% used</system-reminder>');
    // The nudge content must NOT appear in the cached system string.
    assert.ok(!(system ?? '').includes('token budget'));
  });

  it('keeps the cached system prefix byte-identical when only the ephemeral nudge changes (cache-bust discriminator)', () => {
    const base: Message[] = [
      { role: 'system', content: 'BASE PROMPT' },
      { role: 'user', content: 'hi' },
    ];
    const turn1 = hoistSystemPrompt([...base, { role: 'system', content: 'nudge turn 1' }]);
    const turn2 = hoistSystemPrompt([...base, { role: 'system', content: 'a DIFFERENT nudge on turn 2' }]);
    // The system param (the cached prefix) is identical across turns even though the
    // per-turn nudge differs — this is exactly what keeps the prompt cache warm.
    assert.equal(turn1.system, turn2.system);
    assert.equal(turn1.system, 'BASE PROMPT');
  });
});

// ---------------------------------------------------------------------------
describe('convertMessages', () => {
  it('converts a simple user message', () => {
    const messages: Message[] = [{ role: 'user', content: 'Hello' }];
    const result = convertMessages(messages);

    assert.ok(Array.isArray(result));
    assert.equal(result.length, 1);
    assert.equal(result[0].role, 'user');
    // Content might be string or structured depending on SDK format
    const content = typeof result[0].content === 'string'
      ? result[0].content
      : JSON.stringify(result[0].content);
    assert.ok(content.includes('Hello'));
  });

  it('converts a system message', () => {
    const messages: Message[] = [{ role: 'system', content: 'You are helpful.' }];
    const result = convertMessages(messages);

    assert.equal(result.length, 1);
    assert.equal(result[0].role, 'system');
  });

  it('maps a user ImageContent block to an AI SDK image part using mediaType', () => {
    const messages: Message[] = [
      {
        role: 'user',
        content: [
          { type: 'text', text: 'What is in this image?' },
          { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'AAAB' } },
        ],
      },
    ];
    const result = convertMessages(messages);
    assert.equal(result.length, 1);
    assert.equal(result[0].role, 'user');
    const parts = result[0].content as Array<Record<string, unknown>>;
    assert.ok(Array.isArray(parts));
    const img = parts.find(p => p.type === 'image')!;
    assert.ok(img, 'should contain an image part');
    assert.equal(img.image, 'AAAB');
    // AI SDK v6 ImagePart uses `mediaType`; `mimeType` is ignored (media type lost).
    assert.equal(img.mediaType, 'image/png');
    assert.equal((img as Record<string, unknown>).mimeType, undefined);
  });

  it('converts an assistant message with text content', () => {
    const messages: Message[] = [
      { role: 'assistant', content: 'I can help with that.' },
    ];
    const result = convertMessages(messages);

    assert.equal(result.length, 1);
    assert.equal(result[0].role, 'assistant');
  });

  it('converts an assistant message with tool_calls', () => {
    const messages: Message[] = [
      {
        role: 'assistant',
        content: null,
        tool_calls: [
          {
            id: 'call_1',
            type: 'function',
            function: {
              name: 'file_read',
              arguments: '{"file_path":"/tmp/test.txt"}',
            },
          },
        ],
      },
    ];
    const result = convertMessages(messages);

    assert.equal(result.length, 1);
    assert.equal(result[0].role, 'assistant');
    // The converted message should preserve tool call information
    // The exact format depends on AI SDK, but the data should be present
  });

  it('converts a tool result message', () => {
    const messages: Message[] = [
      {
        role: 'tool',
        tool_call_id: 'call_1',
        content: 'file contents here',
      },
    ];
    const result = convertMessages(messages);

    assert.equal(result.length, 1);
    assert.equal(result[0].role, 'tool');
  });

  it('converts a multi-message conversation', () => {
    const messages: Message[] = [
      { role: 'system', content: 'You are a helper.' },
      { role: 'user', content: 'Hello' },
      { role: 'assistant', content: 'Hi there!' },
      { role: 'user', content: 'Read a file' },
      {
        role: 'assistant',
        content: null,
        tool_calls: [
          {
            id: 'call_1',
            type: 'function',
            function: { name: 'file_read', arguments: '{"file_path":"/tmp/x"}' },
          },
        ],
      },
      { role: 'tool', tool_call_id: 'call_1', content: 'file data' },
      { role: 'assistant', content: 'Here is the file content.' },
    ];
    const result = convertMessages(messages);

    assert.equal(result.length, 7);
    assert.equal(result[0].role, 'system');
    assert.equal(result[1].role, 'user');
    assert.equal(result[2].role, 'assistant');
    assert.equal(result[3].role, 'user');
    assert.equal(result[4].role, 'assistant');
    assert.equal(result[5].role, 'tool');
    assert.equal(result[6].role, 'assistant');
  });

  it('handles empty message list', () => {
    const result = convertMessages([]);
    assert.deepEqual(result, []);
  });
});

// ---------------------------------------------------------------------------
// convertToolsForSDK - tool definition conversion for AI SDK
// ---------------------------------------------------------------------------
describe('convertToolsForSDK', () => {
  it('converts tool definitions to AI SDK format', () => {
    const tools = [
      makeMockTool('file_read', 'Read a file'),
      makeMockTool('bash', 'Run a command'),
    ];

    const result = convertToolsForSDK(tools);

    assert.ok(result, 'Should return a result');
    assert.ok(typeof result === 'object', 'Should return an object');

    // AI SDK tools are keyed by name
    assert.ok('file_read' in result, 'Should have file_read tool');
    assert.ok('bash' in result, 'Should have bash tool');
  });

  it('returns empty object for no tools', () => {
    const result = convertToolsForSDK([]);
    assert.ok(typeof result === 'object');
    assert.equal(Object.keys(result).length, 0);
  });

  describe('injectAnthropicCacheControl (raw vertex body)', () => {
    const cc = { type: 'ephemeral' };
    const B = '\n\n---DYNAMIC_CONTEXT---\n\n';
    it('marks the last tool only', () => {
      const body = JSON.stringify({ tools: [{ name: 'a' }, { name: 'b' }], system: 'x' });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      assert.deepEqual(out.tools[1].cache_control, cc, 'last tool marked');
      assert.equal(out.tools[0].cache_control, undefined, 'non-last tool not marked');
    });
    it('splits system at the dynamic boundary and caches ONLY the static prefix', () => {
      const body = JSON.stringify({ system: 'STATIC_PART' + B + 'DYNAMIC_PART' });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      assert.ok(Array.isArray(out.system));
      assert.equal(out.system[0].text, 'STATIC_PART');
      assert.deepEqual(out.system[0].cache_control, cc, 'static block cached');
      assert.equal(out.system[1].text, 'DYNAMIC_PART');
      assert.equal(out.system[1].cache_control, undefined, 'dynamic block NOT cached');
    });
    it('caches the whole system as one block when there is no boundary', () => {
      const body = JSON.stringify({ system: 'just static' });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      assert.equal(out.system.length, 1);
      assert.deepEqual(out.system[0].cache_control, cc);
    });
    it('marks the FIRST block of an array-form system (the static prefix)', () => {
      const body = JSON.stringify({ system: [{ type: 'text', text: 'x' }, { type: 'text', text: 'y' }] });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      assert.deepEqual(out.system[0].cache_control, cc);
      assert.equal(out.system[1].cache_control, undefined);
    });
    it('marks the last content block of the last message (rolling breakpoint, H15)', () => {
      const body = JSON.stringify({
        messages: [
          { role: 'user', content: [{ type: 'text', text: 'first' }] },
          { role: 'assistant', content: [{ type: 'text', text: 'a' }, { type: 'text', text: 'b' }] },
        ],
      });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      // Only the final block of the final message carries the marker.
      assert.deepEqual(out.messages[1].content[1].cache_control, cc, 'last block of last message marked');
      assert.equal(out.messages[1].content[0].cache_control, undefined, 'non-last block not marked');
      assert.equal(out.messages[0].content[0].cache_control, undefined, 'earlier message not marked');
    });
    it('promotes string-form last-message content to a cached text block (H15)', () => {
      const body = JSON.stringify({ messages: [{ role: 'user', content: 'hi there' }] });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      assert.ok(Array.isArray(out.messages[0].content));
      assert.equal(out.messages[0].content[0].text, 'hi there');
      assert.deepEqual(out.messages[0].content[0].cache_control, cc);
    });
    it('leaves an empty-string last message unmarked (nothing to cache)', () => {
      const body = JSON.stringify({ messages: [{ role: 'user', content: '' }] });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      assert.equal(out.messages[0].content, '');
    });
    it('is safe when the last message content is an empty array', () => {
      const body = JSON.stringify({ messages: [{ role: 'user', content: [] }] });
      const out = JSON.parse(injectAnthropicCacheControl(body, cc));
      assert.deepEqual(out.messages[0].content, []);
    });
    it('returns the original text unchanged on non-JSON input', () => {
      assert.equal(injectAnthropicCacheControl('not json', cc), 'not json');
    });
    it('is safe on an empty body object', () => {
      assert.equal(injectAnthropicCacheControl('{}', cc), '{}');
    });
  });

  describe('markLastToolCacheControl', () => {
    const cc = { type: 'ephemeral' };
    it('marks only the LAST tool with cache_control (caches the whole tool block)', () => {
      const sdk = convertToolsForSDK([
        makeMockTool('a', 'A'), makeMockTool('b', 'B'), makeMockTool('c', 'C'),
      ]);
      const marked = markLastToolCacheControl(sdk as any, cc);
      assert.deepEqual((marked as any).c.providerOptions, { anthropic: { cacheControl: cc } });
      assert.equal((marked as any).a.providerOptions, undefined);
      assert.equal((marked as any).b.providerOptions, undefined);
    });
    it('is a no-op (returns same ref) for an empty tool set', () => {
      const empty = convertToolsForSDK([]);
      assert.equal(markLastToolCacheControl(empty as any, cc), empty);
    });
    it('does not mutate the input set', () => {
      const sdk = convertToolsForSDK([makeMockTool('only', 'O')]);
      markLastToolCacheControl(sdk as any, cc);
      assert.equal((sdk as any).only.providerOptions, undefined, 'original untouched');
    });
  });

  it('preserves tool descriptions', () => {
    const tools = [makeMockTool('test_tool', 'A test tool description')];
    const result = convertToolsForSDK(tools);

    assert.ok('test_tool' in result);
    // The tool should have the description preserved
    const tool = result['test_tool'];
    assert.ok(tool, 'Tool should exist');
    if (tool.description) {
      assert.equal(tool.description, 'A test tool description');
    }
  });

  it('preserves parameter schemas', () => {
    const tools = [makeMockTool('parameterized', 'Tool with params')];
    const result = convertToolsForSDK(tools);

    assert.ok('parameterized' in result);
    const tool = result['parameterized'];
    assert.ok(tool, 'Tool should exist');
    // The AI SDK wraps schemas via jsonSchema(), storing them as inputSchema
    assert.ok(tool.inputSchema || tool.parameters, 'Tool should have inputSchema or parameters');
  });
});

// ---------------------------------------------------------------------------
// streamChatCompletion - basic streaming via mock OpenAI-compatible server
// ---------------------------------------------------------------------------
describe('streamChatCompletion - streaming via AI SDK with mock server', () => {
  let server: http.Server;
  let port: number;

  before(async () => {
    installBakedCatalogForCoreTests();
    server = http.createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) {
        chunks.push(chunk as Buffer);
      }

      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });

      const sseLines = [
        'data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant"},"index":0}]}',
        'data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{"content":"Hello"},"index":0}]}',
        'data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{"content":" world"},"index":0}]}',
        'data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}',
        'data: [DONE]',
      ];

      for (const line of sseLines) {
        res.write(line + '\n\n');
      }
      res.end();
    });

    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });
    port = (server.address() as { port: number }).port;
  });

  after(() => {
    server.close();
  });

  it('streams text content deltas from mock server', async () => {
    const config = makeConfig({
      baseUrl: `http://127.0.0.1:${port}/v1`,
      model: 'test-model',
    });
    const messages: Message[] = [{ role: 'user', content: 'Hi' }];
    const ac = new AbortController();

    const chunks = [];
    for await (const chunk of streamChatCompletion(config, messages, [], ac.signal)) {
      chunks.push(chunk);
    }

    // Should have content deltas
    const contentChunks = chunks.filter(c => c.type === 'content_delta');
    assert.ok(contentChunks.length >= 1, `Expected at least 1 content_delta, got ${contentChunks.length}`);

    // Combined text should contain "Hello" and "world"
    const fullText = contentChunks.map(c => c.text ?? '').join('');
    assert.ok(fullText.includes('Hello'), `Expected text to include 'Hello', got '${fullText}'`);
    assert.ok(fullText.includes('world'), `Expected text to include 'world', got '${fullText}'`);

    // Should have a done event
    const doneChunks = chunks.filter(c => c.type === 'done');
    assert.ok(doneChunks.length >= 1, 'Should have at least one done event');
  });

  it('defaults max_tokens to 32768 when the config omits it', async () => {
    let seenMax: unknown;
    const cap = http.createServer(async (req, res) => {
      const raw = await new Promise<Buffer>((resolve, reject) => {
        const chunks: Buffer[] = [];
        req.on('data', (c: Buffer) => chunks.push(c));
        req.on('end', () => resolve(Buffer.concat(chunks)));
        req.on('error', reject);
      });
      seenMax = JSON.parse(raw.toString()).max_tokens;
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end('data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{"content":"ok"},"index":0}]}\n\ndata: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}]}\n\ndata: [DONE]\n\n');
    });
    await new Promise<void>(resolve => cap.listen(0, '127.0.0.1', () => resolve()));
    const capPort = (cap.address() as { port: number }).port;
    try {
      const config = makeConfig({
        baseUrl: `http://127.0.0.1:${capPort}/v1`,
        model: 'test-model',
      });
      delete config.maxTokens;
      const ac = new AbortController();
      for await (const _chunk of streamChatCompletion(config, [{ role: 'user', content: 'Hi' }], [], ac.signal)) {
        // drain
      }
      assert.equal(seenMax, 32768);
    } finally {
      await new Promise<void>(resolve => cap.close(() => resolve()));
    }
  });

  it('clamps max_tokens to a 32k window instead of sending 32768 or 262144', async () => {
    let seenMax: unknown;
    const cap = http.createServer(async (req, res) => {
      const raw = await new Promise<Buffer>((resolve, reject) => {
        const chunks: Buffer[] = [];
        req.on('data', (c: Buffer) => chunks.push(c));
        req.on('end', () => resolve(Buffer.concat(chunks)));
        req.on('error', reject);
      });
      seenMax = JSON.parse(raw.toString()).max_tokens;
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end('data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{"content":"ok"},"index":0}]}\n\ndata: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}]}\n\ndata: [DONE]\n\n');
    });
    await new Promise<void>(resolve => cap.listen(0, '127.0.0.1', () => resolve()));
    const capPort = (cap.address() as { port: number }).port;
    try {
      const config = makeConfig({
        baseUrl: `http://127.0.0.1:${capPort}/v1`,
        model: 'qwen2.5-0.5b',
        maxTokens: 262_144,
        contextWindow: 32_768,
      });
      const ac = new AbortController();
      for await (const _chunk of streamChatCompletion(config, [{ role: 'user', content: 'Hi' }], [], ac.signal)) {
        // drain
      }
      const promptTokens = estimateTokens('Hi');
      const expected = fitOutputTokens(262_144, 32_768, promptTokens, 'qwen2.5-0.5b');
      assert.equal(seenMax, expected);
      assert.ok(expected <= DEFAULT_MAX_OUTPUT_TOKENS);
    } finally {
      await new Promise<void>(resolve => cap.close(() => resolve()));
    }
  });

  it('shrinks max_tokens when the prompt already fills the window', async () => {
    let seenMax: unknown;
    const cap = http.createServer(async (req, res) => {
      const raw = await new Promise<Buffer>((resolve, reject) => {
        const chunks: Buffer[] = [];
        req.on('data', (c: Buffer) => chunks.push(c));
        req.on('end', () => resolve(Buffer.concat(chunks)));
        req.on('error', reject);
      });
      seenMax = JSON.parse(raw.toString()).max_tokens;
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end('data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{"content":"ok"},"index":0}]}\n\ndata: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}]}\n\ndata: [DONE]\n\n');
    });
    await new Promise<void>(resolve => cap.listen(0, '127.0.0.1', () => resolve()));
    const capPort = (cap.address() as { port: number }).port;
    const prompt = 'p'.repeat(20_000);
    try {
      const config = makeConfig({
        baseUrl: `http://127.0.0.1:${capPort}/v1`,
        model: 'test-model',
        maxTokens: 32_768,
        contextWindow: 8_192,
      });
      const ac = new AbortController();
      for await (const _chunk of streamChatCompletion(config, [{ role: 'user', content: prompt }], [], ac.signal)) {
        // drain
      }
      const fitted = fitOutputTokens(32_768, 8_192, estimateTokens(prompt));
      const ignoredPrompt = fitOutputTokens(32_768, 8_192, 0);
      assert.equal(seenMax, fitted);
      assert.ok(fitted < ignoredPrompt);
    } finally {
      await new Promise<void>(resolve => cap.close(() => resolve()));
    }
  });
});

// ---------------------------------------------------------------------------
// streamChatCompletion - tool calls via mock server
// ---------------------------------------------------------------------------
describe('streamChatCompletion - tool calls via AI SDK', () => {
  let server: http.Server;
  let port: number;

  before(async () => {
    server = http.createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) {
        chunks.push(chunk as Buffer);
      }

      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });

      const sseLines = [
        'data: {"id":"chatcmpl-2","object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"file_read","arguments":""}}]},"index":0}]}',
        'data: {"id":"chatcmpl-2","object":"chat.completion.chunk","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\\"file_path\\":"}}]},"index":0}]}',
        'data: {"id":"chatcmpl-2","object":"chat.completion.chunk","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\\"/tmp/test.txt\\"}"}}]},"index":0}]}',
        'data: {"id":"chatcmpl-2","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"tool_calls","index":0}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}',
        'data: [DONE]',
      ];

      for (const line of sseLines) {
        res.write(line + '\n\n');
      }
      res.end();
    });

    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });
    port = (server.address() as { port: number }).port;
  });

  after(() => {
    server.close();
  });

  it('accumulates tool call deltas from mock server', async () => {
    const config = makeConfig({
      baseUrl: `http://127.0.0.1:${port}/v1`,
      model: 'test-model',
    });
    const messages: Message[] = [{ role: 'user', content: 'Read file' }];
    const ac = new AbortController();

    const chunks = [];
    for await (const chunk of streamChatCompletion(config, messages, [], ac.signal)) {
      chunks.push(chunk);
    }

    const toolCallChunks = chunks.filter(c => c.type === 'tool_call_delta');
    assert.ok(toolCallChunks.length >= 1, `Expected at least 1 tool_call_delta, got ${toolCallChunks.length}`);

    // At least one chunk should have the tool name
    const hasName = toolCallChunks.some(c => c.toolCall?.function?.name === 'file_read');
    assert.ok(hasName, 'Should have a tool_call_delta with name file_read');

    // At least one chunk should have the tool call id
    const hasId = toolCallChunks.some(c => c.toolCall?.id === 'call_1');
    assert.ok(hasId, 'Should have a tool_call_delta with id call_1');
  });
});

// ---------------------------------------------------------------------------
// streamChatCompletion - error handling
// ---------------------------------------------------------------------------
describe('streamChatCompletion - error handling via AI SDK', () => {
  it('handles non-200 responses', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end('{"error":{"message":"Internal server error","type":"server_error"}}');
    });

    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });
    const port = (server.address() as { port: number }).port;

    try {
      const config = makeConfig({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        model: 'test-model',
      });
      const messages: Message[] = [{ role: 'user', content: 'Hi' }];
      const ac = new AbortController();

      const chunks = [];
      for await (const chunk of streamChatCompletion(config, messages, [], ac.signal)) {
        chunks.push(chunk);
      }

      assert.equal(chunks.length, 1);
      assert.equal(chunks[0].type, 'error');
      assert.ok(chunks[0].error!.includes('500') || chunks[0].error!.includes('server'),
        `Error should mention 500 or server, got: ${chunks[0].error}`);
    } finally {
      server.close();
    }
  });

  it('handles 401 unauthorized', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(401, { 'Content-Type': 'application/json' });
      res.end('{"error":{"message":"Unauthorized","type":"auth_error"}}');
    });

    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });
    const port = (server.address() as { port: number }).port;

    try {
      const config = makeConfig({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        model: 'test-model',
      });
      const messages: Message[] = [{ role: 'user', content: 'Hi' }];
      const ac = new AbortController();

      const chunks = [];
      for await (const chunk of streamChatCompletion(config, messages, [], ac.signal)) {
        chunks.push(chunk);
      }

      assert.equal(chunks[0].type, 'error');
      assert.ok(chunks[0].error!.includes('401') || chunks[0].error!.includes('auth') || chunks[0].error!.includes('Unauthorized'),
        `Error should mention 401 or auth, got: ${chunks[0].error}`);
    } finally {
      server.close();
    }
  });
});

// ---------------------------------------------------------------------------
// streamChatCompletion - abort signal
// ---------------------------------------------------------------------------
describe('streamChatCompletion - abort signal', () => {
  it('completes without streaming content when abort signal is already set', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.write('data: {"id":"chatcmpl-x","object":"chat.completion.chunk","choices":[{"delta":{"content":"x"},"index":0}]}\n\n');
      res.write('data: [DONE]\n\n');
      res.end();
    });

    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });
    const port = (server.address() as { port: number }).port;

    try {
      const config = makeConfig({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        model: 'test-model',
      });
      const messages: Message[] = [{ role: 'user', content: 'Hi' }];
      const ac = new AbortController();
      ac.abort();

      // With the AI SDK, a pre-aborted signal should either:
      // 1. Yield an error chunk with 'abort' in the message, or
      // 2. Complete immediately without streaming content, or
      // 3. Throw an abort error
      let gotAbortOrDone = false;
      let gotContent = false;
      try {
        for await (const chunk of streamChatCompletion(config, messages, [], ac.signal)) {
          if (chunk.type === 'error') {
            gotAbortOrDone = true;
          }
          if (chunk.type === 'done') {
            gotAbortOrDone = true;
          }
          if (chunk.type === 'content_delta') {
            gotContent = true;
          }
        }
      } catch (err) {
        gotAbortOrDone = true;
      }

      assert.ok(gotAbortOrDone, 'Should either get an error/done chunk or throw when signal is aborted');
      assert.ok(!gotContent, 'Should not receive content when signal is already aborted');
    } finally {
      server.close();
    }
  });
});

// ---------------------------------------------------------------------------
// buildThinkingOptions parameter format validation
// ---------------------------------------------------------------------------
describe('buildThinkingOptions format matches SDK expectations', () => {
  before(() => {
    const base = {
      reasoning: true, defaultThinkingLevel: 'medium' as const, supportsAdaptiveThinking: false,
      requiresTemperatureOne: false, temperatureMustBeUnset: false, maxThinkingBudget: 127_999,
    };
    replaceInstalledModelFacts({
      'claude-opus-4-8': { provider: 'anthropic', capabilities: { ...base, supportsAdaptiveThinking: true, supportsMaxReasoningEffort: true } },
      'o3': { provider: 'openai', capabilities: base },
    });
  });

  it('Anthropic thinking output matches @ai-sdk/anthropic providerOptions schema', () => {
    // Adaptive thinking is the forward-compatible shape (ui#17): the model decides depth,
    // `effort` is the only knob — so this never needs per-model-version changes again, and
    // it is exactly what the installed @ai-sdk/anthropic thinking schema accepts
    // ({ type: 'adaptive' } + sibling `effort`). The legacy { type:'enabled', budget_tokens }
    // shape 400s on Opus 4.7/4.8, so it must not be produced for any adaptive model. Use an
    // adaptive-capable model (4.6+); pre-4.6 Claude 4.x uses the legacy budget shape instead (ui#24).
    const result = buildThinkingOptions('claude-opus-4-8', { enabled: true, level: 'max', budgetTokens: 128000 });
    const po = result.providerOptions as Record<string, any>;
    assert.ok(po, 'must return providerOptions');
    assert.ok(po.anthropic, 'must have anthropic namespace');
    assert.ok(po.anthropic.thinking, 'must have thinking config');
    assert.equal(po.anthropic.thinking.type, 'adaptive', 'type must be "adaptive"');
    assert.equal(po.anthropic.effort, 'max', 'effort is the depth control (sibling of thinking)');
    assert.equal(po.anthropic.thinking.budgetTokens, undefined, 'must NOT send budgetTokens (400s on 4.7/4.8)');
    assert.notEqual(po.anthropic.thinking.type, 'enabled', 'must NOT use the legacy enabled shape');
    assert.ok(!('experimental_thinking' in result), 'must NOT use deprecated experimental_thinking key');
    assert.ok(!('enabled' in po.anthropic.thinking), 'must NOT use boolean enabled (old format)');
  });

  it('OpenAI thinking output matches @ai-sdk/openai providerOptions schema', () => {
    const result = buildThinkingOptions('o3', { enabled: true, level: 'high' });
    const po = result.providerOptions as Record<string, any>;
    assert.ok(po, 'must return providerOptions');
    assert.ok(po.openai, 'must have openai namespace');
    assert.equal(typeof po.openai.reasoningEffort, 'string', 'reasoningEffort must be a string');
    const validEfforts = ['low', 'medium', 'high'];
    assert.ok(validEfforts.includes(po.openai.reasoningEffort),
      `reasoningEffort must be one of ${validEfforts.join(', ')}`);
  });

  it('Google thinking output matches @ai-sdk/google providerOptions schema', () => {
    const result = buildThinkingOptions('gemini-2.5-pro', { enabled: true, level: 'high' });
    const po = result.providerOptions as Record<string, any>;
    assert.ok(po, 'must return providerOptions');
    assert.ok(po.google, 'must have google namespace');
    assert.ok(po.google.thinkingConfig, 'must have thinkingConfig');
    assert.equal(typeof po.google.thinkingConfig.thinkingBudget, 'number', 'thinkingBudget must be a number');
    assert.equal(po.google.thinkingConfig.includeThoughts, true, 'includeThoughts must be true');
  });

  it('no provider uses deprecated top-level SDK parameters', () => {
    const cases = [
      { model: 'claude-opus-4', level: 'max' as const },
      { model: 'claude-opus-4-6', level: 'max' as const },
      { model: 'claude-sonnet-4', level: 'high' as const },
      { model: 'o1', level: 'medium' as const },
      { model: 'o3', level: 'high' as const },
      { model: 'gemini-2.5-pro', level: 'high' as const },
      { model: 'gemini-2.5-flash', level: 'medium' as const },
    ];
    const deprecated = ['experimental_thinking', 'experimental_providerMetadata'];
    for (const { model, level } of cases) {
      const result = buildThinkingOptions(model, { enabled: true, level });
      for (const key of deprecated) {
        assert.ok(!(key in result), `${model}: must NOT use deprecated key '${key}'`);
      }
    }
  });
});

// ---------------------------------------------------------------------------
// extractReasoningTokens
// ---------------------------------------------------------------------------
describe('extractReasoningTokens', () => {
  it('returns 0 for null/undefined/non-objects', () => {
    assert.equal(extractReasoningTokens(null), 0);
    assert.equal(extractReasoningTokens(undefined), 0);
    assert.equal(extractReasoningTokens('nope'), 0);
    assert.equal(extractReasoningTokens(12), 0);
  });

  it('reads usage.reasoningTokens', () => {
    assert.equal(extractReasoningTokens({ reasoningTokens: 4096 }), 4096);
  });

  it('clamps negative reasoningTokens to 0', () => {
    assert.equal(extractReasoningTokens({ reasoningTokens: -10 }), 0);
  });

  it('reads outputTokenDetails.reasoningTokens when top-level is absent', () => {
    assert.equal(extractReasoningTokens({ outputTokenDetails: { reasoningTokens: 2048 } }), 2048);
  });

  it('reads raw.completion_tokens_details.reasoning_tokens (vLLM/OpenAI shape)', () => {
    assert.equal(extractReasoningTokens({
      raw: { completion_tokens_details: { reasoning_tokens: 1024 } },
    }), 1024);
  });

  it('reads raw.reasoning_tokens', () => {
    assert.equal(extractReasoningTokens({ raw: { reasoning_tokens: 512 } }), 512);
  });

  it('prefers top-level reasoningTokens over nested fields', () => {
    assert.equal(extractReasoningTokens({
      reasoningTokens: 100,
      outputTokenDetails: { reasoningTokens: 999 },
      raw: { reasoning_tokens: 888 },
    }), 100);
  });

  it('returns 0 when no reasoning fields are present', () => {
    assert.equal(extractReasoningTokens({ inputTokens: 10, outputTokens: 20 }), 0);
    assert.equal(extractReasoningTokens({ outputTokenDetails: {} }), 0);
    assert.equal(extractReasoningTokens({ raw: {} }), 0);
    assert.equal(extractReasoningTokens({ raw: { completion_tokens_details: {} } }), 0);
  });

  it('ignores non-numeric reasoning fields', () => {
    assert.equal(extractReasoningTokens({ reasoningTokens: 'lots' }), 0);
    assert.equal(extractReasoningTokens({ outputTokenDetails: { reasoningTokens: 'x' } }), 0);
    assert.equal(extractReasoningTokens({ raw: { reasoning_tokens: 'x' } }), 0);
    assert.equal(extractReasoningTokens({ raw: { completion_tokens_details: { reasoning_tokens: 'x' } } }), 0);
  });

  it('falls through a zero top-level value to nested fields', () => {
    assert.equal(extractReasoningTokens({
      reasoningTokens: 0,
      outputTokenDetails: { reasoningTokens: 777 },
    }), 777);
  });

  it('falls through empty outputTokenDetails to raw completion_tokens_details', () => {
    assert.equal(extractReasoningTokens({
      outputTokenDetails: { reasoningTokens: 0 },
      raw: { completion_tokens_details: { reasoning_tokens: 321 } },
    }), 321);
  });

  it('ignores non-object nested containers', () => {
    assert.equal(extractReasoningTokens({ outputTokenDetails: 'nope' }), 0);
    assert.equal(extractReasoningTokens({ raw: 'nope' }), 0);
    assert.equal(extractReasoningTokens({ raw: { completion_tokens_details: 'nope' } }), 0);
    assert.equal(extractReasoningTokens({ outputTokenDetails: null }), 0);
  });
});

describe('resolveContextWindow', () => {
  it('keeps an explicit window without calling the server', async () => {
    const window = await resolveContextWindow({
      baseUrl: 'http://127.0.0.1:1/v1',
      apiKey: 'x',
      model: 'gpt-4o',
      contextWindow: 4096,
    });
    assert.equal(window, 4096);
  });

  it('prefers max_model_len over the model table', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        data: [{ id: 'claude-opus-5-5', max_model_len: 32_768 }],
      }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'claude-opus-5-5',
        provider: 'openai',
      };
      assert.equal(await fetchAdvertisedContextWindow(config), 32_768);
      assert.equal(await resolveContextWindow(config), 32_768);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the proprietary table when /models has no length', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'gpt-6-astra', object: 'model' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'gpt-6-astra',
        provider: 'openai',
      };
      assert.equal(await fetchAdvertisedContextWindow(config), undefined);
      assert.equal(await resolveContextWindow(config), 128_000);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('reads Anthropic max_input_tokens and ignores the completion cap', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      assert.equal(req.headers['x-api-key'], 'ant-key');
      assert.equal(req.headers['anthropic-version'], '2023-06-01');
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        data: [{ id: 'claude-sonnet-4-6', max_input_tokens: 32_000, max_tokens: 8192 }],
      }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/anthropic.com/v1`,
        apiKey: 'ant-key',
        model: 'claude-sonnet-4-6',
        provider: 'anthropic',
      };
      assert.equal(await resolveContextWindow(config), 32_000);
      assert.equal(await fetchAdvertisedContextWindow(config), 32_000);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('reads Gemini inputTokenLimit from the configured host', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      assert.equal(req.headers['x-goog-api-key'], 'g-key');
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        models: [{ name: 'models/gemini-2.5-pro', inputTokenLimit: 65_536 }],
      }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/generativelanguage.googleapis.com/v1beta`,
        apiKey: 'g-key',
        model: 'gemini-2.5-pro',
        provider: 'google',
      };
      assert.equal(await resolveContextWindow(config), 65_536);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('keeps a Gemini list URL that already ends in /models', async () => {
    const seen: string[] = [];
    const server = http.createServer(async (req, res) => {
      seen.push(req.url ?? '');
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        models: [{ name: 'models/gemini-2.5-flash', inputTokenLimit: 77_000 }],
      }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/generativelanguage.googleapis.com/v1beta/models`,
        apiKey: 'g-key',
        model: 'gemini-2.5-flash',
        provider: 'google',
      };
      assert.equal(await resolveContextWindow(config), 77_000);
      assert.ok(seen.some(url => url.endsWith('/models') && !url.endsWith('/models/models')));
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the table when the models endpoint fails', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(500, { 'Content-Type': 'text/plain' });
      res.end('no');
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/v1/models`,
        apiKey: 'test',
        model: 'grok-4.7',
        provider: 'openai',
      };
      assert.equal(await resolveContextWindow(config), 128_000);
      assert.equal(await fetchAdvertisedContextWindow({ ...config, model: '' }), undefined);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the table when the models payload is not JSON', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('not-json');
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: '',
        model: 'grok-4.3',
        provider: 'openai',
      };
      assert.equal(await resolveContextWindow(config), 128_000);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('asks the official list URL when the provider has no base URL', async () => {
    const original = globalThis.fetch;
    const seen: string[] = [];
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const target = String(url);
      if (!target.startsWith('https://api.anthropic.com') && !target.startsWith('https://generativelanguage.googleapis.com')) {
        return original(url, init);
      }
      seen.push(target);
      const anthropic = target.includes('anthropic');
      const body = anthropic
        ? { data: [{ id: 'claude-opus-4-20250514', max_input_tokens: 111_000 }] }
        : { models: [{ name: 'models/gemini-2.5-pro', inputTokenLimit: 222_000 }] };
      return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } });
    }) as typeof fetch;
    try {
      assert.equal(await resolveContextWindow({
        provider: 'anthropic', apiKey: 'ant-official', model: 'claude-opus-4-20250514', baseUrl: '',
      }), 111_000);
      assert.equal(await resolveContextWindow({
        provider: 'google', apiKey: 'g-official', model: 'gemini-2.5-pro', baseUrl: '',
      }), 222_000);
      assert.ok(seen.some(url => url === 'https://api.anthropic.com/v1/models'));
      assert.ok(seen.some(url => url === 'https://generativelanguage.googleapis.com/v1beta/models'));
    } finally {
      globalThis.fetch = original;
    }
  });

  it('uses the table when there is no endpoint to ask', async () => {
    assert.equal(await resolveContextWindow({
      apiKey: 'x', model: 'gpt-4o', baseUrl: '', contextWindow: 0,
    }), 128_000);
  });

  it('uses the 128k default when the server and the table both miss', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'brand-new-model', object: 'model' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'brand-new-model',
        provider: 'openai',
      };
      assert.equal(await resolveContextWindow(config), 128_000);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('keeps an explicit window and does not call the hub', async () => {
    const hits = { n: 0 };
    const server = http.createServer(async (req, res) => {
      hits.n += 1;
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ max_position_embeddings: 999_999 }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'Qwen/Qwen2.5-0.5B-Instruct',
        contextWindow: 4096,
      }), 4096);
      assert.equal(hits.n, 0);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('prefers /models over a longer Hugging Face card', async () => {
    const hits = { n: 0 };
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/')) {
        hits.n += 1;
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ max_position_embeddings: 999_999 }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'Qwen/Qwen2.5-7B-Instruct', max_model_len: 32_000 }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    const savedToken = process.env.HF_TOKEN;
    delete process.env.HF_TOKEN;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'sk-not-a-hub-key',
        model: 'Qwen/Qwen2.5-7B-Instruct',
        provider: 'openai',
      }), 32_000);
      assert.equal(hits.n, 0);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      if (savedToken === undefined) delete process.env.HF_TOKEN;
      else process.env.HF_TOKEN = savedToken;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the longer card length when /models omits one', async () => {
    const seenAuth: Array<string | undefined> = [];
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/tokenizer_config.json')) {
        seenAuth.push(req.headers.authorization);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ model_max_length: 1e30 }));
        return;
      }
      if (req.url?.includes('/resolve/main/config.json')) {
        seenAuth.push(req.headers.authorization);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ max_position_embeddings: 32_768, sliding_window: 131_072 }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'Qwen/Qwen2.5-0.5B-Instruct', object: 'model' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    const savedToken = process.env.HF_TOKEN;
    delete process.env.HF_TOKEN;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'hf_test_token',
        model: 'Qwen/Qwen2.5-0.5B-Instruct',
        provider: 'huggingface',
      };
      assert.equal(await resolveContextWindow(config), 131_072);
      assert.equal(await fetchHuggingFaceContextWindow('Qwen/Qwen2.5-0.5B-Instruct', config), 131_072);
      assert.ok(seenAuth.every(header => header === 'Bearer hf_test_token'));
      assert.equal(seenAuth.length, 2);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      if (savedToken === undefined) delete process.env.HF_TOKEN;
      else process.env.HF_TOKEN = savedToken;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('lets a tokenizer length raise a short config', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('tokenizer_config.json')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ model_max_length: 65_536 }));
        return;
      }
      if (req.url?.includes('config.json')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ max_position_embeddings: 8192 }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'org/wider-than-config' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'org/wider-than-config',
        provider: 'openai',
      }), 65_536);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('resolves a vLLM alias from the single served repo card', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/')) {
        res.writeHead(req.url.includes('config.json') ? 200 : 404, { 'Content-Type': 'application/json' });
        res.end(req.url.includes('config.json')
          ? JSON.stringify({ max_position_embeddings: 50_000 })
          : '{}');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'Qwen/Qwen2.5-0.5B-Instruct' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'plain-hub-key',
        model: 'served-alias',
        provider: 'huggingface',
      }), 50_000);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('does not search the hub for a bare id in a multi-model catalog', async () => {
    const hits = { n: 0 };
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/')) {
        hits.n += 1;
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ max_position_embeddings: 999_999 }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'gpt-4o' }, { id: 'org/secret' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'gpt-4o',
        provider: 'openai',
      }), 128_000);
      assert.equal(hits.n, 0);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the table when the hub has no card', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/')) {
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end('{"error":"not found"}');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'Qwen/Qwen2.5-0.5B-Instruct' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'Qwen/Qwen2.5-0.5B-Instruct',
        provider: 'openai',
      }), 128_000);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the table when the hub payload is not JSON', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('not-json');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'org/brand-new-model' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'org/brand-new-model',
        provider: 'openai',
      }), 128_000);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the table when the hub is unreachable', async () => {
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = 'http://127.0.0.1:1';
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: 'http://127.0.0.1:1/v1',
        apiKey: 'test',
        model: 'Qwen/Qwen2.5-0.5B-Instruct',
        provider: 'openai',
      }), 128_000);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
    }
  });

  it('uses the table for an empty model id without calling the hub', async () => {
    assert.equal(await resolveContextWindow({
      apiKey: 'x', model: '', baseUrl: 'http://127.0.0.1:1/v1', contextWindow: Number.NaN,
    }), 128_000);
  });

  it('sends HF_TOKEN when the api key is not a hub key', async () => {
    const auths: Array<string | undefined> = [];
    const urls: string[] = [];
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/')) {
        auths.push(req.headers.authorization);
        urls.push(req.url);
        res.writeHead(req.url.includes('config.json') ? 200 : 404);
        res.end(req.url.includes('config.json') ? JSON.stringify({ max_position_embeddings: 70_000 }) : '{}');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'org/token-probe' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    const savedToken = process.env.HF_TOKEN;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}/`;
    process.env.HF_TOKEN = 'hf_from_env';
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'sk-not-hub',
        model: 'org/token-probe',
        provider: 'openai',
      }), 70_000);
      assert.ok(auths.includes('Bearer hf_from_env'));
      assert.ok(urls.every(url => !url.startsWith('//')));
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      if (savedToken === undefined) delete process.env.HF_TOKEN;
      else process.env.HF_TOKEN = savedToken;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('prefers an hf_ api key over HF_TOKEN and skips a non-hub key', async () => {
    const direct: Array<string | undefined> = [];
    const plain: Array<string | undefined> = [];
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      const bucket = req.url?.includes('org/direct') ? direct : plain;
      if (req.url?.includes('/resolve/main/')) {
        bucket.push(req.headers.authorization);
        const encoded = req.url.includes('foo%40bar') || req.url.includes('foo@bar');
        const window = req.url?.includes('org/direct') ? 81_000 : encoded ? 4_242 : undefined;
        res.writeHead(window ? 200 : 404, { 'Content-Type': 'application/json' });
        res.end(window && req.url?.includes('config.json')
          ? JSON.stringify({ max_position_embeddings: window })
          : '{}');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'org/plain' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    const savedToken = process.env.HF_TOKEN;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    process.env.HF_TOKEN = 'hf_from_env';
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'hf_direct',
        model: 'org/direct',
        provider: 'openai',
      }), 81_000);
      assert.ok(direct.every(header => header === 'Bearer hf_direct'));
      delete process.env.HF_TOKEN;
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'sk-plain',
        model: 'org/foo@bar',
        provider: 'openai',
      }), 4_242);
      assert.ok(plain.every(header => header === undefined));
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      if (savedToken === undefined) delete process.env.HF_TOKEN;
      else process.env.HF_TOKEN = savedToken;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('uses the next served repo when the requested card is missing', async () => {
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/config.json') && req.url.includes('org/found')) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ max_position_embeddings: 180_000 }));
        return;
      }
      if (req.url?.includes('/resolve/main/')) {
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end('{}');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'org/found' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'org/missing',
        provider: 'openai',
      }), 180_000);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('asks huggingface.co when no hub endpoint is configured', async () => {
    const savedEndpoint = process.env.HF_ENDPOINT;
    delete process.env.HF_ENDPOINT;
    const original = globalThis.fetch;
    const seen: string[] = [];
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      const target = String(url);
      if (!target.startsWith('https://huggingface.co/')) return original(url, init);
      seen.push(target);
      const body = target.endsWith('/config.json')
        ? { max_position_embeddings: 222_000 }
        : { model_max_length: 1e30 };
      return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } });
    }) as typeof fetch;
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'org/default-probe' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      assert.equal(await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'test',
        model: 'org/default-probe',
        provider: 'openai',
      }), 222_000);
      assert.ok(seen.includes('https://huggingface.co/org/default-probe/resolve/main/config.json'));
      assert.ok(seen.includes('https://huggingface.co/org/default-probe/resolve/main/tokenizer_config.json'));
    } finally {
      globalThis.fetch = original;
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('does not keep a failed /models probe', async () => {
    let calls = 0;
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      calls += 1;
      if (calls === 1) {
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end('{}');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'brand-new-retry-model', max_model_len: 32_000 }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    const savedToken = process.env.HF_TOKEN;
    delete process.env.HF_TOKEN;
    process.env.HF_ENDPOINT = 'http://127.0.0.1:1';
    try {
      const config: ProviderConfig = {
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'sk-retry',
        model: 'brand-new-retry-model',
        provider: 'openai',
      };
      const first = await resolveContextWindow(config);
      const second = await resolveContextWindow(config);
      assert.notEqual(first, 32_000);
      assert.equal(second, 32_000);
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      if (savedToken === undefined) delete process.env.HF_TOKEN;
      else process.env.HF_TOKEN = savedToken;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('does not send an sk- key to the hub for a huggingface provider', async () => {
    const seenAuth: Array<string | undefined> = [];
    const server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      if (req.url?.includes('/resolve/main/')) {
        seenAuth.push(req.headers.authorization);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ max_position_embeddings: 4096 }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'org/sk-probe', object: 'model' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const port = (server.address() as { port: number }).port;
    const savedEndpoint = process.env.HF_ENDPOINT;
    const savedToken = process.env.HF_TOKEN;
    delete process.env.HF_TOKEN;
    process.env.HF_ENDPOINT = `http://127.0.0.1:${port}`;
    try {
      await resolveContextWindow({
        baseUrl: `http://127.0.0.1:${port}/v1`,
        apiKey: 'sk-local',
        model: 'org/sk-probe',
        provider: 'huggingface',
      });
      assert.ok(seenAuth.length > 0);
      assert.ok(seenAuth.every(header => header === undefined || !header.includes('sk-')));
    } finally {
      if (savedEndpoint === undefined) delete process.env.HF_ENDPOINT;
      else process.env.HF_ENDPOINT = savedEndpoint;
      if (savedToken === undefined) delete process.env.HF_TOKEN;
      else process.env.HF_TOKEN = savedToken;
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });
});


describe('buildAnthropicCacheControl', () => {
  it('returns a 1h ttl when cacheTtl is 1h, plain ephemeral otherwise', () => {
    assert.deepEqual(buildAnthropicCacheControl('1h'), { type: 'ephemeral', ttl: '1h' });
    assert.deepEqual(buildAnthropicCacheControl('5m'), { type: 'ephemeral' });
    assert.deepEqual(buildAnthropicCacheControl(undefined), { type: 'ephemeral' });
  });
});

// ---------------------------------------------------------------------------
// resolveCacheTtl (L4) — configurable DEFAULT prompt-cache TTL
// ---------------------------------------------------------------------------
describe('resolveCacheTtl', () => {
  it('returns an explicit per-request cacheTtl verbatim (env never overrides it)', () => {
    assert.equal(resolveCacheTtl('5m', { [PROMPT_CACHE_TTL_ENV]: '1h' }), '5m');
    assert.equal(resolveCacheTtl('1h', { [PROMPT_CACHE_TTL_ENV]: '5m' }), '1h');
    assert.equal(resolveCacheTtl('1h', {}), '1h');
  });

  it('falls back to the env DEFAULT only when config is unset', () => {
    assert.equal(resolveCacheTtl(undefined, { [PROMPT_CACHE_TTL_ENV]: '1h' }), '1h');
    assert.equal(resolveCacheTtl(undefined, { [PROMPT_CACHE_TTL_ENV]: '5m' }), '5m');
    assert.equal(resolveCacheTtl(undefined, { [PROMPT_CACHE_TTL_ENV]: ' 1h ' }), '1h'); // trimmed
  });

  it('ignores a junk/empty env value and preserves the 5m default (undefined)', () => {
    assert.equal(resolveCacheTtl(undefined, {}), undefined);
    assert.equal(resolveCacheTtl(undefined, { [PROMPT_CACHE_TTL_ENV]: '' }), undefined);
    assert.equal(resolveCacheTtl(undefined, { [PROMPT_CACHE_TTL_ENV]: '2h' }), undefined);
    assert.equal(resolveCacheTtl(undefined, { [PROMPT_CACHE_TTL_ENV]: 'forever' }), undefined);
  });
});

// ---------------------------------------------------------------------------
// L4 integration — streamChatCompletionWithRetry applies the env DEFAULT TTL to
// the config it hands the underlying stream, once, before the retry loop.
// ---------------------------------------------------------------------------
describe('streamChatCompletionWithRetry — default prompt-cache TTL (L4)', () => {
  const baseConfig: ProviderConfig = { baseUrl: 'http://localhost:1', apiKey: 'k', model: 'claude-x' };
  const msgs: Message[] = [{ role: 'user', content: 'hi' }];

  async function drain(gen: AsyncGenerator<StreamChunk>): Promise<StreamChunk[]> {
    const out: StreamChunk[] = [];
    for await (const c of gen) out.push(c);
    return out;
  }

  it('injects AMI_PROMPT_CACHE_TTL as the cacheTtl seen by the stream when config is unset', async () => {
    const prev = process.env[PROMPT_CACHE_TTL_ENV];
    process.env[PROMPT_CACHE_TTL_ENV] = '1h';
    try {
      const seen: Array<'5m' | '1h' | undefined> = [];
      const streamImpl = (async function* (cfg: ProviderConfig): AsyncGenerator<StreamChunk> {
        seen.push(cfg.cacheTtl);
        yield { type: 'done', finishReason: 'stop' };
      }) as unknown as typeof streamChatCompletion;

      await drain(streamChatCompletionWithRetry(baseConfig, msgs, [], new AbortController().signal, { streamImpl }));
      assert.deepEqual(seen, ['1h']); // RED without the resolveCacheTtl wiring: would be [undefined]
    } finally {
      if (prev === undefined) delete process.env[PROMPT_CACHE_TTL_ENV];
      else process.env[PROMPT_CACHE_TTL_ENV] = prev;
    }
  });

  it('lets an explicit config.cacheTtl win over the env default', async () => {
    const prev = process.env[PROMPT_CACHE_TTL_ENV];
    process.env[PROMPT_CACHE_TTL_ENV] = '1h';
    try {
      const seen: Array<'5m' | '1h' | undefined> = [];
      const streamImpl = (async function* (cfg: ProviderConfig): AsyncGenerator<StreamChunk> {
        seen.push(cfg.cacheTtl);
        yield { type: 'done', finishReason: 'stop' };
      }) as unknown as typeof streamChatCompletion;

      await drain(streamChatCompletionWithRetry(
        { ...baseConfig, cacheTtl: '5m' }, msgs, [], new AbortController().signal, { streamImpl },
      ));
      assert.deepEqual(seen, ['5m']);
    } finally {
      if (prev === undefined) delete process.env[PROMPT_CACHE_TTL_ENV];
      else process.env[PROMPT_CACHE_TTL_ENV] = prev;
    }
  });

  it('does not re-apply the env default after a gateway-rejection clears cacheTtl', async () => {
    // Guards the decision to resolve the default in the retry wrapper (once,
    // before the loop) rather than in streamChatCompletion: otherwise the
    // gateway-rejection recovery (which drops the extended-cache beta by clearing
    // cacheTtl) would be re-defaulted to '1h' on retry and loop forever.
    const prev = process.env[PROMPT_CACHE_TTL_ENV];
    process.env[PROMPT_CACHE_TTL_ENV] = '1h';
    try {
      const seen: Array<'5m' | '1h' | undefined> = [];
      let call = 0;
      const streamImpl = (async function* (cfg: ProviderConfig): AsyncGenerator<StreamChunk> {
        seen.push(cfg.cacheTtl);
        if (call++ === 0) {
          yield { type: 'error', error: 'HTTP 400: unknown beta: extended-cache-ttl-2025-04-11' };
          return;
        }
        yield { type: 'done', finishReason: 'stop' };
      }) as unknown as typeof streamChatCompletion;

      await drain(streamChatCompletionWithRetry(
        baseConfig, msgs, [], new AbortController().signal, { streamImpl, baseDelayMs: 0 },
      ));
      // First attempt sees the env default; after the gateway recovery clears it,
      // the retry sees undefined — NOT re-defaulted back to '1h'.
      assert.deepEqual(seen, ['1h', undefined]);
    } finally {
      if (prev === undefined) delete process.env[PROMPT_CACHE_TTL_ENV];
      else process.env[PROMPT_CACHE_TTL_ENV] = prev;
    }
  });
});

// ---------------------------------------------------------------------------
// buildRepairToolCall
// ---------------------------------------------------------------------------
describe('buildRepairToolCall', () => {
  const tools: ToolDefinition[] = [
    makeMockTool('file_read', 'Read a file'),
    makeMockTool('file_edit', 'Edit a file'),
    makeMockTool('bash', 'Run a command'),
    makeMockTool('grep', 'Search files'),
    makeMockTool('glob', 'Find files'),
    makeMockTool('list_dir', 'List directory'),
    makeMockTool('web_fetch', 'Fetch a URL'),
  ];

  it('returns a function', () => {
    const repair = buildRepairToolCall(tools);
    assert.equal(typeof repair, 'function');
  });

  it('corrects read_file to file_read', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-1', toolName: 'read_file', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'file_read');
    assert.equal(result!.toolCallId, 'tc-1');
    assert.equal(result!.input, '{}');
  });

  it('corrects edit_file to file_edit', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-2', toolName: 'edit_file', input: '{"path":"a.txt"}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'file_edit');
  });

  it('corrects write_file to file_edit', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-3', toolName: 'write_file', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'file_edit');
  });

  it('corrects run_command to bash', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-4', toolName: 'run_command', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'bash');
  });

  it('corrects execute to bash', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-5', toolName: 'execute', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'bash');
  });

  it('corrects search_files to grep', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-6', toolName: 'search_files', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'grep');
  });

  it('corrects find_files to glob', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-7', toolName: 'find_files', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'glob');
  });

  it('corrects cat to file_read', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-8', toolName: 'cat', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'file_read');
  });

  it('corrects ls to list_dir', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-9', toolName: 'ls', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'list_dir');
  });

  it('corrects curl to web_fetch', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-10', toolName: 'curl', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'web_fetch');
  });

  it('corrects case-insensitive hallucinated names', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-11', toolName: 'Read_File', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'file_read');
  });

  it('returns null for unknown tool names with no correction', async () => {
    const repair = buildRepairToolCall(tools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-12', toolName: 'completely_fake_tool', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.equal(result, null);
  });

  it('returns null when target tool is not registered', async () => {
    // Only bash is registered; read_file maps to file_read which is not available
    const limitedTools: ToolDefinition[] = [makeMockTool('bash', 'Run command')];
    const repair = buildRepairToolCall(limitedTools);
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-13', toolName: 'read_file', input: '{}' };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.equal(result, null);
  });

  it('preserves input when correcting tool name', async () => {
    const repair = buildRepairToolCall(tools);
    const inputJson = '{"command":"echo hello","timeout":5000}';
    const toolCall = { type: 'tool-call' as const, toolCallId: 'tc-14', toolName: 'run_command', input: inputJson };
    const result = await repair({
      toolCall,
      tools: {} as any,
      inputSchema: async () => ({} as any),
      error: new Error() as any,
      instructions: undefined,
      system: undefined,
      messages: [],
    });
    assert.ok(result !== null);
    assert.equal(result!.toolName, 'bash');
    assert.equal(result!.input, inputJson);
    assert.equal(result!.toolCallId, 'tc-14');
  });

  it('corrects all hallucinated name mappings', async () => {
    const EXPECTED_CORRECTIONS: Record<string, string> = {
      read_file: 'file_read',
      edit_file: 'file_edit',
      write_file: 'file_edit',
      list_directory: 'list_dir',
      agentic_fetch: 'web_fetch',
      run_command: 'bash',
      execute: 'bash',
      search_files: 'grep',
      find_files: 'glob',
      search: 'grep',
      cat: 'file_read',
      ls: 'list_dir',
      find: 'glob',
      curl: 'web_fetch',
    };
    const repair = buildRepairToolCall(tools);
    for (const [hallucinated, expected] of Object.entries(EXPECTED_CORRECTIONS)) {
      const toolCall = { type: 'tool-call' as const, toolCallId: `tc-all-${hallucinated}`, toolName: hallucinated, input: '{}' };
      const result = await repair({
        toolCall,
        tools: {} as any,
        inputSchema: async () => ({} as any),
        error: new Error() as any,
        instructions: undefined,
        system: undefined,
        messages: [],
      });
      assert.ok(result !== null, `${hallucinated} should be corrected`);
      assert.equal(result!.toolName, expected, `${hallucinated} should map to ${expected}`);
    }
  });
});

// ---------------------------------------------------------------------------
// buildRequestIdHeader (L6 — client request-id for traceability)
// ---------------------------------------------------------------------------
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

describe('buildRequestIdHeader', () => {
  it('uses x-superinference-request-id as the header name', () => {
    assert.equal(REQUEST_ID_HEADER, 'x-superinference-request-id');
  });

  it('returns a uuid-shaped header when none is present', () => {
    const header = buildRequestIdHeader();
    const value = header[REQUEST_ID_HEADER];
    assert.ok(typeof value === 'string' && UUID_RE.test(value), `expected uuid, got ${value}`);
    assert.deepEqual(Object.keys(header), [REQUEST_ID_HEADER]);
  });

  it('returns a header when existing headers do not include it', () => {
    const header = buildRequestIdHeader({ 'x-other': 'v' });
    assert.ok(UUID_RE.test(header[REQUEST_ID_HEADER]!));
  });

  it('returns {} when the header is already present (no overwrite)', () => {
    const header = buildRequestIdHeader({ [REQUEST_ID_HEADER]: 'caller-set' });
    assert.deepEqual(header, {});
  });

  it('detects a present header case-insensitively', () => {
    const header = buildRequestIdHeader({ 'X-SuperInference-Request-Id': 'caller-set' });
    assert.deepEqual(header, {});
  });

  it('generates a unique id across calls', () => {
    const a = buildRequestIdHeader()[REQUEST_ID_HEADER];
    const b = buildRequestIdHeader()[REQUEST_ID_HEADER];
    assert.notEqual(a, b);
  });

  it('honors the requestIdHooks.generate seam for deterministic ids', () => {
    const original = requestIdHooks.generate;
    try {
      requestIdHooks.generate = () => 'deterministic-id';
      assert.equal(buildRequestIdHeader()[REQUEST_ID_HEADER], 'deterministic-id');
    } finally {
      requestIdHooks.generate = original;
    }
  });
});

describe('request-id header is wired into the outgoing request path', () => {
  it('sends x-superinference-request-id on the wire (and does not overwrite a caller value)', async () => {
    const seen: Array<string | undefined> = [];
    const cap = http.createServer((req, res) => {
      seen.push(req.headers[REQUEST_ID_HEADER] as string | undefined);
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end('data: {"id":"c","object":"chat.completion.chunk","choices":[{"delta":{"content":"ok"},"index":0}]}\n\ndata: {"id":"c","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}]}\n\ndata: [DONE]\n\n');
    });
    await new Promise<void>(resolve => cap.listen(0, '127.0.0.1', () => resolve()));
    const capPort = (cap.address() as { port: number }).port;
    const original = requestIdHooks.generate;
    try {
      requestIdHooks.generate = () => '11111111-2222-3333-4444-555555555555';
      // Auto-generated case.
      const cfg = makeConfig({ baseUrl: `http://127.0.0.1:${capPort}/v1`, model: 'test-model' });
      for await (const _c of streamChatCompletion(cfg, [{ role: 'user', content: 'Hi' }], [], new AbortController().signal)) {
        // drain
      }
      // Caller-set case must survive unchanged.
      const cfg2 = makeConfig({
        baseUrl: `http://127.0.0.1:${capPort}/v1`,
        model: 'test-model',
        extraHeaders: { [REQUEST_ID_HEADER]: 'caller-request-id' },
      });
      for await (const _c of streamChatCompletion(cfg2, [{ role: 'user', content: 'Hi' }], [], new AbortController().signal)) {
        // drain
      }
    } finally {
      requestIdHooks.generate = original;
      await new Promise<void>(resolve => cap.close(() => resolve()));
    }
    assert.equal(seen[0], '11111111-2222-3333-4444-555555555555', 'generated request-id must reach the wire');
    assert.equal(seen[1], 'caller-request-id', 'caller-set request-id must not be overwritten');
  });
});

describe('withDynamicBoundaryStrip (L22)', () => {
  it('strips the DYNAMIC_CONTEXT boundary from an anthropic-style body.system', async () => {
    let seen: any;
    const base = (async (_i: any, init: any) => { seen = init; return new Response('{}'); }) as any;
    const f = withDynamicBoundaryStrip(base);
    const body = JSON.stringify({ system: `STATIC${SYSTEM_PROMPT_DYNAMIC_BOUNDARY}DYNAMIC`, messages: [] });
    await f('http://x', { method: 'POST', body } as any);
    const sentSystem = JSON.parse(seen.body).system;
    assert.ok(!sentSystem.includes('---DYNAMIC_CONTEXT---'), 'boundary must be stripped');
    assert.ok(sentSystem.includes('STATIC') && sentSystem.includes('DYNAMIC'), 'content preserved');
    assert.equal(sentSystem, 'STATIC\n\nDYNAMIC');
  });
  it('strips the boundary from an openai-style system message in messages[]', async () => {
    let seen: any;
    const base = (async (_i: any, init: any) => { seen = init; return new Response('{}'); }) as any;
    const f = withDynamicBoundaryStrip(base);
    const body = JSON.stringify({ messages: [{ role: 'system', content: `A${SYSTEM_PROMPT_DYNAMIC_BOUNDARY}B` }] });
    await f('http://x', { method: 'POST', body } as any);
    const content = JSON.parse(seen.body).messages[0].content;
    assert.ok(!content.includes('---DYNAMIC_CONTEXT---'));
    assert.equal(content, 'A\n\nB');
  });
  it('is a no-op when the boundary is absent', async () => {
    let seen: any;
    const base = (async (_i: any, init: any) => { seen = init; return new Response('{}'); }) as any;
    const body = JSON.stringify({ system: 'no boundary here', messages: [] });
    await withDynamicBoundaryStrip(base)('http://x', { method: 'POST', body } as any);
    assert.equal(seen.body, body);
  });
  it('passes through a non-string body untouched', async () => {
    let seen: any;
    const base = (async (_i: any, init: any) => { seen = init; return new Response('{}'); }) as any;
    await withDynamicBoundaryStrip(base)('http://x', { method: 'GET' } as any);
    assert.equal(seen.body, undefined);
  });
});
