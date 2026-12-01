/**
 * Direct coverage of hooks-hook-manager-engine-http-run.ts (split from hooks.ts).
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { runEngineHookForManager, runHttpHookForManager } from '../src/hooks-hook-manager-engine-http-run';
import type { HookManagerEngineHttpRunHost } from '../src/hooks-hook-manager-engine-http-run';

async function noopValidateUrlSafety(): Promise<{ resolvedIP: string }> {
  return { resolvedIP: '127.0.0.1' };
}

function stubHost(over: Partial<HookManagerEngineHttpRunHost> = {}): HookManagerEngineHttpRunHost {
  return {
    _engineFactory: null,
    _providerConfig: undefined,
    _cwd: '/tmp',
    _hookEnginePermissionMode: 'ask',
    _engineHookDepth: 0,
    _httpHookPolicy: {},
    _validateUrlSafety: noopValidateUrlSafety as HookManagerEngineHttpRunHost['_validateUrlSafety'],
    _proxiedHookFetch: undefined,
    resolveHookTranscriptPath: () => undefined,
    emitHookError: () => {},
    emit: () => true,
    ...over,
  };
}

describe('hooks-hook-manager-engine-http-run', () => {
  it('runEngineHookForManager returns empty output when no engine factory is wired', async () => {
    const r = await runEngineHookForManager(
      stubHost(),
      'prompt',
      'say ok',
      'Event data',
      undefined,
      undefined,
      30_000,
      '{"event":"stop"}',
    );
    assert.deepEqual(r, { output: '' });
  });

  it('runHttpHookForManager blocks URLs outside allowedHttpHookUrls', async () => {
    const r = await runHttpHookForManager(
      stubHost({ _httpHookPolicy: { allowedHttpHookUrls: ['https://allowed.example/'] } }),
      { type: 'http', url: 'https://blocked.example/hook', onFailure: 'block' },
      '{"event":"stop"}',
    );
    assert.equal(r, 'DENY:HTTP hook failed (fail-closed)');
  });
});