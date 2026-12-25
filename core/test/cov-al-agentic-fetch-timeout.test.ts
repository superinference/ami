// agentic_fetch: a wall-clock timeout after some text keeps the partial result.
import { it, mock } from 'node:test';
import assert from 'node:assert/strict';
import { agenticFetchTool } from '../src/tools/agentic-fetch';
import type { ToolContext } from '../src/types';

it('timeout with partial text reports the partial results', async () => {
  mock.timers.enable({ apis: ['setTimeout'] });
  try {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    let firstSeen!: () => void;
    const seen = new Promise<void>((r) => { firstSeen = r; });
    const ctx = {
      cwd: process.cwd(),
      abortSignal: new AbortController().signal,
      _providerConfig: { baseUrl: 'http://test', apiKey: 'k', model: 'm' },
      _engineFactory: () => ({
        submit: async function* () {
          yield { type: 'text_delta', text: 'partial' };
          firstSeen();
          await gate;
          yield { type: 'text_delta', text: ' more' };
        },
        shutdown: () => {},
      }),
    } as unknown as ToolContext;
    const pending = agenticFetchTool.execute({ query: 'some topic' }, ctx);
    await seen;
    mock.timers.tick(120_000);
    release();
    const r = await pending;
    assert.match(r.output, /^partial\n\n\[Web research timed out after 120s; partial results above\.\]/);
  } finally {
    mock.timers.reset();
  }
});

it('timeout with no text reports no results', async () => {
  mock.timers.enable({ apis: ['setTimeout'] });
  try {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    let started!: () => void;
    const seen = new Promise<void>((r) => { started = r; });
    const ctx = {
      cwd: process.cwd(),
      abortSignal: new AbortController().signal,
      _providerConfig: { baseUrl: 'http://test', apiKey: 'k', model: 'm' },
      _engineFactory: () => ({
        submit: async function* () {
          started();
          await gate;
          yield { type: 'text_delta', text: 'late' };
        },
        shutdown: () => {},
      }),
    } as unknown as ToolContext;
    const pending = agenticFetchTool.execute({ query: 'another topic' }, ctx);
    await seen;
    mock.timers.tick(120_000);
    release();
    const r = await pending;
    assert.match(r.output, /timed out after 120s with no results/);
  } finally {
    mock.timers.reset();
  }
});
