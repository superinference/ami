/**
 * Gemini thinking on the wire.
 *
 * Regression: AMI sent its own thinkingBudget for every Gemini model (high 32768,
 * max = output cap − 8192 ≈ 57k). The Google SDK forwards an explicit budget
 * unchecked, while its own mapping caps Gemini 2.5 at 24576 (Flash / Flash-Lite) or
 * 32768 (Pro), and drives Gemini 3 by thinkingLevel instead of a budget. So
 * 2.5 Flash at high, 2.5 Pro at max, and every Gemini 3 request were out of range.
 * AMI now passes its level as the SDK's `reasoning` setting and lets the SDK map it;
 * an explicit user budget still passes through.
 *
 * Real requests through the native Google SDK to a local mock server; the captured
 * body is what Gemini would receive.
 */
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'node:http';
import type { AddressInfo } from 'node:net';
import { streamChatCompletion } from '../src/provider';
import type { ProviderConfig, StreamChunk, ThinkingConfig } from '../src/types';
import { syntheticModel } from './helpers/catalog-pricing';

// Ids shaped like the SDK's own Gemini families (it keys its limits off the id);
// the rows belong to the test.
const FLASH_25 = 'gemini-2.5-flash-ami-test';
const PRO_25 = 'gemini-2.5-pro-ami-test';
const GEMINI_3 = 'gemini-3.9-pro-ami-test';

let server: http.Server;
let baseUrl = '';
const bodies: Array<Record<string, any>> = []; // eslint-disable-line @typescript-eslint/no-explicit-any

before(async () => {
  for (const id of [FLASH_25, PRO_25, GEMINI_3]) {
    syntheticModel(id, 'gemini', { reasoning: true, defaultThinkingLevel: 'medium', maxThinkingBudget: 65_535, maxOutputTokens: 65_536 });
  }
  server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      bodies.push(JSON.parse(raw));
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(`data: ${JSON.stringify({
        candidates: [{ content: { role: 'model', parts: [{ text: 'ok' }] }, finishReason: 'STOP' }],
        usageMetadata: { promptTokenCount: 1, candidatesTokenCount: 1, totalTokenCount: 2 },
      })}\n\n`);
    });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1beta`;
});
after(() => server.close());

async function thinkingConfigSent(model: string, thinking: ThinkingConfig | undefined): Promise<Record<string, unknown> | undefined> {
  const config: ProviderConfig = { provider: 'google', apiKey: 'k', baseUrl, model, maxTokens: 1000, contextWindow: 1_000_000 };
  const chunks: StreamChunk[] = [];
  for await (const c of streamChatCompletion(config, [{ role: 'user', content: 'hi' }], [], new AbortController().signal, { thinking })) chunks.push(c);
  assert.ok(!chunks.some((c) => c.type === 'error'), JSON.stringify(chunks.find((c) => c.type === 'error')));
  return bodies.at(-1)?.generationConfig?.thinkingConfig;
}

describe('Gemini thinking request', () => {
  it('2.5 Flash at high stays within its 24576 budget cap', async () => {
    const tc = await thinkingConfigSent(FLASH_25, { enabled: true, level: 'high' });
    assert.equal(tc?.includeThoughts, true);
    assert.equal(typeof tc?.thinkingBudget, 'number');
    assert.ok((tc!.thinkingBudget as number) <= 24_576, `budget ${tc?.thinkingBudget}`);
  });

  it('2.5 Pro at max stays within its 32768 budget cap', async () => {
    const tc = await thinkingConfigSent(PRO_25, { enabled: true, level: 'max' });
    assert.ok((tc!.thinkingBudget as number) <= 32_768, `budget ${tc?.thinkingBudget}`);
    assert.ok((tc!.thinkingBudget as number) > 24_576, 'max still means the top of the range');
  });

  it('a lower level asks for less than a higher one', async () => {
    const low = await thinkingConfigSent(FLASH_25, { enabled: true, level: 'low' });
    const high = await thinkingConfigSent(FLASH_25, { enabled: true, level: 'high' });
    assert.ok((low!.thinkingBudget as number) < (high!.thinkingBudget as number));
  });

  it('Gemini 3 is driven by thinkingLevel, not a budget', async () => {
    const tc = await thinkingConfigSent(GEMINI_3, { enabled: true, level: 'high' });
    assert.equal(tc?.thinkingLevel, 'high');
    assert.equal(tc?.thinkingBudget, undefined);
    assert.equal(tc?.includeThoughts, true);
  });

  it('an explicit budget passes through unchanged', async () => {
    const tc = await thinkingConfigSent(FLASH_25, { enabled: true, level: 'high', budgetTokens: 2000 });
    assert.deepEqual(tc, { thinkingBudget: 2000, includeThoughts: true });
  });

  it('thinking off sends no thinking config', async () => {
    assert.equal(await thinkingConfigSent(FLASH_25, { enabled: false, level: 'off' }), undefined);
  });
});
