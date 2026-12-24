import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { generateTitle } from '../src/title-generator';
import type { streamChatCompletion } from '../src/provider';
import type { ProviderConfig } from '../src/types';

const provider = { baseUrl: 'http://127.0.0.1:1', apiKey: 'k', model: 'm' } as ProviderConfig;
const reply = (text: string) => (async function* () {
  yield { type: 'content_delta', text } as never;
  yield { type: 'done' } as never;
}) as unknown as typeof streamChatCompletion;

describe('generateTitle markup-only input', () => {
  it('returns an empty title when the model reply and the message are both pure markup', async () => {
    const results: unknown[] = [];
    const title = await generateTitle('```', provider, undefined, reply('```'), undefined, (r) => results.push(r));
    assert.equal(title, '');
    assert.equal(results.length, 1);
  });
});
