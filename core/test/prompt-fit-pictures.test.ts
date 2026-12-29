/** Pictures take a few thousand tokens each, not the length of their base64, when the reply's room is worked out. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';

import { promptTokensForFit } from '../src/provider-build-thinking-options';
import { fitOutputTokens } from '../src/model-capabilities';
import type { Message } from '../src/types';

const picture = { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'A'.repeat(500_000) } };
const messages = [
  { role: 'user', content: [{ type: 'text', text: 'look' }, ...Array.from({ length: 9 }, () => picture)] },
  { role: 'assistant', content: null, tool_calls: [{ id: '1', type: 'function', function: { name: 'file_read', arguments: '{}' } }] },
  { role: 'user', content: [{ type: 'tool_result', tool_use_id: '1', content: [picture] }] },
] as unknown as Message[];

describe('room for the reply beside pictures', () => {
  it('counts each picture as a picture', () => {
    const prompt = promptTokensForFit('system', messages, []);
    assert.ok(prompt >= 10 * 1_000 && prompt <= 25_000, String(prompt));
    assert.equal(fitOutputTokens(32_768, 1_000_000, prompt), 32_768);
  });
});
