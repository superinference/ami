/** A tool result that is a picture costs a picture's tokens, not the length of its base64. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { estimateToolOutputTokens, IMAGE_DOCUMENT_TOKEN_ESTIMATE } from '../src/token-estimator';
import { buildFileImagesOutput } from '../src/tools/picture-envelope';
import type { ImageContent } from '../src/types';

const picture = { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'A'.repeat(400_000) } } as ImageContent;

describe('tokens of a tool result', () => {
  it('counts pictures as pictures, with any text beside them', () => {
    assert.equal(estimateToolOutputTokens(JSON.stringify(picture)), IMAGE_DOCUMENT_TOKEN_ESTIMATE);
    const pages = estimateToolOutputTokens(buildFileImagesOutput('pdf', 'word '.repeat(100), [picture, picture]));
    assert.ok(pages > 2 * IMAGE_DOCUMENT_TOKEN_ESTIMATE && pages < 2 * IMAGE_DOCUMENT_TOKEN_ESTIMATE + 300, String(pages));
  });
  it('counts text as text', () => {
    assert.equal(estimateToolOutputTokens('a'.repeat(400)), 100);
  });
});
