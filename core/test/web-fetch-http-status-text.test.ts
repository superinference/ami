import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  parsePdfWithTimeout, filterTextByPattern, httpStatusText, summaryWindow, extensionForMimeType,
  isBinaryContentType, htmlToMarkdown, makeSecondaryModelPrompt, detectEgressBlock,
} from '../src/tools/web-fetch-http-status-text';

describe('parsePdfWithTimeout', () => {
  it('returns text and destroys the parser even when destroy throws', async () => {
    let destroyed = 0;
    const text = await parsePdfWithTimeout({ getText: async () => 'pdf', destroy: () => { destroyed++; throw new Error('x'); } }, 1000);
    assert.equal(text, 'pdf');
    assert.equal(destroyed, 1);
  });
  it('rejects past the deadline', async () => {
    let destroyed = false;
    await assert.rejects(
      parsePdfWithTimeout({ getText: () => new Promise<string>(() => {}), destroy: async () => { destroyed = true; } }, 5),
      /exceeded 5ms deadline/,
    );
    assert.equal(destroyed, true);
  });
});

describe('text helpers', () => {
  it('filterTextByPattern', () => {
    assert.deepEqual(filterTextByPattern('a1\nb\nc2', '\\d'), { text: 'a1\nc2' });
    const r = filterTextByPattern('x', '(');
    assert.ok('error' in r && r.error.startsWith('invalid filter regex "("'));
  });
  it('httpStatusText', () => {
    assert.equal(httpStatusText(404), 'Not Found');
    assert.equal(httpStatusText(999), '');
  });
  it('summaryWindow', () => {
    assert.equal(summaryWindow('short', 100), 'short');
    const s = summaryWindow('a'.repeat(5000) + 'Z', 1000);
    assert.ok(s.includes('middle omitted'));
    assert.ok(s.endsWith('Z'));
    assert.ok(summaryWindow('a'.repeat(50_000)).length <= 30_000);
    const tiny = summaryWindow('abcdefghij', 5);
    assert.ok(tiny.startsWith('abc') && tiny.includes('middle omitted'));
  });
  it('extensionForMimeType and isBinaryContentType', () => {
    assert.equal(extensionForMimeType(undefined), 'bin');
    assert.equal(extensionForMimeType('Application/PDF; q=1'), 'pdf');
    assert.equal(extensionForMimeType('x/unknown'), 'bin');
    assert.equal(isBinaryContentType(undefined), false);
    for (const t of ['text/html', 'application/ld+json', 'application/json', 'image/svg+xml', 'application/xml',
      'application/javascript; charset=utf-8', 'application/x-www-form-urlencoded', 'application/x-yaml', 'application/foo+yaml']) {
      assert.equal(isBinaryContentType(t), false, t);
    }
    assert.equal(isBinaryContentType('image/png'), true);
  });
  it('htmlToMarkdown', () => {
    const md = htmlToMarkdown('<script>x</script><style>y</style><h2> T </h2><p>a &amp; b</p><br/><a href="u">l</a><ul><li>i</li></ul><b>&lt;&gt;&quot;&#39;</b>\n\n\n\nend');
    assert.equal(md, '## T\na & b\n\n\n[l](u)- i\n<>"\'\n\nend'.replace('\n\n\n', '\n\n'));
  });
  it('makeSecondaryModelPrompt', () => {
    assert.match(makeSecondaryModelPrompt('c', 'q', true), /Include relevant details/);
    assert.match(makeSecondaryModelPrompt('c', 'q', false), /125-character maximum/);
  });
  it('detectEgressBlock', () => {
    assert.equal(detectEgressBlock(200, {}, 'd'), null);
    assert.equal(detectEgressBlock(403, undefined, 'd'), null);
    assert.equal(detectEgressBlock(403, {}, 'd'), null);
    assert.equal(JSON.parse(detectEgressBlock(403, { 'x-proxy-error': 'blocked' }, 'd')!).error_type, 'EGRESS_BLOCKED');
    assert.ok(detectEgressBlock(403, { 'x-squid-error': 'ERR' }, 'd'));
  });
});
