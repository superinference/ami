// Compact model labels for narrow columns: the catalog display name without a leading
// word the catalog data lists as droppable. Rows are test-owned.
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { getCompactModelName, getModelDisplayName, replaceCompactDropWords, replaceModelDisplayWords } from '../src/model-display-patterns';
import { installProviderBridge } from '../src/catalog-install';

before(() => replaceInstalledModelFacts({ 'zeta-pro-4-6': {}, 'zeta': {}, 'gpt-9o': {} } as never));
after(() => { replaceInstalledModelFacts({}); replaceCompactDropWords([]); replaceModelDisplayWords({}); });

describe('getCompactModelName', () => {
  it('drops a listed leading word, case-insensitively', () => {
    replaceCompactDropWords(['ZETA']);
    assert.equal(getModelDisplayName('zeta-pro-4-6'), 'Zeta Pro 4.6');
    assert.equal(getCompactModelName('zeta-pro-4-6'), 'Pro 4.6');
  });

  it('keeps a one-word name whole, and names whose first word is not listed', () => {
    replaceCompactDropWords(['zeta']);
    assert.equal(getCompactModelName('zeta'), 'Zeta');
    replaceModelDisplayWords({ gpt: 'GPT-' });
    assert.equal(getCompactModelName('gpt-9o'), 'GPT-9o');
  });

  it('an unlisted id comes back as itself', () => {
    replaceCompactDropWords(['zeta']);
    assert.equal(getCompactModelName('zeta-unlisted-x'), 'zeta-unlisted-x');
  });

  it('with no drop words the compact name is the display name', () => {
    replaceCompactDropWords([]);
    assert.equal(getCompactModelName('zeta-pro-4-6'), 'Zeta Pro 4.6');
  });

  it('the provider bridge installs the drop words, ignoring non-strings and a non-list', () => {
    installProviderBridge({ _compact_drop_words: ['zeta', 7] });
    assert.equal(getCompactModelName('zeta-pro-4-6'), 'Pro 4.6');
    installProviderBridge({ _compact_drop_words: 'zeta' });
    assert.equal(getCompactModelName('zeta-pro-4-6'), 'Zeta Pro 4.6');
  });
});
