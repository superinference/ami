import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { DOCS_URL, SITE_LINKS, SITE_URL, commandDocUrl, configKeyDocUrl } from '../src/site-links';
import { CONFIG_SCHEMA_URL, getConfigValidationDocLink } from '../src/config';

describe('site links', () => {
  it('points every link at the live site, never a host that does not serve AMI', () => {
    assert.equal(SITE_URL, 'https://www.superinference.org');
    for (const url of [DOCS_URL, ...Object.values(SITE_LINKS)]) {
      assert.ok(url.startsWith(`${SITE_URL}/`), url);
      assert.doesNotMatch(url, /docs\.superinference\.org|superinference\.ai/);
    }
  });

  it('links a command to its entry in the generated reference', () => {
    assert.equal(commandDocUrl('mcp'), `${SITE_URL}/docs/#cmd-mcp`);
    assert.equal(commandDocUrl('/keybindings'), `${SITE_URL}/docs/#cmd-keybindings`);
  });

  it('links a config key, nested or not, to its top-level entry', () => {
    assert.equal(configKeyDocUrl('permissionMode'), `${SITE_URL}/docs/#cfg-permissionmode`);
    assert.equal(configKeyDocUrl('env.DEBUG'), `${SITE_URL}/docs/#cfg-env`);
    assert.equal(configKeyDocUrl('.leading'), `${SITE_URL}/docs/#cfg-.leading`);
    assert.equal(getConfigValidationDocLink('worktree.sparsePaths'), configKeyDocUrl('worktree'));
  });

  it('publishes the config schema on the site', () => {
    assert.equal(CONFIG_SCHEMA_URL, `${SITE_URL}/schema/ami-config.json`);
  });
});
