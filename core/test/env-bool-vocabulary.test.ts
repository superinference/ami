import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { isEnvTruthy, parseEnvFlag, parseEnvBool, isEnvDefinedFalsy } from '../src/utils/env';
import { isEnvTruthy as privacyIsEnvTruthy } from '../src/privacy-level';
import { globIncludesHidden, globRespectsGitignore, isRipgrepGlobEnabled } from '../src/tools/glob';

// One env-bool vocabulary: every reader agrees on which words mean on and off.
const ON = ['1', 'true', 'yes', 'on', 'y', 't', 'enable', 'enabled', ' TRUE '];
const OFF = ['0', 'false', 'no', 'off', 'n', 'f', 'disable', 'disabled', ' Off '];

describe('env-bool vocabulary', () => {
  it('every reader reads an on word as on', () => {
    for (const w of ON) {
      assert.equal(isEnvTruthy(w), true, w);
      assert.equal(parseEnvFlag(w), true, w);
      assert.equal(parseEnvBool(w), true, w);
      assert.equal(isEnvDefinedFalsy(w), false, w);
    }
  });

  it('every reader reads an off word as off — `disabled` no longer turns a knob on', () => {
    for (const w of OFF) {
      assert.equal(isEnvTruthy(w), false, w);
      assert.equal(parseEnvFlag(w), false, w);
      assert.equal(parseEnvBool(w, true), false, w);
      assert.equal(isEnvDefinedFalsy(w), true, w);
    }
  });

  it('unset and empty are not on and not an explicit off', () => {
    for (const v of [undefined, '', '  ']) {
      assert.equal(isEnvTruthy(v), false);
      assert.equal(parseEnvFlag(v), undefined);
      assert.equal(isEnvDefinedFalsy(v), false);
    }
  });

  it('other text: on for isEnvTruthy, undefined for parseEnvFlag, the fallback for parseEnvBool', () => {
    assert.equal(isEnvTruthy('verbose'), true);
    assert.equal(parseEnvFlag('verbose'), undefined);
    assert.equal(parseEnvBool('verbose', true), true);
    assert.equal(parseEnvBool('verbose', false), false);
  });

  it('privacy-level hands out the same reader', () => {
    assert.equal(privacyIsEnvTruthy, isEnvTruthy);
  });

  it('the glob knobs use it: disabled turns hidden files off and enabled turns rg on', () => {
    assert.equal(globIncludesHidden({}), true);
    assert.equal(globIncludesHidden({ AMI_GLOB_HIDDEN: 'disabled' }), false);
    assert.equal(globRespectsGitignore({ AMI_GLOB_NO_IGNORE: 'disabled' }), true);
    assert.equal(globRespectsGitignore({ AMI_GLOB_NO_IGNORE: '' }), false);
    assert.equal(isRipgrepGlobEnabled({ AMI_GLOB_RG: 'enabled' }), true);
    assert.equal(isRipgrepGlobEnabled({ AMI_GLOB_RG: 'disabled' }), false);
  });
});
