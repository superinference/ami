import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  redactSkillArgs, isSkillHidden, skillUserFacingName, isSkillAvailableNonInteractive,
  skillPluginRoot, skillKind, estimateSkillFrontmatterTokens, buildPreloadedSkillsBlock,
  resolveSkillName, isBuiltInAgent, formatAgentMemoryDimension,
} from '../src/skills-resolve-skill-name';
import type { SkillDefinition } from '../src/skills-skill-definition';

const sk = (o: Partial<SkillDefinition>): SkillDefinition => ({ name: 'n', description: 'd', content: 'c', ...o } as SkillDefinition);

describe('skills-resolve-skill-name', () => {
  it('redactSkillArgs', () => {
    assert.equal(redactSkillArgs({ isSensitive: true }, 'secret'), '***');
    assert.equal(redactSkillArgs({ isSensitive: true }, '  '), '  ');
    assert.equal(redactSkillArgs({}, 'x'), 'x');
  });

  it('hidden / user-facing name / kind', () => {
    assert.equal(isSkillHidden({ isHidden: true }), true);
    assert.equal(isSkillHidden({}), false);
    assert.equal(skillUserFacingName({ name: 'a', userFacingName: ' B ' }), 'B');
    assert.equal(skillUserFacingName({ name: 'a', userFacingName: ' ' }), 'a');
    assert.equal(skillKind({ kind: undefined }), undefined);
  });

  it('isSkillAvailableNonInteractive', () => {
    assert.equal(isSkillAvailableNonInteractive({ disableNonInteractive: true }, false), true);
    assert.equal(isSkillAvailableNonInteractive({ supportsNonInteractive: true }, true), true);
    assert.equal(isSkillAvailableNonInteractive({ supportsNonInteractive: false }, true), false);
    assert.equal(isSkillAvailableNonInteractive({ disableNonInteractive: true }, true), false);
    assert.equal(isSkillAvailableNonInteractive({}, true), true);
  });

  it('skillPluginRoot', () => {
    assert.equal(skillPluginRoot({ skillRoot: ' /r ', filePath: '/a/b' }), '/r');
    assert.equal(skillPluginRoot({ filePath: '/a/b' }), '/a');
    assert.equal(skillPluginRoot({ filePath: '<x>' }), undefined);
    assert.equal(skillPluginRoot({ filePath: 'b' }), undefined);
    assert.equal(skillPluginRoot({ filePath: '/b' }), undefined);
    assert.equal(skillPluginRoot({ filePath: 1 as unknown as string }), undefined);
  });

  it('estimateSkillFrontmatterTokens', () => {
    assert.ok(estimateSkillFrontmatterTokens({ name: 'abc', description: 'some words here', whenToUse: '' }) > 0);
  });

  it('buildPreloadedSkillsBlock', () => {
    const a = sk({ name: 'a', content: ' body ' });
    const empty = sk({ name: 'e', content: '  ' });
    const off = sk({ name: 'o', isEnabled: () => false });
    const map: Record<string, SkillDefinition> = { a, alias: a, e: empty, o: off };
    const r = buildPreloadedSkillsBlock(['a', 'alias', 'e', 'o', 'none'], (n) => map[n] ?? null);
    assert.deepEqual(r.loaded, ['a']);
    assert.deepEqual(r.missing, ['e', 'o', 'none']);
    assert.match(r.block, /## a\n\nbody/);
    const r2 = buildPreloadedSkillsBlock(['x'], () => sk({ content: undefined as unknown as string }));
    assert.equal(r2.block, '');
  });

  it('resolveSkillName', () => {
    const a = sk({ name: 'alpha', userFacingName: 'Alpha', aliases: ['al'] });
    const p = sk({ name: 'plug:beta', aliases: ['plug:bb'] });
    const q = sk({ name: 'other:gamma', aliases: ['x:zz'] });
    const noAlias = sk({ name: 'solo' });
    const all = [noAlias, a, p, q];
    assert.equal(resolveSkillName(1 as unknown as string, all), null);
    assert.equal(resolveSkillName('  ', all), null);
    assert.equal(resolveSkillName('alpha', all), a);
    assert.equal(resolveSkillName('Alpha', all), a);
    assert.equal(resolveSkillName('al', all), a);
    assert.equal(resolveSkillName('beta', all, { pluginPrefix: 'plug' }), p);
    assert.equal(resolveSkillName('bb', [noAlias, p], { pluginPrefix: 'plug' }), p);
    assert.equal(resolveSkillName('gamma', all, { pluginPrefix: ' ' }), q);
    assert.equal(resolveSkillName('zz', all), q);
    assert.equal(resolveSkillName('nothing', all, { pluginPrefix: 'plug' }), null);
  });

  it('agent helpers', () => {
    assert.equal(isBuiltInAgent({ source: 'built-in' }), true);
    assert.equal(isBuiltInAgent({ source: 'user' } as never), false);
    assert.equal(formatAgentMemoryDimension({ memory: 'user' } as never), 'user memory');
    assert.equal(formatAgentMemoryDimension({}), '');
  });
});
