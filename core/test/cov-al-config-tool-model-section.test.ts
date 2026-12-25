/** generateModelSection alias rendering arms (injected option/alias sources). */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { generateModelSection } from '../src/tools/config-tool-generate-model-section';

describe('generateModelSection aliases', () => {
  it('renders aliases with and without a resolved target and model-facing description', () => {
    const out = generateModelSection(
      () => [{ id: 'p', models: ['m1'] }],
      () => [
        { value: 'fast', label: 'Fast', descriptionForModel: 'cheap and quick' },
        { value: 'plain', label: 'Plain' },
      ],
      (a) => (a === 'fast' ? 'model-fast-1' : undefined),
    );
    assert.match(out, /fast -> model-fast-1 \(Fast\): cheap and quick/);
    assert.match(out, /plain \(Plain\)(,|$)/);
  });
});
