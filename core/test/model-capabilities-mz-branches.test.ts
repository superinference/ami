import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  clearDynamicCapabilities,
  discoverFromModelList,
  getModelMaxOutputTokens,
  readModelCapabilitiesCache,
  resolveTemperature,
  writeModelCapabilitiesCache,
} from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';

afterEach(() => {
  clearDynamicCapabilities();
  replaceInstalledModelFacts({});
});

describe('discoverFromModelList with a published window', () => {
  it('reports the published window, not the advertised one, and does not overwrite it', () => {
    replaceInstalledModelFacts({ 'mz-pub': { contextWindow: 5000 } } as never);
    const out = discoverFromModelList([{ id: 'mz-pub', context_length: 9000 }]);
    assert.equal(out.contextWindows['mz-pub'], 5000);
  });
});

describe('capability cache guards', () => {
  it('returns null / false when caching is off', () => {
    assert.equal(readModelCapabilitiesCache(undefined), null);
    assert.equal(writeModelCapabilitiesCache(undefined, [{ id: 'a' }]), false);
  });

  it('memoizes a read of the same directory', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-cap-'));
    try {
      assert.equal(writeModelCapabilitiesCache(dir, [{ id: 'a', contextWindow: 10 }], 1), true);
      const first = readModelCapabilitiesCache(dir);
      fs.rmSync(path.join(dir, 'model-capabilities.json'));
      assert.deepEqual(readModelCapabilitiesCache(dir), first);
      clearDynamicCapabilities();
      assert.equal(readModelCapabilitiesCache(dir), null);
      // A missing memo entry stored as null still returns null from the memo.
      assert.equal(readModelCapabilitiesCache(dir), null);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('output cap from catalog capabilities', () => {
  it('uses a capability-set maxOutputTokens when no top-level fact cap exists', () => {
    replaceInstalledModelFacts({ 'mz-cap': { capabilities: { maxOutputTokens: 777 } } } as never);
    assert.deepEqual(getModelMaxOutputTokens('mz-cap'), { default: 777, upperLimit: 777 });
  });

  it('ignores a non-positive capability cap', () => {
    replaceInstalledModelFacts({ 'mz-zero': { capabilities: { maxOutputTokens: 0 } } } as never);
    const r = getModelMaxOutputTokens('mz-zero');
    assert.ok(r.upperLimit > 0);
  });

  it('tolerates a non-string id', () => {
    const r = getModelMaxOutputTokens(undefined as unknown as string);
    assert.ok(r.default > 0);
  });
});

describe('resolveTemperature with thinking on', () => {
  it('keeps the configured temperature when the model does not require 1', () => {
    replaceInstalledModelFacts({ 'mz-t': { capabilities: { requiresTemperatureOne: false } } } as never);
    assert.equal(resolveTemperature('mz-t', 0.3, { enabled: true }), 0.3);
  });

  it('omits temperature when the model requires 1', () => {
    replaceInstalledModelFacts({ 'mz-t1': { capabilities: { requiresTemperatureOne: true } } } as never);
    assert.equal(resolveTemperature('mz-t1', 0.3, { enabled: true }), undefined);
  });
});

describe('getContextWindow with a non-string id', () => {
  it('falls back to the default window', async () => {
    const { getContextWindow, DEFAULT_CONTEXT_WINDOW } = await import('../src/model-capabilities');
    assert.equal(getContextWindow(undefined as unknown as string), DEFAULT_CONTEXT_WINDOW);
  });
});
