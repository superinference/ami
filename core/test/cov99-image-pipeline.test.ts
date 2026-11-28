/** Image compression ladder driven by an injected fake processor. */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { compressImageBuffer, encodeImageFile, imageHooks, loadImageProcessor, ImageResizeError, IMAGE_MAX_WIDTH } from '../src/tools/file-read';

afterEach(() => { delete imageHooks.loaders; });

/** A processor whose every encode returns `size(step)` bytes. */
function processor(meta: Record<string, unknown>, size: (step: string) => number) {
  const steps: string[] = [];
  const pipeline = (applied: string[]) => ({
    metadata: async () => meta,
    resize: () => pipeline([...applied, 'resize']),
    png: () => pipeline([...applied, 'png']),
    jpeg: ({ quality }: { quality: number }) => pipeline([...applied, `jpeg${quality}`]),
    toBuffer: async () => { const step = applied.join('+'); steps.push(step); return Buffer.alloc(size(step)); },
  });
  imageHooks.loaders = [() => () => pipeline([])];
  return steps;
}

const input = Buffer.alloc(500, 1);

describe('format and size fallbacks', () => {
  it('derives the format from the declared media type when nothing else says', async () => {
    processor({}, () => 1);
    const out = await compressImageBuffer(input, 1000, 'image/webp');
    assert.equal(out.mediaType, 'image/webp');
    assert.equal(out.dimensions?.originalWidth, undefined);
    processor({}, () => 1);
    assert.equal((await compressImageBuffer(input, 1000)).mediaType, 'image/octet-stream');
    processor({}, () => 1);
    assert.equal((await compressImageBuffer(input, 1000, 'bogus')).mediaType, 'image/jpeg');
  });

  it('normalises short format names', async () => {
    processor({ format: 'jpg', width: 1, height: 1 }, () => 1);
    assert.equal((await compressImageBuffer(input, 1000)).mediaType, 'image/jpeg');
  });

  it('stops at the first encoding that fits after resizing', async () => {
    const wide = { format: 'png', width: IMAGE_MAX_WIDTH * 2, height: 100 };
    const pngSteps = processor(wide, (step) => (step === 'resize+png' ? 5 : 900));
    assert.equal((await compressImageBuffer(input, 10)).mediaType, 'image/png');
    assert.deepEqual(pngSteps, ['resize', 'resize+png']);
    const jpegSteps = processor(wide, (step) => (step === 'resize+jpeg60' ? 5 : 900));
    assert.equal((await compressImageBuffer(input, 10)).mediaType, 'image/jpeg');
    assert.equal(jpegSteps.at(-1), 'resize+jpeg60');
  });
});

describe('processor failures', () => {
  it('propagates a resize refusal instead of falling back', async () => {
    imageHooks.loaders = [() => () => ({ metadata: async () => { throw new ImageResizeError('too big'); } })];
    await assert.rejects(compressImageBuffer(input, 10), /too big/);
  });

  it('falls back to the raw bytes after an unexpected non-Error failure', async () => {
    imageHooks.loaders = [() => () => ({ metadata: async () => { throw 'native crash'; } })];
    const out = await compressImageBuffer(input, 10, 'image/png');
    assert.equal(out.base64, input.toString('base64'));
  });

  it('surfaces a refusal through file encoding', async () => {
    imageHooks.loaders = [() => () => ({ metadata: async () => { throw new ImageResizeError('refused'); } })];
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-img-'));
    try {
      fs.writeFileSync(path.join(dir, 'a.png'), input);
      await assert.rejects(encodeImageFile(path.join(dir, 'a.png')), /refused/);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });

  it('reports that no processor is available when loaders yield nothing', () => {
    imageHooks.loaders = [() => null, () => { throw 'broken loader'; }];
    assert.throws(() => loadImageProcessor(), /No image processor available/);
    imageHooks.loaders = [() => null];
    assert.throws(() => loadImageProcessor(), /No image processor available/);
  });
});
