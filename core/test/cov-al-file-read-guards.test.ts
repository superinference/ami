/**
 * file_read guards and output helpers: UNC/device/fd paths, a cancelled read,
 * skill hints, memory-file caveats, image metadata and page-range errors.
 * Device paths are refused before any filesystem access.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { fileReadTool } from '../src/tools/file-read';
import { parseFileImagesOutput, parseImageToolMetadata, parsePageRange } from '../src/tools/file-read-build-file-read-input-schema';
import { createImageMetadataText } from '../src/tools/file-read-detect-image-format-from-buffer';

let cwd = '';
before(() => { cwd = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-fr-guards-'))); });
after(() => { fs.rmSync(cwd, { recursive: true, force: true }); });

const read = (input: Record<string, unknown>, extra: Record<string, unknown> = {}) =>
  fileReadTool.execute!(input, { cwd, ...extra } as never);

describe('file_read refusals', () => {
  it('a cancelled read touches nothing', async () => {
    const ac = new AbortController();
    ac.abort();
    const res = await read({ file_path: path.join(cwd, 'x.txt') }, { abortSignal: ac.signal });
    assert.match(res.output, /cancelled/);
  });
  it('process descriptor paths are refused', async () => {
    const res = await read({ file_path: '/proc/1/fd/0' }, { allowedReadRoots: ['/proc'] });
    assert.equal(res.isError, true);
  });
  it('device files are refused', async () => {
    const res = await read({ file_path: '/dev/zero' }, { allowedReadRoots: ['/dev'] });
    assert.equal(res.isError, true);
  });
});

describe('file_read annotations', () => {
  it('names matching skills', async () => {
    const f = path.join(cwd, 'a.txt');
    fs.writeFileSync(f, 'hello\n');
    const res = await read({ file_path: f }, { _skillManager: { findMatchingSkills: () => [{ name: 'demo-skill' }] } });
    assert.match(res.output, /Relevant skills: demo-skill/);
    const none = await read({ file_path: f }, { _skillManager: { findMatchingSkills: () => [] } });
    assert.doesNotMatch(none.output, /Relevant skills/);
  });
  it('adds a staleness caveat for a memory file', async () => {
    const dir = path.join(cwd, '.ami', 'memory');
    fs.mkdirSync(dir, { recursive: true });
    const f = path.join(dir, 'note.md');
    fs.writeFileSync(f, 'remember\n');
    const res = await read({ file_path: f });
    assert.match(res.output, /system-reminder/);
  });
});

describe('output helpers', () => {
  it('parseFileImagesOutput and parseImageToolMetadata reject other shapes', () => {
    assert.equal(parseFileImagesOutput(5 as never), null);
    assert.equal(parseImageToolMetadata(5 as never), null);
    assert.equal(parseImageToolMetadata('plain'), null);
    assert.equal(parseImageToolMetadata('{"metadata": oops'), null);
    assert.equal(parseImageToolMetadata('{"type":"text","metadata":"m"}'), null);
    assert.equal(parseImageToolMetadata('{"type":"image","metadata":"[Image: x]"}'), '[Image: x]');
  });
  it('image metadata text', () => {
    assert.equal(createImageMetadataText({ originalWidth: 0, originalHeight: 1, displayWidth: 1, displayHeight: 1 }), null);
    assert.equal(createImageMetadataText({ originalWidth: 0, originalHeight: 1, displayWidth: 1, displayHeight: 1 }, '/a.png'), '[Image source: /a.png]');
    assert.equal(createImageMetadataText({ originalWidth: 10, originalHeight: 10, displayWidth: 10, displayHeight: 10 }), null);
    assert.match(String(createImageMetadataText({ originalWidth: 20, originalHeight: 10, displayWidth: 10, displayHeight: 5 }, '/a.png')), /source: \/a\.png, original 20x10/);
  });
  it('page ranges: lists, zero and reversed ranges are errors', () => {
    assert.match(String(parsePageRange('1,3').error), /not supported/);
    assert.match(String(parsePageRange('0').error), /Invalid page range/);
    assert.match(String(parsePageRange('5-3').error), /Invalid page range/);
    assert.deepEqual(parsePageRange('4'), { start: 4, end: 4 });
  });
});
