import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { fileReadTool, videoFramesHint } from '../src/tools/file-read';
import { KNOWN_BINARY_EXTENSIONS, VIDEO_EXTENSIONS } from '../src/utils/binary';

let dir: string;
before(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-video-hint-')); });
after(() => fs.rmSync(dir, { recursive: true, force: true }));

const ctx = () => ({ cwd: dir, filesRead: new Set<string>() }) as never;

describe('file_read on a video', () => {
  it('says how to look at it: extract frames as images, then read them', async () => {
    const clip = path.join(dir, 'clip.webm');
    fs.writeFileSync(clip, Buffer.from([0x1a, 0x45, 0xdf, 0xa3, 0, 0, 0]));
    const res = await fileReadTool.execute({ file_path: clip }, ctx());
    assert.equal(res.isError, undefined);
    assert.equal(res.output, `[Binary file: .webm — clip.webm. Use bash to inspect binary files.]${videoFramesHint(clip)}`);
    assert.match(res.output, /ffmpeg -i '[^']*clip\.webm' -vf fps=1 -frames:v 4 frame-%02d\.png/);
    assert.match(res.output, /read the frames with file_read, which shows images/);
  });

  it('quotes a path with spaces and quotes for the shell', () => {
    assert.match(videoFramesHint("/v/it's a clip.mp4"), /ffmpeg -i '\/v\/it'\\''s a clip\.mp4' /);
  });

  it('leaves other binary files with the plain note', async () => {
    const song = path.join(dir, 'song.mp3');
    fs.writeFileSync(song, Buffer.from([0x49, 0x44, 0x33, 0]));
    const res = await fileReadTool.execute({ file_path: song }, ctx());
    assert.equal(res.output, '[Binary file: .mp3 — song.mp3. Use bash to inspect binary files.]');
  });

  it('counts every video extension as binary', () => {
    for (const ext of VIDEO_EXTENSIONS) assert.ok(KNOWN_BINARY_EXTENSIONS.has(ext), ext);
    assert.ok(VIDEO_EXTENSIONS.has('.mp4') && !VIDEO_EXTENSIONS.has('.mp3'));
  });
});
