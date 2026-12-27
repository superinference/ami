import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { findMediaTool, mediaToolCommands, mediaToolInstallHint, quoteForShell } from '../src/utils/media-tools';
import { videoFramesHint } from '../src/tools/file-read';

const binDir = (names: string[]) => {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-media-'));
  for (const n of names) { fs.writeFileSync(path.join(d, n), '#!/bin/sh\n'); fs.chmodSync(path.join(d, n), 0o755); }
  return d;
};

describe('media tools', () => {
  it('finds ffmpeg and ImageMagick on PATH without running them', () => {
    const d = binDir(['ffmpeg', 'convert']);
    assert.equal(findMediaTool('ffmpeg', { PATH: d }, 'linux').path, path.join(d, 'ffmpeg'));
    const im = findMediaTool('imagemagick', { PATH: d }, 'linux');
    assert.deepEqual([im.path, im.command], [path.join(d, 'convert'), 'convert']);
    assert.equal(findMediaTool('ffmpeg', { PATH: '' }, 'linux').path, null);
    fs.rmSync(d, { recursive: true, force: true });
  });

  it('never takes Windows convert.exe for ImageMagick', () => {
    assert.deepEqual(mediaToolCommands('imagemagick', 'win32'), ['magick']);
    assert.deepEqual(mediaToolCommands('imagemagick', 'darwin'), ['magick', 'convert']);
  });

  it('says how to install each tool on Linux, macOS and Windows', () => {
    assert.equal(mediaToolInstallHint('ffmpeg', 'darwin'), 'brew install ffmpeg');
    assert.equal(mediaToolInstallHint('ffmpeg', 'win32'), 'winget install Gyan.FFmpeg');
    assert.match(mediaToolInstallHint('ffmpeg', 'linux'), /^apt install ffmpeg .*dnf install ffmpeg-free/);
    assert.equal(mediaToolInstallHint('imagemagick', 'win32'), 'winget install ImageMagick.ImageMagick');
    assert.match(mediaToolInstallHint('imagemagick', 'linux'), /pacman -S imagemagick/);
  });

  it('quotes a path for the platform shell', () => {
    assert.equal(quoteForShell("it's.mp4", 'linux'), `'it'\\''s.mp4'`);
    assert.equal(quoteForShell('C:\\v\\a "b".mp4', 'win32'), '"C:\\v\\a ""b"".mp4"');
  });
});

describe('videoFramesHint', () => {
  const tool = (p: string | null, platform: NodeJS.Platform) => ({ id: 'ffmpeg' as const, label: 'ffmpeg', path: p, command: 'ffmpeg', install: mediaToolInstallHint('ffmpeg', platform) });
  it('gives a runnable command when ffmpeg is installed', () => {
    assert.match(videoFramesHint('/v/c.mp4', tool('/usr/bin/ffmpeg', 'linux'), 'linux'), /`ffmpeg -i '\/v\/c\.mp4' -vf fps=1 -frames:v 4 frame-%02d\.png`/);
    assert.match(videoFramesHint('C:\\v\\c.mp4', tool('C:\\ff\\ffmpeg.exe', 'win32'), 'win32'), /ffmpeg -i "C:\\v\\c\.mp4"/);
  });
  it('says ffmpeg is missing and how to install it on this OS', () => {
    for (const [platform, cmd] of [['darwin', 'brew install ffmpeg'], ['win32', 'winget install Gyan.FFmpeg'], ['linux', 'apt install ffmpeg']] as const) {
      const hint = videoFramesHint('/v/c.mp4', tool(null, platform), platform);
      assert.match(hint, /ffmpeg is not installed on this machine/);
      assert.ok(hint.includes(cmd), hint);
      assert.doesNotMatch(hint, /`ffmpeg -i/);
    }
  });
});
