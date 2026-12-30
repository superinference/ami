/**
 * The real media path on this system, nothing stubbed: download the ffmpeg build pinned for
 * it, check its checksum, unpack it with the system's tar, make a short clip and read frames
 * out of it. It needs the network, so it is not one of the unit tests: CI runs it by name on
 * each operating system.
 *
 * Run: node --import tsx --test test/media-platform-smoke.ts
 */
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ensureManagedFfmpeg, resetFfmpegInstallState } from '../src/tools/ffmpeg-install';
import { extractVideoFrames } from '../src/tools/video-frames';
import { removeTree } from './remove-tree';

let home: string;
const saved = { HOME: process.env.HOME, USERPROFILE: process.env.USERPROFILE };

before(() => {
  home = fs.mkdtempSync(path.join(os.tmpdir(), 'media-smoke-'));
  process.env.HOME = home;
  process.env.USERPROFILE = home;
  resetFfmpegInstallState();
});

after(() => {
  for (const [key, value] of Object.entries(saved)) {
    if (value === undefined) delete process.env[key]; else process.env[key] = value;
  }
  removeTree(home);
});

describe(`media on ${process.platform}-${process.arch}`, () => {
  it('installs the pinned ffmpeg and reads frames from a clip it made', { timeout: 600_000 }, async () => {
    const installed = await ensureManagedFfmpeg();
    assert.ok(installed.ok, installed.ok ? '' : installed.reason);
    assert.equal(installed.installed, true);
    assert.match(installed.path, /ffmpeg(\.exe)?$/);

    const clip = path.join(home, 'clip with spaces.mp4');
    execFileSync(installed.path, ['-v', 'error', '-f', 'lavfi', '-i', 'testsrc=size=64x48:rate=5:duration=2', '-c:v', 'mpeg4', clip], { timeout: 120_000 });
    const { frames } = await extractVideoFrames(clip, installed.path, 3);
    assert.equal(frames.length, 3);
    for (const frame of frames) {
      const bytes = Buffer.from(frame.image.source.type === 'base64' ? frame.image.source.data : '', 'base64');
      assert.deepEqual([...bytes.subarray(0, 2)], [0xff, 0xd8], 'each frame is a JPEG');
    }
  });

  // What the cleanup above meets when ffmpeg.exe has only just run from the folder.
  it('removes a folder whose program is still exiting', { skip: process.platform !== 'win32' }, async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'media-locked-'));
    const exe = path.join(dir, 'node.exe');
    fs.copyFileSync(process.execPath, exe);
    const child = spawn(exe, ['-e', 'setTimeout(() => {}, 1500)'], { stdio: 'ignore' });
    await once(child, 'spawn');
    assert.throws(() => fs.rmSync(dir, { recursive: true, force: true }), { code: 'EPERM' });
    removeTree(dir);
    assert.equal(fs.existsSync(dir), false);
  });
});
