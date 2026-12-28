import { describe, it, before, after, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  VIDEO_FRAME_COUNT, VIDEO_FRAME_TIMEOUT_MS, VIDEO_FRAME_WIDTH, extractVideoFrames, formatVideoTime, frameTimes, parseFfmpegDuration, videoFrameHooks,
} from '../src/tools/video-frames';
import { fileReadTool, videoFramesHint } from '../src/tools/file-read';
import { buildFileImagesOutput, parseFileImagesOutput } from '../src/tools/file-read';
import { findMediaTool, quoteForShell } from '../src/utils/media-tools';

/** The start of a JPEG and some bytes: enough for the frame check. */
const jpeg = (tag: number) => Buffer.from([0xff, 0xd8, 0xff, 0xe0, tag]);
const PROBE = 'Input #0, mov,mp4,m4a,3gp,3g2,mj2, from \'clip.mp4\':\n  Duration: 00:00:12.00, start: 0.000000, bitrate: 64 kb/s\n';

afterEach(() => mock.restoreAll());

describe('parseFfmpegDuration', () => {
  it('reads hours, minutes and fractional seconds', () => {
    assert.equal(parseFfmpegDuration(PROBE), 12);
    assert.equal(parseFfmpegDuration('  Duration: 01:02:03.25, start'), 3723.25);
    assert.equal(parseFfmpegDuration('  Duration: 00:00:07, start'), 7);
  });

  it('has none for N/A, a zero length or no line', () => {
    assert.equal(parseFfmpegDuration('  Duration: N/A, bitrate: N/A'), null);
    assert.equal(parseFfmpegDuration('  Duration: 00:00:00.00, start'), null);
    assert.equal(parseFfmpegDuration('clip.mp4: Invalid data found when processing input'), null);
    assert.equal(parseFfmpegDuration('  Duration: 12.5, start'), null, 'not h:m:s');
    assert.equal(parseFfmpegDuration('  Duration: 00:00:1.2.3, start'), null, 'not a number');
  });
});

describe('frameTimes and formatVideoTime', () => {
  it('takes the middle of each equal part, and one frame at the start when the length is unknown', () => {
    assert.deepEqual(frameTimes(12), [1, 3, 5, 7, 9, 11]);
    assert.deepEqual(frameTimes(1, 4), [0.125, 0.375, 0.625, 0.875]);
    assert.deepEqual(frameTimes(10, 3), [1.667, 5, 8.333]);
    assert.deepEqual(frameTimes(null), [0]);
    assert.equal(VIDEO_FRAME_COUNT, 6);
  });

  it('writes m:ss.t, and h:mm:ss.t from an hour on', () => {
    assert.equal(formatVideoTime(0), '0:00.0');
    assert.equal(formatVideoTime(3.04), '0:03.0');
    assert.equal(formatVideoTime(59.96), '1:00.0', 'rounds into the next minute');
    assert.equal(formatVideoTime(125.5), '2:05.5');
    assert.equal(formatVideoTime(3723.25), '1:02:03.3');
  });
});

describe('extractVideoFrames', () => {
  it('probes, then takes one JPEG per time through a pipe, scaled down to the frame width', async () => {
    const calls: string[][] = [];
    mock.method(videoFrameHooks, 'run', async (cmd: string, args: string[], timeout: number) => {
      assert.equal(cmd, '/opt/ff');
      assert.equal(timeout, VIDEO_FRAME_TIMEOUT_MS);
      calls.push(args);
      if (!args.includes('-frames:v')) return { code: 1, stdout: Buffer.alloc(0), stderr: PROBE };
      return { code: 0, stdout: jpeg(calls.length), stderr: '' };
    });
    const r = await extractVideoFrames('/v/clip.mp4', '/opt/ff', 3);
    assert.equal(r.duration, 12);
    assert.deepEqual(r.frames.map((f) => f.time), [2, 6, 10]);
    assert.deepEqual(calls[0], ['-hide_banner', '-nostdin', '-i', '/v/clip.mp4']);
    assert.deepEqual(calls[2], [
      '-hide_banner', '-nostdin', '-loglevel', 'error', '-ss', '6.000', '-i', '/v/clip.mp4', '-frames:v', '1',
      '-vf', `scale='min(${VIDEO_FRAME_WIDTH},iw)':-2`, '-f', 'image2pipe', '-c:v', 'mjpeg', '-q:v', '4', 'pipe:1',
    ]);
    assert.deepEqual(r.frames[1]!.image, { type: 'image', source: { type: 'base64', media_type: 'image/jpeg', data: jpeg(3).toString('base64') } });
  });

  it('costs six frames for a video of any length, seeking to each one before the input is opened', async () => {
    // 100,000 frames at 30 fps. `-ss` before `-i` jumps to the time; after it, ffmpeg would decode everything before it.
    const calls: string[][] = [];
    mock.method(videoFrameHooks, 'run', async (_cmd: string, args: string[]) => {
      calls.push(args);
      if (!args.includes('-frames:v')) return { code: 1, stdout: Buffer.alloc(0), stderr: '  Duration: 00:55:33.33, start' };
      return { code: 0, stdout: jpeg(calls.length), stderr: '' };
    });
    const r = await extractVideoFrames('/v/long.mp4', '/opt/ff');
    assert.equal(r.frames.length, 6);
    assert.equal(calls.length, 7, 'one probe and six single-frame grabs');
    for (const args of calls.slice(1)) {
      assert.ok(args.indexOf('-ss') < args.indexOf('-i'), `seek before input: ${args.join(' ')}`);
      assert.equal(args[args.indexOf('-frames:v') + 1], '1');
    }
    assert.deepEqual(r.frames.map((f) => Math.round(f.time)), [278, 833, 1389, 1944, 2500, 3056], 'spread over the whole video');
  });

  it('leaves out frames ffmpeg failed on or did not write as a JPEG', async () => {
    const outs = [
      { code: 0, stdout: jpeg(1), stderr: '' },
      { code: 1, stdout: jpeg(2), stderr: 'error' },
      { code: 0, stdout: Buffer.alloc(0), stderr: '' },
      { code: 0, stdout: Buffer.from('PNG?'), stderr: '' },
      { code: 0, stdout: Buffer.from([0xff, 0x00, 0x00]), stderr: '' },
      { code: 0, stdout: jpeg(6), stderr: '' },
    ];
    mock.method(videoFrameHooks, 'run', async (_c: string, args: string[]) => (args.includes('-frames:v') ? outs.shift()! : { code: 1, stdout: Buffer.alloc(0), stderr: PROBE }));
    const r = await extractVideoFrames('clip.mp4', 'ffmpeg');
    assert.deepEqual(r.frames.map((f) => f.time), [1, 11]);
  });

  it('takes one frame at the start when ffmpeg cannot tell the length', async () => {
    const seeks: string[] = [];
    mock.method(videoFrameHooks, 'run', async (_c: string, args: string[]) => {
      if (!args.includes('-frames:v')) return { code: 1, stdout: Buffer.alloc(0), stderr: 'Duration: N/A' };
      seeks.push(args[args.indexOf('-ss') + 1]!);
      return { code: 0, stdout: jpeg(0), stderr: '' };
    });
    const r = await extractVideoFrames('live.mkv', 'ffmpeg');
    assert.equal(r.duration, null);
    assert.deepEqual(seeks, ['0.000']);
  });

  it('runs a real process through the default hook', async () => {
    const r = await videoFrameHooks.run(process.execPath, ['-e', 'process.stdout.write(Buffer.from([0xff,0xd8])); process.stderr.write("Duration: 00:00:01.00"); process.exit(3)'], 10_000);
    assert.deepEqual(r, { code: 3, stdout: Buffer.from([0xff, 0xd8]), stderr: 'Duration: 00:00:01.00' });
    const ok = await videoFrameHooks.run(process.execPath, ['-e', ''], 10_000);
    assert.equal(ok.code, 0);
    const missing = await videoFrameHooks.run(path.join(os.tmpdir(), 'no-such-ffmpeg-binary'), [], 10_000);
    assert.equal(missing.code, 1, 'a binary that is not there is a failure, not a throw');
  });
});

describe('file_images frame times', () => {
  const img = { type: 'image' as const, source: { type: 'base64' as const, media_type: 'image/jpeg', data: 'AAAA' } };
  it('carries a frame time for every image of a video', () => {
    const out = buildFileImagesOutput('video', 't', [img, img], { frameTimes: [1, 3] });
    assert.deepEqual(parseFileImagesOutput(out), { kind: 'video', text: 't', images: [img, img], frameTimes: [1, 3] });
    assert.equal(JSON.parse(buildFileImagesOutput('pdf', 't', [img])).frameTimes, undefined);
  });

  it('drops frame times that do not match the images one for one', () => {
    const parse = (frameTimes: unknown, images: unknown[] = [img, img]) => parseFileImagesOutput(JSON.stringify({ type: 'file_images', kind: 'video', text: 't', images, frameTimes }))?.frameTimes;
    assert.equal(parse([1]), undefined, 'too few');
    assert.equal(parse([1, 'x']), undefined, 'not a number');
    assert.equal(parse([1, Infinity]), undefined);
    assert.equal(parse('1,3'), undefined);
    assert.equal(parse([1, 3], [img, { type: 'image' }]), undefined, 'an image was dropped, so the times no longer line up');
  });
});

describe('file_read on a video, with ffmpeg', () => {
  let dir: string;
  let savedPath: string | undefined;
  const ctx = () => ({ cwd: dir, filesRead: new Set<string>() }) as never;
  before(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-video-frames-'));
    const bin = path.join(dir, 'bin');
    fs.mkdirSync(bin);
    // Only found on PATH: every call goes through the mocked hook.
    const name = process.platform === 'win32' ? 'ffmpeg.exe' : 'ffmpeg';
    fs.writeFileSync(path.join(bin, name), '#!/bin/sh\nexit 1\n', { mode: 0o755 });
    savedPath = process.env.PATH;
    process.env.PATH = bin;
  });
  after(() => {
    if (savedPath === undefined) delete process.env.PATH; else process.env.PATH = savedPath;
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('returns the frames as images, with their times and how to look closer', async () => {
    const clip = path.join(dir, 'clip.mp4');
    fs.writeFileSync(clip, Buffer.from([0, 0, 0, 0x18, 0x66, 0x74, 0x79, 0x70]));
    mock.method(videoFrameHooks, 'run', async (_c: string, args: string[]) => (args.includes('-frames:v') ? { code: 0, stdout: jpeg(7), stderr: '' } : { code: 1, stdout: Buffer.alloc(0), stderr: PROBE }));
    const context = ctx();
    const res = await fileReadTool.execute({ file_path: clip }, context);
    const parsed = parseFileImagesOutput(res.output)!;
    assert.equal(parsed.kind, 'video');
    assert.equal(parsed.images.length, 6);
    assert.deepEqual(parsed.frameTimes, [1, 3, 5, 7, 9, 11]);
    const ff = findMediaTool('ffmpeg').command;
    assert.equal(parsed.text, '[Video: clip.mp4, 0:12.0 long. 6 frames at 0:01.0, 0:03.0, 0:05.0, 0:07.0, 0:09.0, 0:11.0, in order.]'
      + ` For other moments or more frames, extract them with bash, for example \`${ff} -ss 2.5 -i ${quoteForShell(clip)} -frames:v 1 frame.png\`, and read them with file_read.`);
    assert.ok((context as unknown as { filesRead: Set<string> }).filesRead.has(clip), 'counts as read');
  });

  it('names one frame and an unknown length', async () => {
    const clip = path.join(dir, 'live.mkv');
    fs.writeFileSync(clip, Buffer.from([0x47, 0, 0, 0]));
    mock.method(videoFrameHooks, 'run', async (_c: string, args: string[]) => (args.includes('-frames:v') ? { code: 0, stdout: jpeg(1), stderr: '' } : { code: 1, stdout: Buffer.alloc(0), stderr: '' }));
    const parsed = parseFileImagesOutput((await fileReadTool.execute({ file_path: clip }, ctx())).output)!;
    assert.match(parsed.text, /^\[Video: live\.mkv, length unknown\. 1 frame at 0:00\.0, in order\.\]/);
  });

  it('falls back to the hint when no frame could be taken', async () => {
    const clip = path.join(dir, 'broken.webm');
    fs.writeFileSync(clip, Buffer.from([0x1a, 0x45, 0xdf, 0xa3]));
    mock.method(videoFrameHooks, 'run', async () => ({ code: 1, stdout: Buffer.alloc(0), stderr: 'Invalid data' }));
    const res = await fileReadTool.execute({ file_path: clip }, ctx());
    assert.equal(res.output, `[Binary file: .webm — broken.webm. Use bash to inspect binary files.]${videoFramesHint(clip, findMediaTool('ffmpeg'))}`);
  });
});
