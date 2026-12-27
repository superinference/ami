/**
 * Frames of a video for file_read: ffmpeg finds how long the video runs, then grabs a few
 * frames spread evenly across it (one seek and one JPEG each, written to a pipe, so no file
 * is left behind). The agent sees the frames as images, with the time of each.
 */
import { execFile } from 'node:child_process';
import type { ImageContent } from '../types';

/** How many frames file_read takes from a video. */
export const VIDEO_FRAME_COUNT = 6;
/** The widest a frame is kept (pixels); smaller videos keep their size. */
export const VIDEO_FRAME_WIDTH = 640;
/** The most time one ffmpeg call may take. */
export const VIDEO_FRAME_TIMEOUT_MS = 30_000;

export const videoFrameHooks: {
  run: (cmd: string, args: string[], timeoutMs: number) => Promise<{ code: number; stdout: Buffer; stderr: string }>;
} = {
  run: (cmd, args, timeoutMs) => new Promise((resolve) => {
    execFile(cmd, args, { timeout: timeoutMs, maxBuffer: 32 * 1024 * 1024, encoding: 'buffer', windowsHide: true }, (err, stdout, stderr) => {
      const code = err ? (typeof (err as { code?: unknown }).code === 'number' ? (err as { code: number }).code : 1) : 0;
      resolve({ code, stdout: Buffer.from(stdout), stderr: Buffer.from(stderr).toString('utf8') });
    });
  }),
};

/** The duration ffmpeg reports for its input ("Duration: 00:01:02.50"), in seconds; null when it has none. */
export function parseFfmpegDuration(stderr: string): number | null {
  const at = stderr.indexOf('Duration:');
  if (at < 0) return null;
  // "Duration: 00:00:12.00, start: ..." — or "Duration: N/A, ..." when the input has none.
  const parts = stderr.slice(at + 'Duration:'.length).split(',')[0]!.trim().split(':');
  if (parts.length !== 3 || parts.some((p) => !/^[\d.]+$/.test(p) || !Number.isFinite(Number(p)))) return null;
  const seconds = Number(parts[0]) * 3600 + Number(parts[1]) * 60 + Number(parts[2]);
  return seconds > 0 ? seconds : null;
}

/** Times to take `count` frames from a video of `duration` seconds: the middle of each equal part. */
export function frameTimes(duration: number | null, count: number = VIDEO_FRAME_COUNT): number[] {
  if (duration === null) return [0];
  return Array.from({ length: count }, (_, i) => Math.round(((i + 0.5) * duration * 1000) / count) / 1000);
}

/** A time as m:ss.t (h:mm:ss.t from an hour on). */
export function formatVideoTime(seconds: number): string {
  const tenths = Math.round(seconds * 10);
  const h = Math.floor(tenths / 36000);
  const m = Math.floor(tenths / 600) % 60;
  const s = ((tenths % 600) / 10).toFixed(1).padStart(4, '0');
  return h > 0 ? `${h}:${String(m).padStart(2, '0')}:${s}` : `${m}:${s}`;
}

export interface VideoFrames {
  /** Seconds, or null when ffmpeg could not tell. */
  duration: number | null;
  frames: Array<{ time: number; image: ImageContent }>;
}

/**
 * Take frames from `file` with the ffmpeg at `ffmpeg`. Frames ffmpeg cannot produce (past the
 * end, an unreadable stream) are left out; an empty list means none could be taken.
 */
export async function extractVideoFrames(file: string, ffmpeg: string, count: number = VIDEO_FRAME_COUNT): Promise<VideoFrames> {
  // With no output ffmpeg exits non-zero, but it has printed what it found in the input.
  const probe = await videoFrameHooks.run(ffmpeg, ['-hide_banner', '-nostdin', '-i', file], VIDEO_FRAME_TIMEOUT_MS);
  const duration = parseFfmpegDuration(probe.stderr);
  const frames: VideoFrames['frames'] = [];
  for (const time of frameTimes(duration, count)) {
    const r = await videoFrameHooks.run(ffmpeg, [
      '-hide_banner', '-nostdin', '-loglevel', 'error', '-ss', time.toFixed(3), '-i', file, '-frames:v', '1',
      '-vf', `scale='min(${VIDEO_FRAME_WIDTH},iw)':-2`, '-f', 'image2pipe', '-c:v', 'mjpeg', '-q:v', '4', 'pipe:1',
    ], VIDEO_FRAME_TIMEOUT_MS);
    if (r.code !== 0 || r.stdout.length < 3 || r.stdout[0] !== 0xff || r.stdout[1] !== 0xd8) continue;
    frames.push({ time, image: { type: 'image', source: { type: 'base64', media_type: 'image/jpeg', data: r.stdout.toString('base64') } } });
  }
  return { duration, frames };
}
