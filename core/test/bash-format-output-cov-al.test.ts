import { test } from 'node:test';
import assert from 'node:assert/strict';
import { maybeBuildShellImageOutput, formatTimeoutBackgroundOutput } from '../src/tools/bash-format-output.ts';

function hugePngHeader(): string {
  const sig = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const ihdr = Buffer.alloc(25);
  ihdr.writeUInt32BE(13, 0);
  ihdr.write('IHDR', 4, 'ascii');
  ihdr.writeUInt32BE(100_000, 8);
  ihdr.writeUInt32BE(100_000, 12);
  ihdr[16] = 8; ihdr[17] = 6;
  return Buffer.concat([sig, ihdr, Buffer.from('corrupt-rest')]).toString('base64');
}

test('an undecodable over-size image reports why it could not be prepared', async () => {
  const out = await maybeBuildShellImageOutput(`data:image/png;base64,${hugePngHeader()}`);
  assert.match(String(out), /^\[Image output could not be prepared: .*dimensions exceed/);
});

test('timeout notice names the output path and the detached-mode hint', () => {
  const s = formatTimeoutBackgroundOutput('', '', 5000, 'abc', { outputPath: '/tmp/out.log', detachedMode: true } as never);
  assert.match(s, /Output is being written to: \/tmp\/out\.log\./);
  assert.match(s, /run_in_background/);
});
