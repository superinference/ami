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

import { formatOutput } from '../src/tools/bash-format-output.ts';

// 1x1 transparent PNG
const PNG_1PX = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=';

test('maybeBuildShellImageOutput: non-image, empty, oversize and valid payloads', async () => {
  assert.equal(await maybeBuildShellImageOutput('plain text'), null);
  assert.equal(await maybeBuildShellImageOutput('data:image/png;base64,   '), null);
  assert.equal(await maybeBuildShellImageOutput('data:image/png;base64,=='), null);
  const big = 'A'.repeat(Math.ceil((20 * 1024 * 1024 + 10) * 4 / 3));
  assert.match(String(await maybeBuildShellImageOutput(`data:image/png;base64,${big}`)), /Image output omitted/);
  const block = JSON.parse(String(await maybeBuildShellImageOutput(`data:image/png;base64,${PNG_1PX}`)));
  assert.equal(block.type, 'image');
  assert.equal(block.source.type, 'base64');
});

test('formatOutput: stderr label, extra text and empty output', () => {
  assert.equal(formatOutput('out', 'err', 0, 'note'), 'out\n\n[stderr]\nerr\nnote\nExit code: 0');
  assert.equal(formatOutput('', 'err', null), 'err');
  assert.equal(formatOutput('', '', null), '(no output)');
});

test('maybeBuildShellImageOutput: unsniffable small bytes pass through under the declared type', async () => {
  // Not an image signature: the sniff misses and the declared type is used; a payload
  // under the size target passes through without decoded dimensions (no metadata).
  const out = await maybeBuildShellImageOutput(`data:image/png;base64,${Buffer.from('hello world, not an image').toString('base64')}`);
  const block = JSON.parse(String(out));
  assert.equal(block.source.media_type, 'image/png');
  assert.equal(block.metadata, undefined);
});

test('timeout notice appends the output produced so far', () => {
  const s = formatTimeoutBackgroundOutput('partial out', '', 5000, 'abc', {} as never);
  assert.match(s, /\[output so far\]\npartial out/);
});
