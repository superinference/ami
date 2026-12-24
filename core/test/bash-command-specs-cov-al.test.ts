import { test } from 'node:test';
import assert from 'node:assert/strict';
import { calculateSpecDepth } from '../src/tools/bash-command-specs.ts';

test('a spec with plain args and subcommands keeps the default depth', () => {
  assert.equal(calculateSpecDepth(['x'], { name: 't', args: { name: 'a' }, subcommands: [{ name: 's' }] } as never), 2);
});
