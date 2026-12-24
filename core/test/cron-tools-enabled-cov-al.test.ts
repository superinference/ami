import { test } from 'node:test';
import assert from 'node:assert/strict';
import { cronGetTool } from '../src/tools/cron-get.ts';
import { cronCreateTool } from '../src/tools/cron-create.ts';
import { cronDeleteTool } from '../src/tools/cron-delete.ts';
import { cronListTool } from '../src/tools/cron-list.ts';
import { cronRunTool } from '../src/tools/cron-run.ts';
import { isCronEnabled } from '../src/tools/tool-gates.ts';

test('cron tools report the shared cron gate', () => {
  for (const t of [cronGetTool, cronCreateTool, cronDeleteTool, cronListTool, cronRunTool]) {
    assert.equal(t.isEnabled?.(), isCronEnabled());
  }
});
