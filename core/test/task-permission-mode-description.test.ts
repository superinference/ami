// In a recorded demo the lead of a yolo session spawned an agent with permission_mode "acceptEdits", reading it as a
// grant; it narrowed the agent, whose first bash call then asked for permission. The description must say that
// leaving the field out inherits the session's stance and that setting it only narrows.
import { it } from 'node:test';
import * as assert from 'node:assert/strict';
import { taskTool } from '../src/tools/task';

it('permission_mode says omitting it inherits the session and setting it only narrows', () => {
  const d = (taskTool.inputSchema as { properties: Record<string, { description: string }> }).properties.permission_mode!.description;
  assert.match(d, /Leave it out to give the agent the session's own stance/);
  assert.match(d, /can only NARROW/);
  assert.match(d, /"acceptEdits" lets edits through but asks before every other command/);
});
