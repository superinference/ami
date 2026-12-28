/**
 * Tool definitions are sent with every request. They carry what the model needs to
 * call a tool, not notes for maintainers, and the two largest have a size limit.
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { createDefaultTools } from '../src/tools';

const definitions = createDefaultTools(process.cwd()).toOpenAIFormat().map((t) => t.function);
const size = (name: string): number => JSON.stringify(definitions.find((d) => d.name === name)).length;

describe('tool definitions', () => {
  it('carry no maintainer notes', () => {
    const noted = definitions.filter((d) => /\bparity\b|the reference's|CLAUDE_CODE|AMI_SUBAGENT/i.test(JSON.stringify(d))).map((d) => d.name);
    assert.deepEqual(noted, []);
  });

  it('keep the two largest within their limits', () => {
    assert.ok(size('task') <= 8300, `task is ${size('task')} bytes`);
    assert.ok(size('task_kill') <= 2600, `task_kill is ${size('task_kill')} bytes`);
  });

  it('still describe every parameter', () => {
    const bare = definitions.flatMap((d) => Object.entries((d.parameters as { properties?: Record<string, { description?: string }> }).properties ?? {}).filter(([, p]) => !p.description).map(([n]) => `${d.name}.${n}`));
    assert.deepEqual(bare, []);
  });
});
