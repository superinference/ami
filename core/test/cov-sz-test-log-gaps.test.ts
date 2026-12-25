import { test } from 'node:test';
import assert from 'node:assert/strict';
import { pipesTestRunnerOutput, compactTestLog } from '../src/tools/test-log.ts';

test('|& pipes a test runner (stdout+stderr) and masks its exit code', () => {
  assert.equal(pipesTestRunnerOutput('npm test |& tee log'), true);
  assert.equal(pipesTestRunnerOutput('npm test || echo fail'), false);
});

test('pipe stage split honors escapes inside and outside quotes', () => {
  assert.equal(pipesTestRunnerOutput('echo "a\\"|b" \\| npm test'), false);
  assert.equal(pipesTestRunnerOutput('npm test "x\\'), false);
  assert.equal(pipesTestRunnerOutput('npm test \\'), false);
});

test('multi-event JSON lines are expanded into separate events', () => {
  const ev = (a: string, t: string) => `{"Action":"${a}","Test":"${t}","Package":"p"}`;
  const line = [ev('pass', 'A'), ev('pass', 'B'), ev('fail', 'C'), ev('pass', 'D')].join(' ');
  const out = compactTestLog(line + '\n' + line);
  assert.match(out, /Tests: 6 passed, 2 failed/);
});

test('verbose go-test log with no failing lines has an empty body', () => {
  const log = Array.from({ length: 9 }, (_, i) => `--- PASS: T${i} (0.00s)`).join('\n');
  assert.equal(compactTestLog(log), 'Passed 9, Failed 0. Showing failing output only.');
});

test('large log with a summary but no skips omits the skipped count', () => {
  const prev = process.env.AMI_TEST_LOG_SIZE_GATE;
  process.env.AMI_TEST_LOG_SIZE_GATE = '50';
  try {
    const log = ['FAIL a', 'FAIL b', 'FAIL c', 'x'.repeat(60), '3 failed, 2 passed'].join('\n');
    const out = compactTestLog(log);
    assert.match(out, /^Tests: 2 passed, 3 failed\. Showing/);
  } finally {
    if (prev === undefined) delete process.env.AMI_TEST_LOG_SIZE_GATE; else process.env.AMI_TEST_LOG_SIZE_GATE = prev;
  }
});
