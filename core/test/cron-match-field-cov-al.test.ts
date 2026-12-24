import { test, mock } from 'node:test';
import assert from 'node:assert/strict';
import { localTimeZoneLabel, validateCronField, matchField } from '../src/cron-match-field.ts';

test('localTimeZoneLabel falls back to "local" when Intl throws', () => {
  const m = mock.method(Intl, 'DateTimeFormat', () => { throw new Error('no intl'); });
  try {
    assert.equal(localTimeZoneLabel(), 'local');
  } finally {
    m.mock.restore();
  }
});

test('validateCronField: a stepped range is validated as a range', () => {
  assert.equal(validateCronField('1-5/2', 0, 59), null);
  assert.match(String(validateCronField('5-1/2', 0, 59)), /reversed/);
});

test('matchField: start/step form, bad start, wrap-around range', () => {
  assert.equal(matchField(15, '5/10', 0, 59), true);
  assert.equal(matchField(15, 'x/10', 0, 59), false);
  assert.equal(matchField(23, '22-2', 0, 23), true);
  assert.equal(matchField(1, '22-2', 0, 23), true);
  assert.equal(matchField(12, '22-2', 0, 23), false);
});
