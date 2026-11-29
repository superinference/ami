import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { raceAbort } from '../src/hooks-event-concurrency-limiter';

describe('raceAbort: work that fails after the caller stopped waiting', () => {
  // The work is already running when it is passed in, and cannot be cancelled.
  for (const [when, abortFirst] of [['the signal was already aborted', true], ['the signal aborts while waiting', false]] as const) {
    it(`is not an unhandled rejection when ${when}`, async () => {
      const unhandled: unknown[] = [];
      const record = (reason: unknown) => { unhandled.push(reason); };
      process.on('unhandledRejection', record);
      try {
        let fail!: () => void;
        const work = new Promise<never>((_, reject) => { fail = () => reject(new Error('hook failed late')); });
        const ac = new AbortController();
        if (abortFirst) ac.abort();
        const waiting = raceAbort(work, ac.signal);
        ac.abort();
        await assert.rejects(waiting, /aborted/);
        fail();
        await new Promise((r) => setTimeout(r, 20));
        assert.deepEqual(unhandled, []);
      } finally {
        process.removeListener('unhandledRejection', record);
      }
    });
  }
});
