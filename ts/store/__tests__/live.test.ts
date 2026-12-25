import assert from 'node:assert/strict';
import { describe, it, type TestContext } from 'node:test';

import { startLive } from '../live';

describe('startLive', () => {
  const run = (t: TestContext, hiddenMs?: number) => {
    t.mock.timers.enable({ apis: ['setInterval', 'Date'] });
    const state = { hidden: false, calls: 0 };
    const stop = startLive(
      () => {
        state.calls += 1;
      },
      10_000,
      hiddenMs,
      () => state.hidden,
    );
    // One interval at a time: each callback reads the clock at its own time.
    const tick = (ms: number) => {
      for (let at = 0; at < ms; at += 10_000) t.mock.timers.tick(10_000);
    };
    return { state, stop, tick };
  };

  it('refreshes on the visible cadence and stops', (t) => {
    const { state, stop, tick } = run(t);
    tick(30_000);
    assert.equal(state.calls, 3);
    stop();
    tick(30_000);
    assert.equal(state.calls, 3);
  });

  it('pauses while hidden without a hidden cadence', (t) => {
    const { state, tick } = run(t);
    state.hidden = true;
    tick(120_000);
    assert.equal(state.calls, 0);
    state.hidden = false;
    tick(10_000);
    assert.equal(state.calls, 1);
  });

  it('runs without a document (React Native): never hidden', (t) => {
    assert.equal(typeof document, 'undefined');
    t.mock.timers.enable({ apis: ['setInterval', 'Date'] });
    let calls = 0;
    const stop = startLive(() => {
      calls += 1;
    }, 10_000);
    for (let at = 0; at < 3; at++) t.mock.timers.tick(10_000);
    stop();
    assert.equal(calls, 3);
  });

  it('slows to the hidden cadence while hidden', (t) => {
    const { state, tick } = run(t, 60_000);
    state.hidden = true;
    tick(180_000);
    assert.equal(state.calls, 3);
    state.hidden = false;
    tick(10_000);
    assert.equal(state.calls, 4);
  });
});
