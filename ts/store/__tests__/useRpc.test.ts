import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import {
  type CollectionsSource,
  clearRpcs,
  HELD_MAX,
  invalidateRpcs,
  peekRpc,
  RpcReader,
  readRpc,
} from '../useRpc';

// A fetch answered by hand, call by call.
const manual = () => {
  const calls: {
    signal: AbortSignal;
    answer: (value: string) => void;
    fail: (error: Error) => void;
  }[] = [];
  const fetch = (signal: AbortSignal) =>
    new Promise<string>((answer, fail) => {
      calls.push({ signal, answer, fail });
    });
  return { calls, fetch };
};

const settle = () => new Promise((resolve) => setImmediate(resolve));

// A reader whose first answer has landed.
const answered = async (key: string, answer = 'held') => {
  const { calls, fetch } = manual();
  const reader = new RpcReader(key, fetch);
  reader.start();
  calls[0]?.answer(answer);
  await settle();
  return { calls, fetch, reader };
};

describe('RpcReader', () => {
  it('shows a skeleton on a key’s first read only, then what is held', async () => {
    const { reader } = await answered('first');
    const again = new RpcReader('first', manual().fetch);
    assert.deepEqual(
      [reader.state, again.state],
      [
        { data: 'held', loading: false },
        { data: 'held', loading: false },
      ],
    );
    reader.dispose();
  });

  it('revalidates on mount past the throttle only, keeping what is held', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { reader } = await answered('throttled');
    reader.dispose();
    const { calls, fetch } = manual();
    const soon = new RpcReader('throttled', fetch);
    soon.start();
    const askedSoon = calls.length;
    soon.dispose();
    t.mock.timers.tick(30_000);
    const later = new RpcReader('throttled', fetch);
    later.start();
    const meanwhile = later.state;
    calls[0]?.answer('new');
    await settle();
    assert.deepEqual(
      [askedSoon, meanwhile, later.state],
      [0, { data: 'held', loading: false }, { data: 'new', loading: false }],
    );
    later.dispose();
  });

  it('holds an answer whatever its age', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { reader } = await answered('aged');
    reader.dispose();
    t.mock.timers.tick(24 * 60 * 60_000);
    assert.equal(peekRpc('aged'), 'held');
  });

  it('keeps what it shows when a revalidation fails', async () => {
    const { calls, reader } = await answered('kept');
    const refreshing = invalidateRpcs((key) => key === 'kept');
    calls[1]?.fail(new Error('down'));
    await refreshing;
    assert.deepEqual(reader.state, { data: 'held', loading: false });
    reader.dispose();
  });

  it('shows a first failure, and reset asks again from loading', async () => {
    const { calls, fetch } = manual();
    const reader = new RpcReader('reset', fetch);
    reader.start();
    calls[0]?.fail(new Error('down'));
    await settle();
    const failed = reader.state.error?.message;
    reader.reset();
    const resetting = reader.state;
    calls[1]?.answer('up');
    await settle();
    assert.deepEqual(
      [failed, resetting, reader.state],
      ['[unknown] down', { loading: true }, { data: 'up', loading: false }],
    );
    reader.dispose();
  });

  it('settles on its latest request only', async () => {
    const { calls, fetch } = manual();
    const reader = new RpcReader('race', fetch);
    reader.start();
    clearRpcs();
    calls[1]?.answer('latest');
    await settle();
    calls[0]?.answer('older');
    await settle();
    assert.deepEqual(reader.state, { data: 'latest', loading: false });
    reader.dispose();
  });

  it('aborts its read when the last reader leaves', () => {
    const { calls, fetch } = manual();
    const first = new RpcReader('aborted', fetch);
    const second = new RpcReader('aborted', fetch);
    first.start();
    second.start();
    first.dispose();
    const kept = calls[0]?.signal.aborted;
    second.dispose();
    assert.deepEqual(
      [calls.length, kept, calls[0]?.signal.aborted],
      [1, false, true],
    );
  });

  it('asks anew on every mount when fresh, never showing what is held', async () => {
    await answered('preview');
    const { calls, fetch } = manual();
    const reader = new RpcReader('preview', fetch, { fresh: true });
    reader.start();
    const opening = reader.state;
    calls[0]?.answer('current');
    await settle();
    assert.deepEqual(
      [opening, reader.state],
      [{ loading: true }, { data: 'current', loading: false }],
    );
    reader.dispose();
  });

  it('never asks again once answered when once', async (t) => {
    t.mock.timers.enable({ apis: ['Date'] });
    const { calls, fetch } = manual();
    const reader = new RpcReader('once', fetch, { once: true });
    reader.start();
    calls[0]?.answer('geocoded');
    await settle();
    t.mock.timers.tick(60 * 60_000);
    await invalidateRpcs((key) => key === 'once');
    assert.deepEqual(
      [calls.length, reader.state],
      [1, { data: 'geocoded', loading: false }],
    );
    reader.dispose();
  });

  it('revalidates when a summarized store’s lists are invalidated', async () => {
    const listeners = new Set<() => void>();
    const store: CollectionsSource = {
      onCollectionsInvalidated: (listener) => {
        listeners.add(listener);
        return () => listeners.delete(listener);
      },
    };
    const { calls, fetch } = manual();
    const reader = new RpcReader('summary', fetch, { revalidateOn: [store] });
    reader.start();
    calls[0]?.answer('3 unpaid');
    await settle();
    for (const listener of listeners) listener();
    calls[1]?.answer('2 unpaid');
    await settle();
    assert.deepEqual(reader.state, { data: '2 unpaid', loading: false });
    reader.dispose();
  });

  it('starts over from loading on clearRpcs, dropping answers from before', async () => {
    const { calls, reader } = await answered('cleared', 'previous user');
    const inflight = new RpcReader('cleared in flight', manual().fetch);
    inflight.start();
    clearRpcs();
    const cleared = reader.state;
    calls[1]?.answer('current user');
    await settle();
    assert.deepEqual(
      [cleared, reader.state, peekRpc('cleared in flight')],
      [{ loading: true }, { data: 'current user', loading: false }, undefined],
    );
    reader.dispose();
    inflight.dispose();
  });
});

describe('readRpc', () => {
  it('waits for a key’s first answer, then answers from what is held', async () => {
    const { calls, fetch } = manual();
    const first = readRpc('outside', fetch);
    calls[0]?.answer('usage');
    const answers = [await first, await readRpc('outside', fetch)];
    assert.deepEqual([answers, calls.length], [['usage', 'usage'], 1]);
  });
});

describe('invalidateRpcs', () => {
  it('asks anew when a read in flight predates the invalidation', async () => {
    const { calls, fetch } = manual();
    const reader = new RpcReader('mid-read', fetch);
    reader.start();
    const refreshing = invalidateRpcs((key) => key === 'mid-read');
    calls[0]?.answer('before the write');
    calls[1]?.answer('after the write');
    await refreshing;
    assert.deepEqual(
      [
        calls.length,
        calls[0]?.signal.aborted,
        reader.state,
        peekRpc('mid-read'),
      ],
      [
        2,
        false,
        { data: 'after the write', loading: false },
        'after the write',
      ],
    );
    reader.dispose();
  });
});

describe('held answers', () => {
  it('drops the least recent unread answers past HELD_MAX', async () => {
    clearRpcs();
    for (let index = 0; index <= HELD_MAX; index += 1) {
      await readRpc(`held ${index}`, () => Promise.resolve(index));
    }
    assert.deepEqual(
      [peekRpc('held 0'), peekRpc(`held ${HELD_MAX}`)],
      [undefined, HELD_MAX],
    );
  });

  it('never holds a fresh answer', async () => {
    const { calls, fetch } = manual();
    const reader = new RpcReader('fresh preview', fetch, { fresh: true });
    reader.start();
    calls[0]?.answer('price');
    await settle();
    assert.deepEqual(
      [reader.state, peekRpc('fresh preview')],
      [{ data: 'price', loading: false }, undefined],
    );
    reader.dispose();
  });
});
