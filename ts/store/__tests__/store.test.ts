import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Code, ConnectError } from '@connectrpc/connect';

import { REVALIDATE_BATCH_LIMIT, REVALIDATE_STALE_MS } from '../revalidation';
import { book, flush, setup } from './harness';

const A = book('a');
const B = book('b');

describe('get', () => {
  it('serves the cache after the first fetch', async () => {
    const { gateway, store } = setup();
    const pending = store.get(A.name);
    gateway.gets[0].reply.resolve(A);
    assert.equal(await pending, A);
    assert.equal(await store.get(A.name), A);
    assert.equal(gateway.gets.length, 1);
  });

  it('dedups concurrent reads; only the first interceptor runs', async () => {
    const { gateway, store } = setup();
    const ran: string[] = [];
    const first = store.get(A.name, {
      interceptor: async () => void ran.push('first'),
    });
    const second = store.get(A.name, {
      interceptor: async () => void ran.push('second'),
    });
    gateway.gets[0].reply.resolve(A);
    assert.deepEqual(await Promise.all([first, second]), [A, A]);
    assert.equal(gateway.gets.length, 1);
    assert.deepEqual(ran, ['first']);
  });

  it('commits only after the interceptor resolves', async () => {
    const { gateway, store } = setup();
    let release = () => {};
    const pending = store.get(A.name, {
      interceptor: () => new Promise<void>((resolve) => (release = resolve)),
    });
    gateway.gets[0].reply.resolve(A);
    await flush();
    assert.equal(store.nameToResource.get().has(A.name), false);
    assert.equal(store.loadingNameSet.get().has(A.name), true);
    release();
    assert.equal(await pending, A);
    assert.equal(store.loadingNameSet.get().has(A.name), false);
  });

  it('fails atomically when the interceptor rejects', async () => {
    const { gateway, store } = setup();
    const pending = store.get(A.name, {
      interceptor: async () => {
        throw new ConnectError('join failed', Code.Unavailable);
      },
    });
    gateway.gets[0].reply.resolve(A);
    await assert.rejects(pending, /join failed/);
    assert.equal(store.nameToResource.get().has(A.name), false);
    assert.deepEqual(
      store.nameToError.get(),
      new Map([[A.name, new ConnectError('join failed', Code.Unavailable)]]),
    );
    // The next read retries the fetch and clears the error.
    const retry = store.get(A.name);
    assert.equal(store.nameToError.get().has(A.name), false);
    gateway.gets[1].reply.resolve(A);
    assert.equal(await retry, A);
  });

  it('surfaces RPC errors as ConnectErrors on the name', async () => {
    const { gateway, store } = setup();
    const pending = store.get(A.name);
    gateway.gets[0].reply.reject(new Error('boom'));
    await assert.rejects(pending, /boom/);
    assert.deepEqual(
      store.observeError(A.name).get(),
      ConnectError.from(new Error('boom')),
    );
  });
});

describe('batchGet', () => {
  it('fetches only uncached names and piggybacks on inflight gets', async () => {
    const { gateway, store } = setup();
    const ran: string[][] = [];
    const single = store.get(A.name);
    const batch = store.batchGet([A.name, B.name, B.name], {
      interceptor: async (resources) =>
        void ran.push(resources.map((r) => r.name)),
    });
    assert.deepEqual(gateway.batchGets[0].names, [B.name]);
    gateway.batchGets[0].reply.resolve({ books: [B] });
    gateway.gets[0].reply.resolve(A);
    assert.deepEqual(await batch, [A, B, B]);
    assert.equal(await single, A);
    assert.deepEqual(ran, [[B.name]]);
    // A get for a batch-inflight name joins the batch.
    const c = book('c');
    const batch2 = store.batchGet([c.name]);
    const get2 = store.get(c.name);
    gateway.batchGets[1].reply.resolve({ books: [c] });
    assert.equal(await get2, c);
    await batch2;
    assert.equal(gateway.gets.length, 1);
  });

  it('is atomic: a failure errors every fetched name', async () => {
    const { gateway, store } = setup();
    const pending = store.batchGet([A.name, B.name]);
    gateway.batchGets[0].reply.reject(
      new ConnectError('nope', Code.PermissionDenied),
    );
    await assert.rejects(pending, (err) => err instanceof ConnectError);
    assert.deepEqual(
      store.observeManyError([B.name]).get(),
      new ConnectError('nope', Code.PermissionDenied),
    );
    assert.deepEqual(store.observeMany([A.name, B.name]).get(), new Map());
  });

  it('returns [] without an RPC for no names', async () => {
    const { gateway, store } = setup();
    assert.deepEqual(await store.batchGet([]), []);
    assert.equal(gateway.batchGets.length, 0);
  });
});

describe('commits', () => {
  it('keep map identity for unchanged content and replace on change', async () => {
    const { gateway, store } = setup();
    const sync = (c = A) => {
      const pending = store.syncBook({ name: c.name });
      gateway.mutations.at(-1)?.reply.resolve(c);
      return pending;
    };
    await sync();
    const map = store.nameToResource.get();
    await sync(book('a'));
    assert.equal(store.nameToResource.get(), map, 'same etag and joins');
    await sync(book('a', { title: 'Jane' }));
    assert.notEqual(store.nameToResource.get(), map, 'a join moved');
    const joined = store.nameToResource.get();
    await sync(book('a', { title: 'Jane', etag: '' }));
    assert.notEqual(store.nameToResource.get(), joined, 'empty etag');
  });

  it('ingests a resource read elsewhere and clears its error', async () => {
    const { gateway, store } = setup();
    const pending = store.get(A.name);
    gateway.gets[0].reply.reject(new Error('nope'));
    await assert.rejects(pending);
    const fresh = book('a', { etag: 'e2' });
    store.ingest(fresh);
    assert.equal(store.observe(A.name).get(), fresh);
    assert.equal(store.observeError(A.name).get(), undefined);
  });
});

describe('set', () => {
  it('caches a resource another RPC answered with, without fetching', async () => {
    const { gateway, store } = setup();
    assert.equal(store.set(A), A);
    assert.equal(await store.get(A.name), A);
    assert.equal(gateway.gets.length, 0);
  });
});

describe('updateResource', () => {
  const cached = async () => {
    const env = setup();
    const pending = env.store.get(A.name);
    env.gateway.gets[0].reply.resolve(book('a', { title: 'Ann' }));
    await pending;
    return env;
  };
  const rename = {
    book: { name: A.name, title: 'Bea', etag: '' },
    updateMask: { paths: ['title'] },
  };

  it('previews before the RPC, preserving the etag; the server wins', async () => {
    const { gateway, store } = await cached();
    const pending = store.updateBook(rename, { optimistic: true });
    assert.deepEqual(store.observe(A.name).get(), book('a', { title: 'Bea' }));
    const server = book('a', { title: 'Bee', etag: 'e2' });
    gateway.mutations[0].reply.resolve(server);
    assert.equal(await pending, server);
    assert.equal(store.observe(A.name).get(), server);
  });

  it('rolls back on failure', async () => {
    const { gateway, store } = await cached();
    const before = store.observe(A.name).get();
    const pending = store.updateBook(rename, { optimistic: true });
    gateway.mutations[0].reply.reject(new Error('rejected'));
    await assert.rejects(pending, /rejected/);
    assert.equal(store.observe(A.name).get(), before);
  });

  it('never rolls back over a newer write', async () => {
    const { gateway, store } = await cached();
    const pending = store.updateBook(rename, { optimistic: true });
    const newer = store.syncBook({ name: A.name });
    const fresh = book('a', { title: 'Cy', etag: 'e3' });
    gateway.mutations[1].reply.resolve(fresh);
    await newer;
    gateway.mutations[0].reply.reject(new Error('rejected'));
    await assert.rejects(pending);
    assert.equal(store.observe(A.name).get(), fresh);
  });

  it('skips the preview without a mask or a cached entry', async () => {
    const { store } = await cached();
    const before = store.observe(A.name).get();
    void store.updateBook({ book: rename.book }, { optimistic: true });
    assert.equal(store.observe(A.name).get(), before);
    void store.updateBook(
      { ...rename, book: { ...rename.book, name: B.name } },
      { optimistic: true },
    );
    assert.equal(store.observe(B.name).get(), undefined);
  });
});

describe('delete', () => {
  it('removes optimistically from cache and collections, restoring on failure', async () => {
    const { gateway, store } = setup();
    const collection = store.collection({ parent: 'organizations/1' });
    void collection.fetch();
    gateway.lists[0].reply.resolve({ books: [A, B], nextPageToken: '' });
    await flush();
    const pending = store.deleteBook({ name: A.name }, { optimistic: true });
    assert.equal(store.observe(A.name).get(), undefined);
    assert.deepEqual(collection.names.get(), [B.name]);
    gateway.mutations[0].reply.reject(new Error('nope'));
    await assert.rejects(pending);
    assert.equal(store.observe(A.name).get(), A);
    assert.deepEqual(collection.names.get(), [A.name, B.name]);
  });

  it('evicts the returned resource on a soft delete', async () => {
    const { gateway, store } = setup();
    const get = store.get(A.name);
    gateway.gets[0].reply.resolve(A);
    await get;
    const pending = store.deleteBook({ name: A.name });
    assert.equal(store.observe(A.name).get(), A, 'not optimistic');
    gateway.mutations[0].reply.resolve(A);
    assert.equal(await pending, A);
    assert.equal(store.observe(A.name).get(), undefined);
  });

  it('evicts the request name on a hard delete and resolves nothing', async () => {
    const { gateway, store } = setup();
    const get = store.get(A.name);
    gateway.gets[0].reply.resolve(A);
    await get;
    const pending = store.purgeBook({ name: A.name });
    gateway.mutations[0].reply.resolve(book('ignored'));
    assert.equal(await pending, undefined);
    assert.equal(store.observe(A.name).get(), undefined);
  });
});

describe('batch', () => {
  const listed = async () => {
    const env = setup();
    const collection = env.store.collection({ parent: 'organizations/1' });
    void collection.fetch();
    env.gateway.lists[0].reply.resolve({ books: [A, B], nextPageToken: '' });
    await flush();
    return { ...env, collection };
  };
  const names = [A.name, B.name];

  it('evicts every name on a batch delete', async () => {
    const { gateway, store, collection } = await listed();
    const pending = store.purgeBooks({ names });
    assert.equal(store.observe(A.name).get(), A, 'not optimistic');
    gateway.batchMutations[0].reply.resolve({ books: [] });
    assert.equal(await pending, undefined);
    assert.equal(store.observe(A.name).get(), undefined);
    assert.equal(store.observe(B.name).get(), undefined);
    assert.deepEqual(collection.names.get(), []);
  });

  it('restores every optimistic removal when the batch delete fails', async () => {
    const { gateway, store, collection } = await listed();
    const pending = store.purgeBooks({ names }, { optimistic: true });
    assert.deepEqual(collection.names.get(), []);
    gateway.batchMutations[0].reply.reject(new Error('nope'));
    await assert.rejects(pending);
    assert.equal(store.observe(A.name).get(), A);
    assert.equal(store.observe(B.name).get(), B);
    assert.deepEqual(collection.names.get(), names);
  });

  it('commits every resource a batch custom method returns', async () => {
    const { gateway, store } = await listed();
    const fresh = [book('a', { etag: 'e2' }), book('b', { etag: 'e2' })];
    const pending = store.syncBooks({ names });
    gateway.batchMutations[0].reply.resolve({ books: fresh });
    assert.deepEqual(await pending, fresh);
    assert.equal(store.observe(A.name).get(), fresh[0]);
    assert.equal(store.observe(B.name).get(), fresh[1]);
  });
});

describe('createResource', () => {
  it('dedups on request_id and forgets failures', async () => {
    const { gateway, store } = setup();
    const first = store.createBook({ requestId: 'r1' });
    const again = store.createBook({ requestId: 'r1' });
    assert.equal(gateway.mutations.length, 1);
    gateway.mutations[0].reply.reject(new Error('flaky'));
    await assert.rejects(first);
    await assert.rejects(again);
    const retry = store.createBook({ requestId: 'r1' });
    assert.equal(gateway.mutations.length, 2);
    gateway.mutations[1].reply.resolve(A);
    assert.equal(await retry, A);
    assert.equal(await store.createBook({ requestId: 'r1' }), A);
    assert.equal(gateway.mutations.length, 2);
    assert.equal(store.observe(A.name).get(), A);
    void store.createBook({});
    void store.createBook({});
    assert.equal(gateway.mutations.length, 4, 'no request_id, no dedup');
  });
});

describe('revalidation', () => {
  const observed = async (now: { value: number }, names: string[]) => {
    const env = setup();
    const pending = env.store.batchGet(names);
    env.gateway.batchGets[0].reply.resolve({
      books: names.map((n) => book(n.split('/').at(-1) ?? n)),
    });
    await pending;
    for (const name of names) env.store.retain(name);
    now.value += REVALIDATE_STALE_MS;
    return env;
  };

  it('refetches stale retained names in silent chunks', async (t) => {
    const now = { value: 1_000_000 };
    t.mock.method(Date, 'now', () => now.value);
    const names = Array.from(
      { length: REVALIDATE_BATCH_LIMIT + 1 },
      (_, i) => book(`c${i}`).name,
    );
    const { gateway, store } = await observed(now, names);
    store.release(names[0]);
    store.revalidateObserved();
    assert.deepEqual(
      gateway.batchGets.slice(1).map((b) => b.names.length),
      [REVALIDATE_BATCH_LIMIT],
      'released names are skipped',
    );
    // Concurrent reads piggyback on the revalidation; a failure keeps the stale
    // entries and never touches loading or error state.
    assert.deepEqual(store.loadingNameSet.get(), new Set());
    gateway.batchGets[1].reply.reject(new Error('offline'));
    await flush();
    assert.deepEqual(store.nameToError.get(), new Map());
    assert.deepEqual([...store.nameToResource.get().keys()], names);
    // Still stale: the next sweep retries; a success stamps freshness.
    store.revalidateObserved();
    assert.equal(gateway.batchGets.length, 3);
    gateway.batchGets[2].reply.resolve({ books: [] });
    await flush();
    store.revalidateObserved();
    assert.equal(
      gateway.batchGets.length,
      4,
      'an empty response stamps nothing',
    );
    gateway.batchGets[3].reply.resolve({
      books: names.slice(1).map((n) => book(n.split('/').at(-1) ?? n)),
    });
    await flush();
    store.revalidateObserved();
    assert.equal(gateway.batchGets.length, 4, 'fresh entries are skipped');
  });

  it('invalidate refetches observed names in place and evicts the rest', async (t) => {
    const now = { value: 1_000_000 };
    t.mock.method(Date, 'now', () => now.value);
    const { gateway, store } = await observed(now, [A.name, B.name]);
    store.release(B.name);
    await store.invalidate(B.name);
    assert.equal(store.observe(B.name).get(), undefined);
    const refetch = store.invalidate(A.name);
    assert.deepEqual(store.observe(A.name).get(), A, 'stale stays on screen');
    assert.equal(
      store.invalidate(A.name),
      refetch,
      'joins the inflight refetch',
    );
    gateway.batchGets[1].reply.resolve({
      books: [book('a', { etag: 'e2' })],
    });
    await refetch;
    assert.deepEqual(store.observe(A.name).get(), book('a', { etag: 'e2' }));
  });

  it('invalidate refetches a row of a list on screen in place', async () => {
    const { gateway, store } = setup();
    const collection = store.collection({ parent: 'organizations/1' });
    const fetch = collection.fetch();
    gateway.lists[0].reply.resolve({ books: [A], nextPageToken: '' });
    await fetch;
    void store.invalidate(A.name);
    assert.equal(store.observe(A.name).get(), undefined, 'off screen: evicted');
    store.set(A);
    collection.retain();
    const refetch = store.invalidate(A.name);
    assert.deepEqual(collection.books.get(), [A], 'the row stays');
    assert.deepEqual(gateway.batchGets[0].names, [A.name]);
    gateway.batchGets[0].reply.resolve({
      books: [book('a', { etag: 'e2' })],
    });
    await refetch;
    assert.deepEqual(collection.books.get(), [book('a', { etag: 'e2' })]);
  });
  it('re-reads cached names in place, in one batch, evicting none', async () => {
    const { gateway, store } = setup();
    const collection = store.collection({ parent: 'organizations/1' });
    const fetch = collection.fetch();
    const C = book('c');
    gateway.lists[0].reply.resolve({ books: [A, B, C], nextPageToken: '' });
    await fetch;
    // A list off screen: its rows are observed nowhere, and stay.
    const refetch = store.revalidate([
      A.name,
      B.name,
      'organizations/1/books/z',
    ]);
    assert.equal(gateway.batchGets.length, 1);
    assert.deepEqual(gateway.batchGets[0].names, [A.name, B.name]);
    assert.equal(store.observe(A.name).get(), A, 'shown until it lands');
    gateway.batchGets[0].reply.resolve({
      books: [book('a', { etag: 'e2' }), book('b', { etag: 'e2' })],
    });
    await refetch;
    assert.deepEqual(collection.books.get(), [
      book('a', { etag: 'e2' }),
      book('b', { etag: 'e2' }),
      C,
    ]);
  });
});
