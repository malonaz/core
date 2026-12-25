import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { create } from '@bufbuild/protobuf';
import { Code, ConnectError } from '@connectrpc/connect';
import { SearchSnippetSchema } from '@proto/malonaz/aip/v1/aip_pb';

import { REVALIDATE_STALE_MS } from '../revalidation';
import { book, flush, setup } from './harness';

const A = book('a');
const B = book('b');
const C = book('c');
const parent = 'organizations/1';

describe('collection', () => {
  it('is memoized by normalized params; the interceptor is latest-wins', () => {
    const { store } = setup();
    const first = async () => {};
    const second = async () => {};
    const collection = store.collection({ parent }, { interceptor: first });
    assert.equal(
      store.collection({ parent, orderBy: 'create_time asc', pageSize: 100 }),
      collection,
    );
    assert.equal(
      collection.interceptor,
      first,
      'no interceptor keeps the last',
    );
    store.collection({ parent }, { interceptor: second });
    assert.equal(collection.interceptor, second);
    assert.notEqual(store.collection({ parent, filter: 'x' }), collection);
    assert.deepEqual(collection.params, {
      parent,
      filter: '',
      orderBy: 'create_time asc',
      pageSize: 100,
    });
  });

  it('pages through the List RPC behind the interceptor', async () => {
    const { gateway, store } = setup();
    let release = () => {};
    const collection = store.collection(
      { parent, pageSize: 2 },
      {
        interceptor: () => new Promise<void>((resolve) => (release = resolve)),
      },
    );
    const first = collection.fetch();
    assert.equal(collection.loading.get(), true);
    assert.deepEqual(gateway.lists[0].request, {
      parent,
      filter: '',
      orderBy: 'create_time asc',
      pageSize: 2,
      pageToken: '',
    });
    gateway.lists[0].reply.resolve({ books: [A, B], nextPageToken: 't2' });
    await flush();
    assert.deepEqual(
      store.nameToResource.get(),
      new Map(),
      'gated by the interceptor',
    );
    release();
    await first;
    assert.deepEqual(collection.books.get(), [A, B]);
    assert.equal(collection.hasNextPage.get(), true);
    const next = collection.fetchNextPage();
    void collection.fetchNextPage();
    assert.equal(gateway.lists.length, 2, 'concurrent pages dedup');
    assert.deepEqual(gateway.lists[1].request, {
      parent,
      filter: '',
      orderBy: 'create_time asc',
      pageSize: 2,
      pageToken: 't2',
    });
    gateway.lists[1].reply.resolve({ books: [C], nextPageToken: '' });
    await flush();
    release();
    await next;
    assert.deepEqual(collection.names.get(), [A.name, B.name, C.name]);
    assert.equal(collection.hasNextPage.get(), false);
    await collection.fetchNextPage();
    assert.equal(gateway.lists.length, 2, 'no more pages');
  });

  it('commits errors into state and retries on fetchNextPage', async () => {
    const { gateway, store } = setup();
    const collection = store.collection({ parent });
    const first = collection.fetch();
    gateway.lists[0].reply.reject(new Error('down'));
    await first;
    assert.deepEqual(
      collection.error.get(),
      ConnectError.from(new Error('down')),
    );
    assert.equal(collection.loading.get(), false);
    void collection.fetchNextPage();
    assert.equal(collection.error.get(), undefined);
    assert.equal(gateway.lists.length, 2);
  });

  it('discards a page that a reset superseded', async () => {
    const { gateway, store } = setup();
    const collection = store.collection({ parent });
    const stale = collection.fetch();
    collection.reset();
    const fresh = collection.fetch();
    gateway.lists[1].reply.resolve({ books: [B], nextPageToken: '' });
    await fresh;
    gateway.lists[0].reply.resolve({ books: [A], nextPageToken: '' });
    await stale;
    assert.deepEqual(collection.names.get(), [B.name]);
    assert.equal(store.observe(A.name).get(), A, 'the cache still ingests it');
  });

  it('injects at the front or in order, skipping the interceptor', async () => {
    const { gateway, store } = setup();
    let intercepted = 0;
    const collection = store.collection(
      { parent },
      { interceptor: async () => void intercepted++ },
    );
    void collection.fetch();
    gateway.lists[0].reply.resolve({ books: [B], nextPageToken: '' });
    await flush();
    collection.inject(C);
    assert.deepEqual(collection.names.get(), [C.name, B.name]);
    collection.inject(A, (x, y) => x.name.localeCompare(y.name));
    assert.deepEqual(collection.names.get(), [A.name, B.name, C.name]);
    assert.equal(intercepted, 1);
  });
});

describe('invalidateCollections', () => {
  const loaded = async () => {
    const env = setup();
    const collection = env.store.collection({ parent });
    const fetch = collection.fetch();
    env.gateway.lists[0].reply.resolve({ books: [A, B], nextPageToken: '' });
    await fetch;
    return { ...env, collection };
  };

  it('revalidates retained collections now, as a silent atomic swap', async () => {
    const { gateway, store, collection } = await loaded();
    collection.retain();
    store.invalidateCollections((params) => params.parent === 'elsewhere');
    assert.equal(gateway.lists.length, 1, 'scoped out');
    store.invalidateCollections();
    assert.equal(gateway.lists.length, 2);
    assert.equal(collection.loading.get(), false);
    assert.deepEqual(collection.names.get(), [A.name, B.name]);
    gateway.lists[1].reply.resolve({ books: [C, A], nextPageToken: '' });
    await flush();
    assert.deepEqual(collection.names.get(), [C.name, A.name]);
  });

  it('recovers a passing failure of a first page silently when a cadence asks, never otherwise', async (t) => {
    t.mock.method(Date, 'now', () => 10 * REVALIDATE_STALE_MS);
    const { gateway, store } = setup();
    const collection = store.collection({ parent });
    const fetch = collection.fetch();
    gateway.lists[0].reply.reject(new Error('blip'));
    await fetch;
    collection.retain();
    const error = collection.error.get();
    store.revalidateObserved();
    await collection.revalidate();
    assert.equal(
      gateway.lists.length,
      1,
      'the sweep and a plain revalidate leave it',
    );
    const retry = collection.revalidate({ recover: true });
    assert.equal(gateway.lists.length, 2);
    assert.equal(collection.loading.get(), false, 'no loading shown');
    assert.equal(collection.error.get(), error, 'the error stays');
    gateway.lists[1].reply.reject(new Error('blip again'));
    await retry;
    assert.equal(
      collection.error.get(),
      error,
      'a failed retry changes nothing',
    );
    const again = collection.revalidate({ recover: true });
    gateway.lists[2].reply.resolve({ books: [A], nextPageToken: '' });
    await again;
    assert.equal(collection.error.get(), undefined);
    assert.deepEqual(collection.names.get(), [A.name]);
  });

  it('never re-sends a first page refused for good', async () => {
    const { gateway, store } = setup();
    const collection = store.collection({ parent });
    const fetch = collection.fetch();
    gateway.lists[0].reply.reject(
      new ConnectError('not yours', Code.PermissionDenied),
    );
    await fetch;
    collection.retain();
    await collection.revalidate({ recover: true });
    assert.equal(gateway.lists.length, 1);
  });

  it('leaves a failed first page to its hook on invalidation, as before', async () => {
    const { gateway, store } = setup();
    const collection = store.collection({ parent });
    const first = collection.fetch();
    gateway.lists[0].reply.reject(new Error('down'));
    await first;
    collection.retain();
    store.invalidateCollections();
    assert.equal(gateway.lists.length, 1);
  });

  it('keeps the flag on unmounted collections for their next fetch', async () => {
    const { gateway, store, collection } = await loaded();
    store.invalidateCollections();
    assert.equal(gateway.lists.length, 1);
    await collection.fetch();
    assert.equal(gateway.lists.length, 2, 'stale-while-revalidate on mount');
    assert.deepEqual(collection.names.get(), [A.name, B.name]);
    // A failed revalidation keeps the stale rows and the flag.
    gateway.lists[1].reply.reject(new Error('offline'));
    await flush();
    assert.equal(collection.error.get(), undefined);
    await collection.fetch();
    assert.equal(gateway.lists.length, 3);
  });
});

describe('revalidation emits only what changed', () => {
  const watched = async () => {
    const env = setup();
    const collection = env.store.collection({ parent });
    const fetch = collection.fetch();
    env.gateway.lists[0].reply.resolve({ books: [A, B], nextPageToken: '' });
    await fetch;
    const emitted = { names: 0, rows: 0 };
    collection.names.subscribe(() => {
      emitted.names += 1;
    });
    collection.books.subscribe(() => {
      emitted.rows += 1;
    });
    const revalidate = async (books: (typeof A)[]) => {
      const pass = collection.revalidate();
      env.gateway.lists.at(-1)?.reply.resolve({ books, nextPageToken: '' });
      await pass;
    };
    return { ...env, collection, emitted, revalidate };
  };

  it('emits nothing for an unchanged answer', async () => {
    const { collection, emitted, revalidate } = await watched();
    const names = collection.names.get();
    await revalidate([book('a'), book('b')]);
    assert.equal(collection.names.get(), names);
    assert.deepEqual(emitted, { names: 0, rows: 0 });
  });

  it('emits nothing for an unchanged answer to an invalidation', async () => {
    const { store, collection, emitted, gateway } = await watched();
    collection.retain();
    store.invalidateCollections();
    gateway.lists.at(-1)?.reply.resolve({
      books: [book('a'), book('b')],
      nextPageToken: '',
    });
    await flush();
    assert.deepEqual(emitted, { names: 0, rows: 0 });
  });

  it('emits the rows alone for a changed row in the same membership', async () => {
    const { emitted, revalidate } = await watched();
    await revalidate([book('a', { etag: 'e2' }), book('b')]);
    assert.deepEqual(emitted, { names: 0, rows: 1 });
  });

  it('emits the rows once when a row and the membership both change', async () => {
    const { emitted, revalidate } = await watched();
    await revalidate([book('a', { etag: 'e2' }), C]);
    assert.deepEqual(emitted, { names: 1, rows: 1 });
  });

  it('emits nothing when another resource in the store changes', async () => {
    const { store, emitted } = await watched();
    store.set(book('z', { etag: 'e2' }));
    assert.deepEqual(emitted, { names: 0, rows: 0 });
  });

  it('emits both for a changed membership', async () => {
    const { emitted, revalidate } = await watched();
    await revalidate([book('a'), C]);
    assert.deepEqual(emitted, { names: 1, rows: 1 });
  });
});

describe('revalidation racing a write', () => {
  const loaded = async () => {
    const env = setup();
    const collection = env.store.collection({ parent });
    const fetch = collection.fetch();
    env.gateway.lists[0].reply.resolve({ books: [A, B], nextPageToken: '' });
    await fetch;
    collection.retain();
    return { ...env, collection };
  };

  it('reads again instead of committing pages that predate the write', async () => {
    const { gateway, store, collection } = await loaded();
    void collection.revalidate();
    // A write lands while the pass is out, then invalidates.
    const fresh = book('a', { etag: 'e2' });
    const sync = store.syncBook({ name: A.name });
    gateway.mutations[0].reply.resolve(fresh);
    await sync;
    store.invalidateCollections();
    // The pass read the old row and membership before the write.
    gateway.lists[1].reply.resolve({ books: [A, B], nextPageToken: '' });
    await flush();
    assert.equal(
      store.observe(A.name).get(),
      fresh,
      'the stale row is skipped',
    );
    assert.deepEqual(collection.names.get(), [A.name, B.name], 'not committed');
    assert.equal(gateway.lists.length, 3, 'read again');
    gateway.lists[2].reply.resolve({ books: [B], nextPageToken: '' });
    await flush();
    assert.deepEqual(collection.names.get(), [B.name]);
    assert.equal(gateway.lists.length, 3);
  });

  it('queues one more pass for an invalidation during a pass', async () => {
    const { gateway, store, collection } = await loaded();
    void collection.revalidate();
    store.invalidateCollections();
    store.invalidateCollections();
    assert.equal(gateway.lists.length, 2);
    gateway.lists[1].reply.resolve({ books: [A, B], nextPageToken: '' });
    await flush();
    assert.equal(gateway.lists.length, 3);
    gateway.lists[2].reply.resolve({ books: [C], nextPageToken: '' });
    await flush();
    assert.deepEqual(collection.names.get(), [C.name]);
    assert.equal(gateway.lists.length, 3);
  });
});

describe('background revalidation', () => {
  it('refetches on mount and visibility once older than the window', async (t) => {
    const now = { value: 1_000_000 };
    t.mock.method(Date, 'now', () => now.value);
    const { gateway, store } = setup();
    const collection = store.collection({ parent });
    const fetch = collection.fetch();
    gateway.lists[0].reply.resolve({ books: [A], nextPageToken: '' });
    await fetch;
    await collection.fetch();
    collection.retain();
    store.revalidateObserved();
    assert.equal(gateway.lists.length, 1, 'fresh');
    now.value += REVALIDATE_STALE_MS;
    store.revalidateObserved();
    assert.equal(gateway.lists.length, 2, 'retained and stale');
    gateway.lists[1].reply.resolve({ books: [A, B], nextPageToken: '' });
    await flush();
    assert.deepEqual(collection.names.get(), [A.name, B.name]);
    now.value += REVALIDATE_STALE_MS;
    collection.release();
    store.revalidateObserved();
    assert.equal(gateway.lists.length, 2, 'released');
    await collection.fetch();
    assert.equal(gateway.lists.length, 3, 'stale on mount');
  });
});

describe('search', () => {
  it('settles empty without an RPC for a tokenless query', async () => {
    const { gateway, store } = setup();
    const search = store.searchBooks({ parent, query: ' ?! ' });
    await search.fetch();
    assert.equal(search.initialized.get(), true);
    assert.equal(gateway.searches.length, 0);
  });

  it('commits snippets with each page and clears them on reset', async () => {
    const { gateway, store } = setup();
    const search = store.searchBooks({ parent, query: 'jane' });
    assert.notEqual(store.searchBooks({ parent, query: 'jane' }), search);
    const fetch = search.fetch();
    assert.deepEqual(gateway.searches[0].request, {
      parent,
      query: 'jane',
      includeSnippets: false,
      pageToken: '',
    });
    gateway.searches[0].reply.resolve({
      books: [A, B],
      // B's snippet has no matches: dropped.
      snippets: [
        create(SearchSnippetSchema, { matches: [{ path: 'title' }] }),
        create(SearchSnippetSchema, { matches: [] }),
      ],
      nextPageToken: '',
    });
    await fetch;
    assert.deepEqual(search.names.get(), [A.name, B.name]);
    assert.deepEqual(
      search.snippets.get(),
      new Map([
        [A.name, create(SearchSnippetSchema, { matches: [{ path: 'title' }] })],
      ]),
    );
    search.reset();
    assert.deepEqual(search.snippets.get(), new Map());
    assert.deepEqual(search.names.get(), []);
  });
});
