import { ConnectError } from '@connectrpc/connect';
import { useEffect, useMemo, useRef, useSyncExternalStore } from 'react';
import { onAppVisible, REVALIDATE_STALE_MS } from './revalidation';

// What is no resource (Compute* views, tokens, links) has no store to hold it,
// so useRpc holds it on the stores' model: an answer is shown until replaced
// (only clearRpcs drops one), and revalidated in the background on mount
// (once older than REVALIDATE_STALE_MS, a throttle), when the app is visible
// again, and on invalidation (invalidateRpcs, or a summarized store's lists).

export interface RpcOptions {
  // Asked once per session, never revalidated: an answer that never changes
  // or costs to ask (a geocoded address, a drafted greeting).
  once?: boolean;
  // A preview a commit acts on: each reader asks anew and never shows an
  // earlier answer.
  fresh?: boolean;
  // The stores whose lists this read summarizes: their invalidateCollections
  // (a write changed them) revalidates it.
  revalidateOn?: readonly CollectionsSource[];
}

export interface CollectionsSource {
  onCollectionsInvalidated(listener: () => void): () => void;
}

export type RpcFetch<T> = (signal: AbortSignal) => Promise<T>;

interface Read {
  // In flight, if any.
  inflight?: {
    promise: Promise<unknown>;
    controller: AbortController;
    // Readers waiting on it: the last to leave aborts it.
    holders: number;
  };
  // What landed, and when.
  settled?: { data: unknown; at: number };
  // Invalidated: the next read asks whatever the throttle says.
  stale: boolean;
}
// In recency order: answers no reader shows are dropped past HELD_MAX.
const reads = new Map<string, Read>();
export const HELD_MAX = 200;
// Each summarized store, subscribed once, and the keys it revalidates.
const watched = new Map<
  CollectionsSource,
  { keys: Set<string>; stop: () => void }
>();

const readOf = (key: string): Read => {
  const read = reads.get(key) ?? { stale: false };
  reads.set(key, read);
  return read;
};

// Whether `read`'s answer is due again: invalidated, or past the throttle.
const due = (read: Read, { once }: RpcOptions, now: number) =>
  !read.settled ||
  (!once && (read.stale || now - read.settled.at >= REVALIDATE_STALE_MS));

const watch = (key: string, { revalidateOn = [] }: RpcOptions) => {
  for (const source of revalidateOn) {
    let entry = watched.get(source);
    if (!entry) {
      const keys = new Set<string>();
      const stop = source.onCollectionsInvalidated(() => {
        void invalidateRpcs((candidate) => keys.has(candidate));
      });
      entry = { keys, stop };
      watched.set(source, entry);
    }
    entry.keys.add(key);
  }
};

// Drops the least recent answers no mounted reader shows, past HELD_MAX.
const evict = () => {
  for (const [key, read] of reads) {
    if (reads.size <= HELD_MAX) return;
    if (!mounted.has(key) && !read.inflight) reads.delete(key);
  }
};

// Joins `key`'s read in flight, else asks; holds it until `release`.
// A `fresh` answer is never held: no later reader may show it.
const ask = (
  key: string,
  fetch: RpcFetch<unknown>,
  { fresh }: RpcOptions,
): { promise: Promise<unknown>; release: () => void } => {
  const read = readOf(key);
  if (!read.inflight) {
    const controller = new AbortController();
    const inflight = {
      promise: fetch(controller.signal),
      controller,
      holders: 0,
    };
    read.inflight = inflight;
    inflight.promise.then(
      (data) => {
        // Detached (invalidated) or forgotten (clearRpcs): never held.
        if (read.inflight !== inflight || reads.get(key) !== read) return;
        read.inflight = undefined;
        read.stale = false;
        if (fresh) return;
        read.settled = { data, at: Date.now() };
        // Most recent last.
        reads.delete(key);
        reads.set(key, read);
        evict();
      },
      () => {
        if (read.inflight === inflight) read.inflight = undefined;
      },
    );
  }
  const inflight = read.inflight;
  inflight.holders += 1;
  let released = false;
  return {
    promise: inflight.promise,
    release: () => {
      if (released) return;
      released = true;
      inflight.holders -= 1;
      if (inflight.holders === 0 && read.inflight === inflight) {
        read.inflight = undefined;
        inflight.controller.abort();
      }
    },
  };
};

/**
 * useRpc's read outside React: what is held, revalidated behind it when due;
 * only a key never answered waits.
 */
export const readRpc = async <T>(
  key: string,
  fetch: RpcFetch<T>,
  options: RpcOptions = {},
): Promise<T> => {
  watch(key, options);
  const read = readOf(key);
  const held = read.settled;
  if (held && !options.fresh && !due(read, options, Date.now())) {
    return held.data as T;
  }
  const { promise, release } = ask(key, fetch, options);
  promise.then(release, release);
  if (held && !options.fresh) return held.data as T;
  return promise as Promise<T>;
};

/** What is held for `key`; never asks. */
export const peekRpc = <T>(key: string): T | undefined =>
  reads.get(key)?.settled?.data as T | undefined;

export interface RpcState<T> {
  data?: T;
  error?: ConnectError;
  loading: boolean;
}

interface Mounted {
  readonly shows: boolean;
  revalidate: () => Promise<void>;
  reset: () => void;
}
const mounted = new Map<string, Set<Mounted>>();

/**
 * One reader of a key, React-free (useRpc wraps it): starts from what is held
 * (a skeleton only on a key's first read), and only its latest request may
 * settle it.
 */
export class RpcReader<T> implements Mounted {
  state: RpcState<T>;
  private request = 0;
  private release?: () => void;
  private readonly listeners = new Set<() => void>();

  constructor(
    readonly key: string,
    private readonly fetch: RpcFetch<T>,
    private readonly options: RpcOptions = {},
  ) {
    const held = options.fresh ? undefined : reads.get(key)?.settled;
    this.state = held
      ? { data: held.data as T, loading: false }
      : { loading: true };
  }

  get shows(): boolean {
    return this.state.data !== undefined;
  }

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  private set(state: RpcState<T>) {
    this.state = state;
    for (const listener of this.listeners) listener();
  }

  // Asks (joining a read in flight); settles once it answers.
  private load(): Promise<void> {
    const id = ++this.request;
    watch(this.key, this.options);
    const { promise, release } = ask(this.key, this.fetch, this.options);
    // Joined before leaving the last one, so a read in flight is not aborted.
    this.release?.();
    this.release = release;
    if (this.state.data === undefined && !this.state.loading) {
      this.set({ loading: true });
    }
    return promise.then(
      (data) => {
        if (id !== this.request) return;
        release();
        this.set({ data: data as T, loading: false });
      },
      (error: unknown) => {
        if (id !== this.request) return;
        release();
        // A failed revalidation keeps what is shown.
        this.set(
          this.state.data !== undefined
            ? { data: this.state.data, loading: false }
            : { error: ConnectError.from(error), loading: false },
        );
      },
    );
  }

  /** Asks again if due (or nothing is shown), keeping what is shown. */
  revalidate = (): Promise<void> => {
    const read = readOf(this.key);
    const shown = this.state.data !== undefined;
    if (shown && !due(read, this.options, Date.now()) && !read.inflight) {
      return Promise.resolve();
    }
    return this.load();
  };

  /** Drops what is shown and asks again. */
  reset = () => {
    this.set({ loading: true });
    void this.load();
  };

  start() {
    watch(this.key, this.options);
    const readers = mounted.get(this.key) ?? new Set<Mounted>();
    readers.add(this);
    mounted.set(this.key, readers);
    void (this.options.fresh ? this.load() : this.revalidate());
  }

  /** Stops listening: an answer on its way is dropped (and aborted if no one else waits). */
  dispose() {
    this.request += 1;
    this.release?.();
    this.release = undefined;
    const readers = mounted.get(this.key);
    readers?.delete(this);
    if (readers?.size === 0) mounted.delete(this.key);
  }
}

/**
 * Marks the answers `matches` picks (every one by default) stale: a mounted
 * reader asks again, keeping what it shows until the answer lands (pull to
 * refresh); an unmounted one on its next mount. Settles once they all have.
 */
export const invalidateRpcs = async (
  matches: (key: string) => boolean = () => true,
): Promise<void> => {
  for (const [key, read] of reads) {
    if (!matches(key)) continue;
    read.stale = true;
    // A read in flight may predate the write: the next ask starts anew (those
    // waiting on it keep it, unaborted).
    read.inflight = undefined;
  }
  await Promise.all(
    [...mounted]
      .filter(([key]) => matches(key))
      .flatMap(([, readers]) =>
        [...readers].map((reader) => reader.revalidate()),
      ),
  );
};

/**
 * Forgets every answer (a user switch or sign-out): reads in flight are
 * aborted and their answers dropped, and every mounted reader starts over
 * from loading, never showing what the previous user saw.
 */
export const clearRpcs = () => {
  for (const read of reads.values()) {
    read.inflight?.controller.abort();
    read.inflight = undefined;
  }
  reads.clear();
  for (const { stop } of watched.values()) stop();
  watched.clear();
  for (const readers of mounted.values()) {
    for (const reader of readers) reader.reset();
  }
};

// Back in view: what is shown and due is asked again, as the stores' sweep.
// A reader in error keeps its retry surface (never silently retried).
onAppVisible(() => {
  for (const readers of mounted.values()) {
    for (const reader of readers) if (reader.shows) void reader.revalidate();
  }
});

export interface RpcResult<T> {
  data: T | undefined;
  loading: boolean;
  error: ConnectError | undefined;
  reset: () => void;
}

const IDLE: RpcState<never> = { loading: false };
const idleSubscribe = () => () => {};
const noop = () => {};

/** A read the stores don't cover, identified by `key`; no key asks for nothing. Unmounting aborts it. */
export const useRpc = <T>(
  key: string | undefined,
  fetch: RpcFetch<T>,
  options?: RpcOptions,
): RpcResult<T> => {
  // The key is the request's identity: a new closure each render asks nothing.
  const fetchRef = useRef(fetch);
  fetchRef.current = fetch;
  // biome-ignore lint/correctness/useExhaustiveDependencies: the key is the request identity; options go with it
  const reader = useMemo(
    () =>
      key
        ? new RpcReader<T>(key, (signal) => fetchRef.current(signal), options)
        : undefined,
    [key],
  );
  const state = useSyncExternalStore(
    reader?.subscribe ?? idleSubscribe,
    () => reader?.state ?? IDLE,
    () => reader?.state ?? IDLE,
  );
  useEffect(() => {
    if (!reader) return;
    reader.start();
    return () => reader.dispose();
  }, [reader]);
  return {
    data: state.data,
    error: state.error,
    loading: state.loading,
    reset: reader?.reset ?? noop,
  };
};
