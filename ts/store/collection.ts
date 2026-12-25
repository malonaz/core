import { Code, ConnectError } from '@connectrpc/connect';
import { Observable, observable } from 'micro-observables';

import { REVALIDATE_STALE_MS } from './revalidation';
import type { Interceptor, PageCall, Resource, ResourceCache } from './types';

export interface PageState {
  names: string[];
  nextPageToken: string;
  initialized: boolean;
  loading: boolean;
  error: ConnectError | undefined;
  // Invalidation is cache state, not an observer event: the flag lives on
  // the (module-lifetime) collection so a bump while nothing is mounted is
  // picked up by the next mount's fetch().
  stale: boolean;
}

export const INITIAL_PAGE_STATE: PageState = {
  names: [],
  nextPageToken: '',
  initialized: false,
  loading: false,
  error: undefined,
  stale: false,
};

// Rows resolved from the shared map. A select, not a compute: it memoizes on
// its inputs even while unobserved, so a list is one array until it changes;
// the same rows keep the same array whatever else in the map moved.
export const selectRows = <R>(
  names: Observable<readonly string[]>,
  cache: ResourceCache<R>,
): Observable<readonly R[]> => {
  let last: readonly R[] = [];
  return Observable.select([names, cache.nameToResource], (ns, map) => {
    const rows = ns.flatMap((n) => {
      const r = map.get(n);
      return r ? [r] : [];
    });
    if (rows.length !== last.length || rows.some((r, at) => r !== last[at]))
      last = rows;
    return last;
  });
};

const sameNames = (a: readonly string[], b: readonly string[]): boolean =>
  a.length === b.length && a.every((name, at) => name === b[at]);

// Refusals that reading again cannot change: a recovering cadence never re-sends them.
const PERMANENT_CODES: ReadonlySet<Code> = new Set([
  Code.PermissionDenied,
  Code.Unauthenticated,
  Code.InvalidArgument,
  Code.NotFound,
  Code.Unimplemented,
  Code.FailedPrecondition,
]);

const isPassing = (error: ConnectError | undefined): boolean =>
  !!error && !PERMANENT_CODES.has(error.code);

export interface RevalidateOptions {
  // Read again, silently, a first page that failed for a passing reason: what is
  // shown (the error) stays until a read succeeds; a refusal is never re-sent.
  recover?: boolean;
}

export interface CollectionInit<R, P, K extends string> {
  readonly cache: ResourceCache<R>;
  readonly field: K;
  readonly list: PageCall<P, K, R>;
  readonly params: P;
  readonly interceptor: Interceptor<R> | undefined;
}

// A paginated List over one params set, memoized by the store. Generated
// stores subclass it to expose `resources` under the plural's name.
export class ResourceCollection<R extends Resource, P, K extends string> {
  private readonly _state = observable<PageState>(INITIAL_PAGE_STATE);
  private _inflight: Promise<void> | null = null;
  // Bumped by reset(): a page fetch from a previous generation discards its
  // commit instead of resurrecting pre-reset state.
  private _generation = 0;

  // Latest-wins and mutable: collections are memoized by params, and a
  // function can't participate in that cache key. store.collection() reassigns
  // it on every call, so interceptor identity stays out of collection identity.
  interceptor: Interceptor<R> | undefined;

  // Mounted-hook refcount: visibility revalidation only touches collections
  // something on screen is rendering.
  private _retainCount = 0;
  private _revalidating = false;
  // Bumped by invalidate(): a pass that started before it is discarded and rerun.
  private _invalidations = 0;
  // Last successful full fetch/revalidation — the freshness clock for the
  // visibility sweep (maybeRevalidate). Explicit invalidation ignores it.
  private _fetchedAt = 0;

  readonly names: Observable<readonly string[]> = this._state.select(
    (s) => s.names,
  );
  readonly hasNextPage: Observable<boolean> = this._state.select(
    (s) => !s.initialized || s.nextPageToken !== '',
  );
  readonly initialized: Observable<boolean> = this._state.select(
    (s) => s.initialized,
  );
  readonly loading: Observable<boolean> = this._state.select((s) => s.loading);
  readonly error: Observable<ConnectError | undefined> = this._state.select(
    (s) => s.error,
  );
  readonly resources: Observable<readonly R[]>;
  readonly params: P;

  private readonly _cache: ResourceCache<R>;
  private readonly _field: K;
  private readonly _list: PageCall<P, K, R>;

  constructor(init: CollectionInit<R, P, K>) {
    this._cache = init.cache;
    this._field = init.field;
    this._list = init.list;
    this.params = init.params;
    this.interceptor = init.interceptor;
    this.resources = selectRows(this.names, init.cache);
  }

  async fetch(): Promise<void> {
    const state = this._state.get();
    if (state.initialized) {
      // Stale-while-revalidate: keep serving cached rows, silently swap in
      // fresh membership — when flagged (see invalidate()) or when the last
      // fetch has aged out (writes by other actors have no invalidation path
      // into a remounted view; react-query's refetchOnMount + staleTime).
      if (state.stale || Date.now() - this._fetchedAt >= REVALIDATE_STALE_MS)
        void this.revalidate();
      return;
    }
    return this._fetchNextPage();
  }

  async fetchNextPage(): Promise<void> {
    const state = this._state.get();
    if (state.initialized && state.nextPageToken === '') return;
    return this._fetchNextPage();
  }

  reset(): void {
    this._generation += 1;
    this._inflight = null;
    this._state.update((s) => ({
      ...s,
      names: [],
      nextPageToken: '',
      initialized: false,
      loading: false,
      error: undefined,
      stale: false,
    }));
  }

  async refresh(): Promise<void> {
    this.reset();
    return this.fetch();
  }

  // Marks cached membership stale. On-screen collections revalidate now;
  // everything else revalidates on its next mount via fetch(). Both paths
  // keep the current rows visible until the fresh membership swaps in.
  invalidate(): void {
    if (!this._state.get().initialized) return; // nothing cached to be stale
    this._invalidations += 1;
    this._state.update((s) => ({ ...s, stale: true }));
    if (this.isRetained) void this.revalidate();
  }

  removeByName(name: string): void {
    this._state.update((s) => {
      if (!s.names.includes(name)) return s;
      return { ...s, names: s.names.filter((n) => n !== name) };
    });
  }

  // removeByName variant returning an undo that restores prior membership; used
  // by optimistic deletes. Undo restores the pre-removal name order wholesale —
  // a page fetch completing in between is overwritten (rare; the next refresh
  // reconciles). No-op removals yield no-op undos (state identity is preserved).
  removeByNameUndoable(name: string): () => void {
    const before = this._state.get().names;
    this.removeByName(name);
    return () => {
      this._state.update((s) =>
        s.names === before ? s : { ...s, names: before },
      );
    };
  }

  // Injection deliberately skips the interceptor: the injector just created or
  // received the resource and owns fetching its dependencies.
  inject(resource: R, compare?: (a: R, b: R) => number): void {
    this._cache.ingest([resource]);
    this._state.update((s) => {
      const filtered = s.names.filter((n) => n !== resource.name);
      if (!compare) return { ...s, names: [resource.name, ...filtered] };
      const allNames = [resource.name, ...filtered];
      const map = this._cache.nameToResource.get();
      allNames.sort((a, b) => {
        const ra = map.get(a);
        const rb = map.get(b);
        if (!ra || !rb) return 0;
        return compare(ra, rb);
      });
      return { ...s, names: allNames };
    });
  }

  retain(): void {
    this._retainCount += 1;
  }

  release(): void {
    this._retainCount = Math.max(0, this._retainCount - 1);
  }

  get isRetained(): boolean {
    return this._retainCount > 0;
  }

  // Visibility-sweep entry point: revalidates only when flagged stale or when
  // the last successful fetch has aged out of the freshness window. Explicit
  // invalidate() bypasses this by calling revalidate() directly.
  async maybeRevalidate(): Promise<void> {
    if (
      !this._state.get().stale &&
      Date.now() - this._fetchedAt < REVALIDATE_STALE_MS
    )
      return;
    return this.revalidate();
  }

  // Background revalidation (visibility sweep, invalidation): refetches every loaded
  // page and swaps membership atomically, keeping the current rows visible
  // throughout. Silent by design — no loading flag, and a failure keeps the
  // stale page (and the stale flag) rather than surfacing an error for data
  // the user is already looking at.
  // An invalidation during a pass reruns it: the running pass may have read
  // pages from before the write that invalidated.
  // `recover` (a live cadence asks for it): a first page that failed for a
  // passing reason is read again, silently; a refusal is never re-sent.
  async revalidate({ recover = false }: RevalidateOptions = {}): Promise<void> {
    const { initialized, error } = this._state.get();
    if (!initialized) {
      if (recover && isPassing(error)) await this._recover();
      return;
    }
    if (this._revalidating) return;
    this._revalidating = true;
    try {
      let committed = false;
      while (!committed) committed = await this._revalidateOnce();
    } finally {
      this._revalidating = false;
    }
  }

  // One pass; false when an invalidation superseded it before it committed.
  private async _revalidateOnce(): Promise<boolean> {
    try {
      // Let any in-flight page fetches settle so the swap below reconciles
      // against final membership instead of racing it. Inflight promises
      // never reject (_doFetchNextPage commits errors into state).
      while (this._inflight) await this._inflight;
      const before = this._state.get();
      if (!before.initialized) return true;
      const invalidations = this._invalidations;
      const resources: R[] = [];
      let pageToken = '';
      do {
        const response = await this._list({ ...this.params, pageToken });
        const page = response[this._field];
        if (this.interceptor) await this.interceptor(page);
        resources.push(...page);
        pageToken = response.nextPageToken;
      } while (pageToken !== '' && resources.length < before.names.length);
      if (invalidations !== this._invalidations) return false;
      this._fetchedAt = Date.now();
      const names = resources.map((r) => r.name);
      // Rows and membership land in one batch: their observers hear one change, none if nothing changed.
      Observable.batch(() => {
        this._cache.ingest(resources);
        this._state.update((s) => {
          // Commit only if no real fetch (or reset) superseded us while we were out.
          if (s.names !== before.names) return s;
          const same =
            s.nextPageToken === pageToken && sameNames(s.names, names);
          if (same && !s.stale) return s;
          return {
            ...s,
            names: same ? s.names : names,
            nextPageToken: pageToken,
            stale: false,
          };
        });
      });
    } catch {
      // Keep the stale page.
    }
    return true;
  }

  // A failed first page read again without a sound: loading is not shown and
  // the error stays until a read succeeds.
  private _recover(): Promise<void> {
    return this._fetchNextPage(true);
  }

  private async _fetchNextPage(silent = false): Promise<void> {
    if (this._inflight) return this._inflight;
    const inflight = this._doFetchNextPage(silent);
    this._inflight = inflight;
    try {
      await inflight;
    } finally {
      // Only clear our own registration: reset() + fetch() may have installed
      // a newer inflight fetch in the meantime.
      if (this._inflight === inflight) this._inflight = null;
    }
  }

  private async _doFetchNextPage(silent: boolean): Promise<void> {
    const generation = this._generation;
    const currentState = this._state.get();
    if (!silent)
      this._state.set({ ...currentState, loading: true, error: undefined });
    try {
      const response = await this._list({
        ...this.params,
        pageToken: currentState.nextPageToken,
      });
      const resources = response[this._field];
      // The interceptor is part of the page: nothing commits (cache writes,
      // names) until related resources are cached. A throw lands in the catch
      // below — the page fails atomically; fetchNextPage() retries the whole
      // page, interceptor included.
      if (this.interceptor) await this.interceptor(resources);
      // Cache ingestion is always safe (shared resource map); membership and
      // error commits are not — a reset() while we were in flight supersedes
      // this page (a pending revalidate() will reconcile a stale flag).
      this._cache.ingest(resources);
      if (generation !== this._generation) return;
      this._fetchedAt = Date.now();
      const newNames = resources.map((r) => r.name);
      const isFirstPage = currentState.nextPageToken === '';
      this._state.set({
        names: isFirstPage ? newNames : [...currentState.names, ...newNames],
        nextPageToken: response.nextPageToken,
        initialized: true,
        loading: false,
        error: undefined,
        // Not cleared here: an invalidate() during this fetch still holds.
        stale: this._state.get().stale,
      });
    } catch (err) {
      if (silent || generation !== this._generation) return;
      this._state.set({
        ...this._state.get(),
        loading: false,
        error: ConnectError.from(err),
      });
    }
  }
}
