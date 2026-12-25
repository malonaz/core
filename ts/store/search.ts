import { ConnectError } from '@connectrpc/connect';
import { hasSearchTerm } from '@malonaz/aip/search';
import type { SearchSnippet } from '@proto/malonaz/aip/v1/aip_pb';
import { type Observable, observable } from 'micro-observables';
import { INITIAL_PAGE_STATE, type PageState, selectRows } from './collection';
import type {
  Interceptor,
  Page,
  PageCall,
  Resource,
  ResourceCache,
} from './types';

// AIP-136 search params every Search RPC shares; generated params add parent
// and show_deleted where the RPC has them.
export interface SearchRequest {
  readonly query: string;
}

// Search responses may carry index-aligned highlights.
export type SearchPage<K extends string, R> = Page<K, R> & {
  readonly snippets?: readonly SearchSnippet[];
};

export interface SearchInit<R, P, K extends string> {
  readonly cache: ResourceCache<R>;
  readonly field: K;
  readonly search: PageCall<P, K, R, SearchPage<K, R>>;
  readonly params: P;
  readonly interceptor: Interceptor<R> | undefined;
}

// A paginated, relevance-ranked search. Results are ingested into the shared
// resource map, so rows stay reactive to updates from anywhere in the app.
// Generated stores subclass it to expose `resources` under the plural's name.
export class ResourceSearch<
  R extends Resource,
  P extends SearchRequest,
  K extends string,
> {
  private readonly _state = observable<PageState>(INITIAL_PAGE_STATE);
  private _inflight: Promise<void> | null = null;
  // Bumped by reset(): a page fetch from a previous generation discards its
  // commit instead of resurrecting pre-reset state.
  private _generation = 0;

  // Latest-wins, like collections (see ResourceCollection.interceptor).
  interceptor: Interceptor<R> | undefined;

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
  private readonly _search: PageCall<P, K, R, SearchPage<K, R>>;

  constructor(init: SearchInit<R, P, K>) {
    this._cache = init.cache;
    this._field = init.field;
    this._search = init.search;
    this.params = init.params;
    this.interceptor = init.interceptor;
    this.resources = selectRows(this.names, init.cache);
  }

  async fetch(): Promise<void> {
    if (this._state.get().initialized) return;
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
    }));
    this.onReset();
  }

  async refresh(): Promise<void> {
    this.reset();
    return this.fetch();
  }

  // Extension points for per-page side state (snippets), committed with the
  // page's membership.
  protected onReset(): void {}
  protected onPage(
    _response: SearchPage<K, R>,
    _resources: readonly R[],
    _isFirstPage: boolean,
  ): void {}

  private async _fetchNextPage(): Promise<void> {
    // Core rejects a tokenless query (InvalidArgument): it matches nothing.
    if (!hasSearchTerm(this.params.query)) {
      this._state.update((s) => ({ ...s, initialized: true }));
      return;
    }
    if (this._inflight) return this._inflight;
    const inflight = this._doFetchNextPage();
    this._inflight = inflight;
    try {
      await inflight;
    } finally {
      // Only clear our own registration: reset() + fetch() may have installed
      // a newer inflight fetch in the meantime.
      if (this._inflight === inflight) this._inflight = null;
    }
  }

  private async _doFetchNextPage(): Promise<void> {
    const generation = this._generation;
    const currentState = this._state.get();
    this._state.set({ ...currentState, loading: true, error: undefined });
    try {
      const response = await this._search({
        ...this.params,
        pageToken: currentState.nextPageToken,
      });
      const resources = response[this._field];
      // Same page-atomicity contract as collections: nothing commits until
      // the interceptor resolves.
      if (this.interceptor) await this.interceptor(resources);
      // Cache ingestion is always safe (shared resource map); membership,
      // snippet and error commits are superseded by a reset() while in flight.
      this._cache.ingest(resources);
      if (generation !== this._generation) return;
      const newNames = resources.map((r) => r.name);
      const isFirstPage = currentState.nextPageToken === '';
      this.onPage(response, resources, isFirstPage);
      this._state.set({
        names: isFirstPage ? newNames : [...currentState.names, ...newNames],
        nextPageToken: response.nextPageToken,
        initialized: true,
        loading: false,
        error: undefined,
        stale: false,
      });
    } catch (err) {
      if (generation !== this._generation) return;
      this._state.set({
        ...this._state.get(),
        loading: false,
        error: ConnectError.from(err),
      });
    }
  }
}

// A search whose RPC returns highlighted snippets.
export class SnippetSearch<
  R extends Resource,
  P extends SearchRequest,
  K extends string,
> extends ResourceSearch<R, P, K> {
  // Highlighted fragments keyed by resource name (matches wrapped in **),
  // committed atomically with each page.
  private readonly _nameToSnippet = observable<
    ReadonlyMap<string, SearchSnippet>
  >(new Map());
  readonly snippets: Observable<ReadonlyMap<string, SearchSnippet>> =
    this._nameToSnippet.readOnly();

  protected override onReset(): void {
    this._nameToSnippet.set(new Map());
  }

  protected override onPage(
    response: SearchPage<K, R>,
    resources: readonly R[],
    isFirstPage: boolean,
  ): void {
    this._nameToSnippet.update((map) => {
      const next = isFirstPage
        ? new Map<string, SearchSnippet>()
        : new Map(map);
      resources.forEach((resource, i) => {
        const snippet = response.snippets?.[i];
        if (snippet && snippet.matches.length > 0)
          next.set(resource.name, snippet);
      });
      return next;
    });
  }
}
