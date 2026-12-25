// React bindings for resource stores. Generated `@hooks/<pkg>/<resource>`
// modules wrap these with resource-named, resource-typed functions.
import { ConnectError } from '@connectrpc/connect';
import { hasSearchTerm } from '@malonaz/aip/search';
import type { SearchSnippet } from '@proto/malonaz/aip/v1/aip_pb';
import {
  type Observable,
  observable,
  useMemoizedObservable,
} from 'micro-observables';
import {
  useCallback,
  useEffect,
  useEffectEvent,
  useMemo,
  useRef,
  useState,
} from 'react';
import type { RevalidateOptions } from './collection';
import type { CollectionOptions, ReadOptions } from './store';
import type { Interceptor } from './types';

export interface HookOptions<R> {
  // Runs after each read RPC, before the store commits the result — see
  // Interceptor. Must be module-level stable: a changed identity alone never
  // refetches; the value current at fetch time is the one that runs.
  interceptor?: Interceptor<R>;
  // Search hooks only: keep the last settled results (and snippets) visible
  // while a new query is in flight, instead of flashing back to loading-empty
  // — for type-ahead surfaces. `loading` still reports the in-flight fetch.
  keepPreviousData?: boolean;
}

// `reset` reads it again: the retry a failed read's surface offers.
export type ResourceResult<R> = { reset: () => void } & (
  | { active: false; data: undefined; loading: false; error: undefined }
  | { active: true; data: undefined; loading: true; error: undefined }
  | { active: true; data: R; loading: false; error: undefined }
  | { active: true; data: undefined; loading: false; error: ConnectError }
);

export type ResourcesResult<R> = { reset: () => void } & (
  | { active: false; data: undefined; loading: false; error: undefined }
  | { active: true; data: undefined; loading: true; error: undefined }
  | { active: true; data: readonly R[]; loading: false; error: undefined }
  | { active: true; data: undefined; loading: false; error: ConnectError }
);

interface CollectionControls<R> {
  fetchNextPage: () => void;
  reset: () => void;
  revalidate: (options?: RevalidateOptions) => Promise<void>;
  inject: (resource: R, compare?: (a: R, b: R) => number) => void;
}

export type CollectionResult<R> =
  | ({
      active: false;
      data: undefined;
      hasNextPage: false;
      loading: false;
      error: undefined;
    } & CollectionControls<R>)
  | ({
      active: true;
      data: readonly R[];
      hasNextPage: boolean;
      loading: boolean;
      error: ConnectError | undefined;
    } & CollectionControls<R>);

interface SearchControls {
  fetchNextPage: () => void;
  reset: () => void;
}

export type SearchResult<R> =
  | ({
      active: false;
      data: undefined;
      hasNextPage: false;
      loading: false;
      error: undefined;
    } & SearchControls)
  // data is undefined until the current query has delivered a page (with
  // keepPreviousData, the previous query's rows are held instead); loading
  // is any fetch in flight (first page, re-query, or pagination).
  | ({
      active: true;
      data: readonly R[] | undefined;
      hasNextPage: boolean;
      loading: boolean;
      error: ConnectError | undefined;
    } & SearchControls);

export type SnippetSearchResult<R> =
  | (Extract<SearchResult<R>, { active: false }> & { snippets: undefined })
  | (Extract<SearchResult<R>, { active: true }> & {
      snippets: ReadonlyMap<string, SearchSnippet> | undefined;
    });

export type MutationState<R> =
  | { loading: false; data: undefined; error: undefined }
  | { loading: true; data: undefined; error: undefined }
  | { loading: false; data: R; error: undefined }
  | { loading: false; data: undefined; error: ConnectError };

// The store surface the read hooks drive.
export interface ResourceReader<R> {
  observe(name: string | undefined): Observable<R | undefined>;
  observeError(name: string | undefined): Observable<ConnectError | undefined>;
  observeMany(
    names: readonly string[] | undefined,
  ): Observable<ReadonlyMap<string, R>>;
  observeManyError(
    names: readonly string[] | undefined,
  ): Observable<ConnectError | undefined>;
  get(name: string, options?: ReadOptions<R>): Promise<R>;
  batchGet(
    names: readonly string[],
    options?: ReadOptions<R>,
  ): Promise<readonly R[]>;
  retain(name: string): void;
  release(name: string): void;
  invalidate(name: string): Promise<void>;
}

interface Paged<R> {
  readonly resources: Observable<readonly R[]>;
  readonly hasNextPage: Observable<boolean>;
  readonly initialized: Observable<boolean>;
  readonly loading: Observable<boolean>;
  readonly error: Observable<ConnectError | undefined>;
  fetch(): Promise<void>;
  fetchNextPage(): Promise<void>;
  refresh(): Promise<void>;
}

export interface CollectionView<R> extends Paged<R> {
  inject(resource: R, compare?: (a: R, b: R) => number): void;
  revalidate(options?: RevalidateOptions): Promise<void>;
  retain(): void;
  release(): void;
}

export interface CollectionSource<R, P> {
  collection(params: P, options?: CollectionOptions<R>): CollectionView<R>;
}

export interface SearchView<R> extends Paged<R> {
  interceptor: Interceptor<R> | undefined;
}

export interface SnippetSearchView<R> extends SearchView<R> {
  readonly snippets: Observable<ReadonlyMap<string, SearchSnippet>>;
}

// Opens a fresh search for the params (the store's search<Plural> method).
export type SearchOpener<R, P, S extends SearchView<R>> = (params: P) => S;

// What a collection or search hook memoizes its instance on: the params'
// fields with their defaults, so inline literals keep one instance.
export type ParamsKey<P> = (params: P | undefined) => readonly unknown[];

/**
 * Params' identity for a hook: none while it is off, so turning it on is a
 * change even when its params key nothing but the defaults (`{}` for a
 * collection with no parent keys as `undefined` does).
 */
export const keyOfParams = <P>(
  params: P | undefined,
  keyOf: ParamsKey<P>,
): readonly unknown[] | undefined =>
  params === undefined ? undefined : keyOf(params);

const INACTIVE_RESULT = {
  active: false,
  data: undefined,
  loading: false,
  error: undefined,
} as const;
const NOOP = () => {};
const ASYNC_NOOP = async () => {};
const INACTIVE_COLLECTION = {
  active: false,
  data: undefined,
  hasNextPage: false,
  loading: false,
  error: undefined,
  fetchNextPage: NOOP,
  reset: NOOP,
  revalidate: ASYNC_NOOP,
  inject: NOOP,
} as const;
const INACTIVE_SEARCH = {
  active: false,
  data: undefined,
  hasNextPage: false,
  loading: false,
  error: undefined,
  fetchNextPage: NOOP,
  reset: NOOP,
} as const;
const INACTIVE_SNIPPET_SEARCH = { ...INACTIVE_SEARCH, snippets: undefined };
const IDLE_MUTATION = {
  loading: false,
  data: undefined,
  error: undefined,
} as const;

// Whether two dependency lists hold the same values, as React compares them.
function sameDeps(
  a: readonly unknown[] | undefined,
  b: readonly unknown[] | undefined,
): boolean {
  if (!a || !b) return a === b;
  return a.length === b.length && a.every((value, i) => Object.is(value, b[i]));
}

// Runs the refresh callback when caller-provided deps actually change. Skips
// initial mount and StrictMode's double effect invocation (which re-runs the
// effect with identical deps and would otherwise trigger a spurious refresh).
// The caller's deps are compared here rather than handed to React, which
// only checks dependency lists it can read.
function useRefreshEffect(refresh: () => void, deps: readonly unknown[]): void {
  const previousDepsRef = useRef<readonly unknown[] | undefined>(undefined);
  useEffect(() => {
    const previousDeps = previousDepsRef.current;
    previousDepsRef.current = deps;
    if (!previousDeps || sameDeps(previousDeps, deps)) return;
    refresh();
  });
}

// The value as of the last change to its key's contents, so inline literals
// (names arrays, params objects) keep one identity across renders.
function useStable<T>(value: T, key: readonly unknown[] | undefined): T {
  const stableRef = useRef({ value, key });
  if (!sameDeps(stableRef.current.key, key)) stableRef.current = { value, key };
  return stableRef.current.value;
}

export function useResource<R>(
  store: ResourceReader<R>,
  name: string | undefined,
  deps: readonly unknown[],
  options?: HookOptions<R>,
): ResourceResult<R> {
  const resource = useMemoizedObservable(() => store.observe(name), [name]);
  const error = useMemoizedObservable(() => store.observeError(name), [name]);
  // The interceptor stays out of the fetch effects' dependencies (HookOptions).
  const fetch = useEffectEvent((name: string) => {
    // Errors surface via observeError; swallow the rejection here.
    store.get(name, { interceptor: options?.interceptor }).catch(() => {});
  });

  useEffect(() => {
    if (name) fetch(name);
  }, [name]);

  useRetain(store, name);

  useRefreshEffect(() => {
    if (!name) return;
    void store.invalidate(name);
    fetch(name);
  }, deps);

  const interceptor = options?.interceptor;
  const reset = useCallback(() => {
    if (name) store.get(name, { interceptor }).catch(() => {});
  }, [store, name, interceptor]);

  return useMemo((): ResourceResult<R> => {
    if (!name) return { ...INACTIVE_RESULT, reset };
    if (error)
      return { active: true, data: undefined, loading: false, error, reset };
    if (resource)
      return {
        active: true,
        data: resource,
        loading: false,
        error: undefined,
        reset,
      };
    return {
      active: true,
      data: undefined,
      loading: true,
      error: undefined,
      reset,
    };
  }, [name, resource, error, reset]);
}

export function useResourceField<R, T>(
  store: ResourceReader<R>,
  name: string | undefined,
  selector: (resource: R) => T,
  deps: readonly unknown[],
  options?: HookOptions<R>,
): T | undefined {
  const field = useMemoizedObservable(
    () =>
      store
        .observe(name)
        .select((resource) => (resource ? selector(resource) : undefined)),
    [name],
  );

  // The interceptor stays out of the fetch effects' dependencies (HookOptions).
  const fetch = useEffectEvent((name: string) => {
    // Errors surface via observeError; swallow the rejection here.
    store.get(name, { interceptor: options?.interceptor }).catch(() => {});
  });

  useEffect(() => {
    if (name) fetch(name);
  }, [name]);

  useRetain(store, name);

  useRefreshEffect(() => {
    if (!name) return;
    void store.invalidate(name);
    fetch(name);
  }, deps);

  return field;
}

// Marks the name observed for the store's visibility revalidation.
function useRetain<R>(
  store: ResourceReader<R>,
  name: string | undefined,
): void {
  useEffect(() => {
    if (!name) return;
    store.retain(name);
    return () => store.release(name);
  }, [store, name]);
}

export function useResources<R extends { name: string }>(
  store: ResourceReader<R>,
  names: readonly string[] | undefined,
  deps: readonly unknown[],
  options?: HookOptions<R>,
): ResourcesResult<R> {
  // One identity per content, keeping the result stable across inline array literals.
  const stableNames = useStable(names, names);
  const keyToResource = useMemoizedObservable(
    () => store.observeMany(stableNames),
    [stableNames],
  );
  const error = useMemoizedObservable(
    () => store.observeManyError(stableNames),
    [stableNames],
  );
  // The interceptor stays out of the fetch effects' dependencies (HookOptions).
  const batchGet = useEffectEvent((names: readonly string[]) => {
    // BatchGet is atomic and rejects on failure; errors surface via observeManyError.
    store
      .batchGet(names, { interceptor: options?.interceptor })
      .catch(() => {});
  });

  useEffect(() => {
    if (stableNames && stableNames.length > 0) batchGet(stableNames);
  }, [stableNames]);

  // Mark the names observed for the store's visibility revalidation. Copied so
  // the cleanup releases exactly what was retained, whatever the caller
  // does to its array.
  useEffect(() => {
    if (!stableNames) return;
    const retained = [...stableNames];
    for (const n of retained) store.retain(n);
    return () => {
      for (const n of retained) store.release(n);
    };
  }, [store, stableNames]);

  useRefreshEffect(() => {
    if (!stableNames || stableNames.length === 0) return;
    for (const n of stableNames) void store.invalidate(n);
    batchGet(stableNames);
  }, deps);

  const interceptor = options?.interceptor;
  const reset = useCallback(() => {
    if (stableNames && stableNames.length > 0)
      store.batchGet(stableNames, { interceptor }).catch(() => {});
  }, [store, stableNames, interceptor]);

  return useMemo((): ResourcesResult<R> => {
    if (!stableNames) return { ...INACTIVE_RESULT, reset };
    if (error)
      return { active: true, data: undefined, loading: false, error, reset };
    if (keyToResource.size < stableNames.length)
      return {
        active: true,
        data: undefined,
        loading: true,
        error: undefined,
        reset,
      };
    const nameToResource = new Map<string, R>();
    for (const resource of keyToResource.values())
      nameToResource.set(resource.name, resource);
    // Every name resolved: size matched above.
    const data = stableNames.flatMap((n) => {
      const resource = nameToResource.get(n);
      return resource ? [resource] : [];
    });
    return { active: true, data, loading: false, error: undefined, reset };
  }, [stableNames, keyToResource, error, reset]);
}

export function useResourceCollection<R, P>(
  store: CollectionSource<R, P>,
  params: P | undefined,
  keyOf: ParamsKey<P>,
  deps: readonly unknown[],
  options?: HookOptions<R>,
): CollectionResult<R> {
  const stableParams = useStable(params, keyOfParams(params, keyOf));
  const interceptor = options?.interceptor;
  // Collection identity is params only: store.collection() keeps one per
  // params and applies the interceptor latest-wins.
  const collection = useMemo(
    () =>
      stableParams
        ? store.collection(stableParams, { interceptor })
        : undefined,
    [store, stableParams, interceptor],
  );

  useEffect(() => {
    collection?.fetch();
  }, [collection]);
  // Mark the collection observed for the store's visibility revalidation.
  useEffect(() => {
    if (!collection) return;
    collection.retain();
    return () => collection.release();
  }, [collection]);

  useRefreshEffect(() => {
    void collection?.refresh();
  }, deps);

  const data = useMemoizedObservable(
    () => collection?.resources ?? observable<readonly R[]>([]),
    [collection],
  );
  const { hasNextPage, initialized, loading, error } = usePageState(collection);

  const fetchNextPage = useCallback(() => {
    collection?.fetchNextPage();
  }, [collection]);
  const reset = useCallback(() => {
    void collection?.refresh();
  }, [collection]);
  const inject = useCallback(
    (resource: R, compare?: (a: R, b: R) => number) => {
      collection?.inject(resource, compare);
    },
    [collection],
  );
  // Pull-to-refresh semantics: atomic membership swap, rows stay
  // visible, settles when fresh data lands (unlike reset's blank+refetch).
  const revalidate = useCallback(
    async (options?: RevalidateOptions) => {
      await collection?.revalidate(options);
    },
    [collection],
  );

  if (!params) return INACTIVE_COLLECTION;
  return {
    active: true,
    data,
    hasNextPage,
    loading: loading || !initialized,
    error,
    fetchNextPage,
    reset,
    revalidate,
    inject,
  };
}

function usePageState<R>(paged: Paged<R> | undefined) {
  const hasNextPage = useMemoizedObservable(
    () => paged?.hasNextPage ?? observable(false),
    [paged],
  );
  const initialized = useMemoizedObservable(
    () => paged?.initialized ?? observable(true),
    [paged],
  );
  const loading = useMemoizedObservable(
    () => paged?.loading ?? observable(false),
    [paged],
  );
  const error = useMemoizedObservable(
    () => paged?.error ?? observable<ConnectError | undefined>(undefined),
    [paged],
  );
  return { hasNextPage, initialized, loading, error };
}

// AIP-136 relevance search. Undefined params, or a query with no searchable
// term (InvalidArgument server-side), leave the hook inactive.
export function useResourceSearch<R, P extends { query: string }>(
  open: SearchOpener<R, P, SearchView<R>>,
  params: P | undefined,
  keyOf: ParamsKey<P>,
  deps: readonly unknown[],
  options?: HookOptions<R>,
): SearchResult<R> {
  return (
    useSearchState(open, params, keyOf, deps, options).result ?? INACTIVE_SEARCH
  );
}

// useResourceSearch for a Search RPC returning highlighted snippets.
export function useSnippetSearch<R, P extends { query: string }>(
  open: SearchOpener<R, P, SnippetSearchView<R>>,
  params: P | undefined,
  keyOf: ParamsKey<P>,
  deps: readonly unknown[],
  options?: HookOptions<R>,
): SnippetSearchResult<R> {
  const { search, initialized, result } = useSearchState(
    open,
    params,
    keyOf,
    deps,
    options,
  );
  const snippets = useMemoizedObservable(
    () =>
      search?.snippets ??
      observable<ReadonlyMap<string, SearchSnippet>>(new Map()),
    [search],
  );
  const shown = useHeld(
    result !== undefined,
    initialized,
    snippets,
    options?.keepPreviousData,
  );
  if (!result) return INACTIVE_SNIPPET_SEARCH;
  return { ...result, snippets: shown };
}

function useSearchState<
  R,
  P extends { query: string },
  S extends SearchView<R>,
>(
  open: SearchOpener<R, P, S>,
  params: P | undefined,
  keyOf: ParamsKey<P>,
  deps: readonly unknown[],
  options: HookOptions<R> | undefined,
) {
  const searchable = params && hasSearchTerm(params.query) ? params : undefined;
  const searchParams = useStable(searchable, keyOfParams(searchable, keyOf));
  const search = useMemo(
    () => (searchParams ? open(searchParams) : undefined),
    [open, searchParams],
  );
  const interceptor = options?.interceptor;

  // Interceptor identity stays out of search identity (latest-wins), like
  // collections. Declared before the fetch so the first page runs it.
  useEffect(() => {
    if (search) search.interceptor = interceptor;
  }, [search, interceptor]);
  useEffect(() => {
    search?.fetch();
  }, [search]);

  useRefreshEffect(() => {
    void search?.refresh();
  }, deps);

  const data = useMemoizedObservable(
    () => search?.resources ?? observable<readonly R[]>([]),
    [search],
  );
  const { hasNextPage, initialized, loading, error } = usePageState(search);

  const fetchNextPage = useCallback(() => {
    search?.fetchNextPage();
  }, [search]);
  const reset = useCallback(() => {
    void search?.refresh();
  }, [search]);

  const shown = useHeld(
    searchParams !== undefined,
    initialized,
    data,
    options?.keepPreviousData,
  );
  const result: Extract<SearchResult<R>, { active: true }> | undefined =
    searchParams && {
      active: true,
      data: shown,
      hasNextPage,
      loading: loading || !initialized,
      error,
      fetchNextPage,
      reset,
    };
  return { search, initialized, result };
}

// Holds the last delivered value: a fresh query starts a new uninitialized
// search, so with keepPreviousData the previous query's rows stay exposed
// instead of flashing back to undefined on every keystroke.
function useHeld<T>(
  active: boolean,
  initialized: boolean,
  value: T,
  keepPreviousData: boolean | undefined,
): T | undefined {
  const heldRef = useRef<{ value: T } | undefined>(undefined);
  if (!active) heldRef.current = undefined;
  else if (initialized) heldRef.current = { value };
  if (initialized) return value;
  return keepPreviousData ? heldRef.current?.value : undefined;
}

// Local loading/data/error state around a store mutation. Results are
// ingested into the store cache by the store methods themselves (including
// optimistic writes and their rollbacks), so read hooks update reactively.
// Variadic so update/delete can pass through their optimistic options;
// generic over the result so a hard delete (resolving to nothing) shares it.
export function useMutation<Args extends readonly unknown[], R>(
  mutate: (...args: Args) => Promise<R>,
): [MutationState<R>, (...args: Args) => Promise<R>, () => void] {
  const [state, setState] = useState<MutationState<R>>(IDLE_MUTATION);
  // Monotonic call id: a stale response (superseded by a newer call or a reset)
  // never clobbers newer state.
  const callIdRef = useRef(0);
  const run = useCallback(
    async (...args: Args): Promise<R> => {
      const callId = ++callIdRef.current;
      setState({ loading: true, data: undefined, error: undefined });
      try {
        const resource = await mutate(...args);
        if (callIdRef.current === callId)
          setState({ loading: false, data: resource, error: undefined });
        return resource;
      } catch (err) {
        const error = ConnectError.from(err);
        if (callIdRef.current === callId)
          setState({ loading: false, data: undefined, error });
        // Rethrow so callers can await and branch; the same error is exposed on state.
        throw error;
      }
    },
    [mutate],
  );
  const reset = useCallback(() => {
    callIdRef.current++;
    setState(IDLE_MUTATION);
  }, []);
  return [state, run, reset];
}
