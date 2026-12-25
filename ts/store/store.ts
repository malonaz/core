import { create, type MessageInitShape } from '@bufbuild/protobuf';
import type { GenMessage } from '@bufbuild/protobuf/codegenv2';
import { ConnectError } from '@connectrpc/connect';
import { applyFieldMask } from '@malonaz/aip/fieldmask';
import { type Observable, observable } from 'micro-observables';
import type { CollectionInit, ResourceCollection } from './collection';
import {
  onAppVisible,
  REVALIDATE_BATCH_LIMIT,
  REVALIDATE_STALE_MS,
} from './revalidation';
import type { SearchInit, SearchPage, SearchRequest } from './search';
import type {
  Interceptor,
  PageCall,
  Resource,
  ResourceCache,
  Resources,
} from './types';

export interface ReadOptions<R> {
  interceptor?: Interceptor<R>;
}

export interface CollectionOptions<R> {
  // Runs once per fetched page, before the page commits.
  interceptor?: Interceptor<R>;
}

export interface UpdateOptions {
  // Patch the cached resource immediately from the request's resource + update
  // mask; rolled back if the RPC fails. Cosmetic preview only — the server
  // response is authoritative and overwrites it on success.
  optimistic?: boolean;
}

export interface DeleteOptions {
  // Remove from the cache and all collections immediately; restored if the RPC fails.
  optimistic?: boolean;
}

// What a generated store binds: its gateway's read RPCs and per-resource
// knowledge. `P` is the collection params, `K` the plural response field.
export interface ResourceStoreConfig<
  R extends Resource,
  P extends object,
  K extends string,
  C extends ResourceCollection<R, Required<P>, K>,
> {
  readonly schema: GenMessage<R>;
  // Pascal singular/plural, naming the read methods in error messages.
  readonly singular: string;
  readonly plural: string;
  readonly field: K;
  readonly get: (name: string) => Promise<R>;
  readonly batchGet: (names: string[]) => Promise<Resources<K, R>>;
  readonly list: PageCall<Required<P>, K, R>;
  // Fills the collection params' defaults; the result keys the collection.
  readonly normalize: (params: P) => Required<P>;
  // Query-joined fields (model field_opts.join) are resolved at read time and
  // can move without the etag, so they are compared alongside it.
  readonly sameJoins?: (a: R, b: R) => boolean;
  readonly Collection: new (init: CollectionInit<R, Required<P>, K>) => C;
}

const EMPTY_MAP: ReadonlyMap<string, never> = new Map<string, never>();

// The observable, name-keyed cache behind every generated store: inflight
// dedup, interceptors, collections, optimistic writes and visibility
// revalidation. Generated subclasses add the resource-named methods.
export class ResourceStore<
  R extends Resource,
  P extends object,
  K extends string,
  C extends ResourceCollection<R, Required<P>, K>,
> {
  private readonly _nameToResource = observable<ReadonlyMap<string, R>>(
    new Map(),
  );
  private readonly _loadingNameSet = observable<ReadonlySet<string>>(new Set());
  private readonly _nameToError = observable<ReadonlyMap<string, ConnectError>>(
    new Map(),
  );
  // Unified per-name inflight tracking: single gets and batch gets both register here,
  // so concurrent get/batchGet calls for overlapping names never duplicate fetches.
  private readonly _nameToInflight = new Map<string, Promise<void>>();
  private readonly _keyToCollection = new Map<string, C>();
  // Mounted-hook refcounts per name: visibility revalidation only refetches
  // resources something on screen is observing.
  private readonly _nameToRetainCount = new Map<string, number>();
  // When each cached entry last came from the server — the freshness clock
  // for the visibility sweep. Stamped on every commit (same-content no-ops included:
  // an identical response still proves freshness).
  private readonly _nameToFetchedAt = new Map<string, number>();
  // AIP-155: creates are fully idempotent on request_id. Cache promises (in-flight
  // and resolved) per request_id so duplicate calls return the same response immediately.
  private readonly _requestIdToCreate = new Map<string, Promise<R>>();

  readonly nameToResource: Observable<ReadonlyMap<string, R>> =
    this._nameToResource.readOnly();
  readonly loadingNameSet: Observable<ReadonlySet<string>> =
    this._loadingNameSet.readOnly();
  readonly nameToError: Observable<ReadonlyMap<string, ConnectError>> =
    this._nameToError.readOnly();

  // What collections and searches read rows from and ingest pages into.
  protected readonly cache: ResourceCache<R> = {
    nameToResource: this._nameToResource,
    ingest: (resources) => this._setResources(resources),
  };

  private readonly _config: ResourceStoreConfig<R, P, K, C>;

  constructor(config: ResourceStoreConfig<R, P, K, C>) {
    this._config = config;
    // Refetch stale observed data whenever the app becomes visible again.
    onAppVisible(() => this.revalidateObserved());
  }

  observe(name: string | undefined): Observable<R | undefined> {
    if (!name) return observable(undefined);
    return this.nameToResource.select((map) => map.get(name));
  }

  observeError(name: string | undefined): Observable<ConnectError | undefined> {
    if (!name) return observable(undefined);
    return this.nameToError.select((map) => map.get(name));
  }

  observeMany(
    names: readonly string[] | undefined,
  ): Observable<ReadonlyMap<string, R>> {
    if (!names) return observable(EMPTY_MAP);
    return this.nameToResource.select((map) => {
      const filtered = new Map<string, R>();
      for (const name of names) {
        const resource = map.get(name);
        if (resource) filtered.set(name, resource);
      }
      return filtered;
    });
  }

  observeManyError(
    names: readonly string[] | undefined,
  ): Observable<ConnectError | undefined> {
    if (!names) return observable(undefined);
    return this.nameToError.select((map) => {
      for (const name of names) {
        const error = map.get(name);
        if (error) return error;
      }
      return undefined;
    });
  }

  async get(name: string, options?: ReadOptions<R>): Promise<R> {
    const cached = this._nameToResource.get().get(name);
    if (cached) return cached;
    // A batch fetch covering this name registers the same per-name promise; piggyback on it.
    // Note: piggybacking means the first caller's interceptor is the one that ran.
    let inflight = this._nameToInflight.get(name);
    if (!inflight) {
      inflight = this._doGet(name, options?.interceptor).finally(() =>
        this._nameToInflight.delete(name),
      );
      this._nameToInflight.set(name, inflight);
    }
    await inflight;
    const resource = this._nameToResource.get().get(name);
    // Only reachable if the cache was invalidated between fetch completion and this read.
    if (!resource)
      throw new Error(
        `get${this._config.singular}: ${name} missing after successful fetch`,
      );
    return resource;
  }

  private async _doGet(
    name: string,
    interceptor?: Interceptor<R>,
  ): Promise<void> {
    this._setLoading(name, true);
    this._clearError(name);
    try {
      const resource = await this._config.get(name);
      // Commit only after the interceptor resolves: observers never see a
      // resource whose dependencies aren't cached. A throw fails the get.
      if (interceptor) await interceptor([resource]);
      this._setResource(resource);
    } catch (err) {
      this._setError(name, ConnectError.from(err));
      throw err;
    } finally {
      this._setLoading(name, false);
    }
  }

  async batchGet(
    names: readonly string[],
    options?: ReadOptions<R>,
  ): Promise<readonly R[]> {
    if (names.length === 0) return [];
    const map = this._nameToResource.get();
    const pendingPromises: Promise<void>[] = [];
    const namesToFetch: string[] = [];
    const seenNameSet = new Set<string>();
    for (const name of names) {
      if (seenNameSet.has(name)) continue;
      seenNameSet.add(name);
      if (map.has(name)) continue;
      // Piggyback on any in-flight single get or overlapping batch for this name
      // (that fetch's interceptor — not necessarily this one — already ran).
      const inflight = this._nameToInflight.get(name);
      if (inflight) {
        pendingPromises.push(inflight);
        continue;
      }
      namesToFetch.push(name);
    }
    if (namesToFetch.length > 0) {
      // Register the batch promise under every fetched name so concurrent single gets
      // and overlapping batches await it instead of refetching.
      const batchPromise = this._doBatchGet(
        namesToFetch,
        options?.interceptor,
      ).finally(() => {
        for (const name of namesToFetch) this._nameToInflight.delete(name);
      });
      for (const name of namesToFetch)
        this._nameToInflight.set(name, batchPromise);
      pendingPromises.push(batchPromise);
    }
    // Promise.all attaches handlers to every promise, so overlapping rejections are all observed.
    // BatchGet is atomic: this throws if any underlying fetch failed, never yielding partial results.
    if (pendingPromises.length > 0) await Promise.all(pendingPromises);
    const finalMap = this._nameToResource.get();
    return names.map((n) => {
      const resource = finalMap.get(n);
      if (!resource)
        throw new Error(
          `batchGet${this._config.plural}: ${n} missing after successful batch`,
        );
      return resource;
    });
  }

  private async _doBatchGet(
    names: string[],
    interceptor?: Interceptor<R>,
  ): Promise<void> {
    this._setLoadingMany(names, true);
    this._clearErrorMany(names);
    try {
      const response = await this._config.batchGet(names);
      const resources = response[this._config.field];
      // Commit only after the interceptor resolves; a throw fails the whole
      // batch (atomic, like the RPC itself).
      if (interceptor) await interceptor(resources);
      this._setResources(resources);
    } catch (err) {
      const connectError = ConnectError.from(err);
      this._setErrorMany(names, connectError);
      throw connectError;
    } finally {
      this._setLoadingMany(names, false);
    }
  }

  collection(params: P, options?: CollectionOptions<R>): C {
    const normalized = this._config.normalize(params);
    const key = Object.values(normalized).map(String).join('|');
    const existing = this._keyToCollection.get(key);
    if (existing) {
      // Latest-wins: the interceptor is not part of the collection key, so the
      // most recent caller's interceptor applies to subsequent page fetches.
      if (options?.interceptor) existing.interceptor = options.interceptor;
      return existing;
    }
    const collection = new this._config.Collection({
      cache: this.cache,
      field: this._config.field,
      list: this._config.list,
      params: normalized,
      interceptor: options?.interceptor,
    });
    this._keyToCollection.set(key, collection);
    return collection;
  }

  // Marks cached collection membership stale (optionally scoped by params) —
  // for mutations that change which rows a server-ordered list contains.
  // Staleness is cache state, so it survives unmount: on-screen collections
  // revalidate immediately (silent atomic swap), unmounted ones on their next
  // mount. Resource *content* never needs this — updates propagate through
  // the shared resource map.
  invalidateCollections(predicate?: (params: Required<P>) => boolean): void {
    for (const collection of this._keyToCollection.values()) {
      if (predicate && !predicate(collection.params)) continue;
      collection.invalidate();
    }
    for (const listener of this._collectionsInvalidated) listener();
  }

  // Reads that summarize this store's lists (useRpc's stats, `revalidateOn`)
  // revalidate when its membership is invalidated: no timer, no call per write.
  private readonly _collectionsInvalidated = new Set<() => void>();

  onCollectionsInvalidated(listener: () => void): () => void {
    this._collectionsInvalidated.add(listener);
    return () => {
      this._collectionsInvalidated.delete(listener);
    };
  }

  // A mounted hook is observing this name; visibility revalidation targets it.
  retain(name: string): void {
    this._nameToRetainCount.set(
      name,
      (this._nameToRetainCount.get(name) ?? 0) + 1,
    );
  }

  release(name: string): void {
    const count = this._nameToRetainCount.get(name) ?? 0;
    if (count <= 1) this._nameToRetainCount.delete(name);
    else this._nameToRetainCount.set(name, count - 1);
  }

  // Background-refetches stale observed data (retained names and collections);
  // wired to app visibility in the constructor. Cached entries only:
  // an observed name that never loaded sits in an error state owned by its
  // hook's retry surface — it is not silently retried here. Entries fresher
  // than REVALIDATE_STALE_MS are skipped (react-query's staleTime).
  revalidateObserved(): void {
    const now = Date.now();
    const map = this._nameToResource.get();
    const staleNames: string[] = [];
    for (const name of this._nameToRetainCount.keys()) {
      if (!map.has(name) || this._nameToInflight.has(name)) continue;
      if (now - (this._nameToFetchedAt.get(name) ?? 0) < REVALIDATE_STALE_MS)
        continue;
      staleNames.push(name);
    }
    // One BatchGet per chunk instead of N Gets.
    for (let i = 0; i < staleNames.length; i += REVALIDATE_BATCH_LIMIT) {
      void this._revalidate(staleNames.slice(i, i + REVALIDATE_BATCH_LIMIT));
    }
    for (const collection of this._keyToCollection.values()) {
      if (collection.isRetained) void collection.maybeRevalidate();
    }
  }

  // Marks a name stale (react-query's invalidateQueries). An observed, cached
  // name (a mounted hook's, or a row of a list on screen) refetches in place —
  // what is on screen stays until fresh data lands; anything else is evicted
  // and reloads on its next read. Resolves once the refetch has settled, for
  // callers that must read the fresh value.
  invalidate(name: string): Promise<void> {
    if (!this._isObserved(name)) {
      this._evict(name);
      return Promise.resolve();
    }
    return this.revalidate([name]);
  }

  // Re-reads cached names in place, together: one BatchGet per chunk, joining
  // reads already in flight. What is on screen stays until fresh data lands, a
  // failed read keeps it, and nothing is evicted. Uncached names are skipped.
  revalidate(names: readonly string[]): Promise<void> {
    const map = this._nameToResource.get();
    const pending: Promise<void>[] = [];
    const stale: string[] = [];
    for (const name of new Set(names)) {
      if (!map.has(name)) continue;
      const inflight = this._nameToInflight.get(name);
      if (inflight) pending.push(inflight);
      else stale.push(name);
    }
    for (let i = 0; i < stale.length; i += REVALIDATE_BATCH_LIMIT)
      pending.push(
        this._revalidate(stale.slice(i, i + REVALIDATE_BATCH_LIMIT)),
      );
    // A single read is returned as is: callers may join it.
    const [only] = pending;
    return pending.length === 1 && only !== undefined
      ? only
      : Promise.all(pending).then(() => undefined);
  }

  // Cached, and shown: by a mounted hook, or as a row of a list on screen.
  private _isObserved(name: string): boolean {
    if (!this._nameToResource.get().has(name)) return false;
    if (this._nameToRetainCount.has(name)) return true;
    for (const collection of this._keyToCollection.values())
      if (collection.isRetained && collection.names.get().includes(name))
        return true;
    return false;
  }

  // The constructor arguments of a search over this store's cache.
  protected searchInit<SP extends SearchRequest>(
    search: PageCall<SP, K, R, SearchPage<K, R>>,
    params: SP,
    options: CollectionOptions<R> | undefined,
  ): SearchInit<R, SP, K> {
    return {
      cache: this.cache,
      field: this._config.field,
      search,
      params,
      interceptor: options?.interceptor,
    };
  }

  // Commits a resource read outside the store's own RPCs (an operation's
  // response), so every observer of its name updates.
  ingest(resource: R): void {
    this._setResource(resource);
  }

  // Create: deduped per AIP-155 request_id.
  protected async createResource(
    request: object,
    call: () => Promise<R>,
  ): Promise<R> {
    const requestId = requestIdOf(request);
    if (requestId) {
      const existing = this._requestIdToCreate.get(requestId);
      if (existing) return existing;
    }
    const createPromise = this.commit(call());
    if (requestId) {
      this._requestIdToCreate.set(requestId, createPromise);
      // Drop failures so a retry with the same request_id re-issues the RPC;
      // server-side idempotency makes the resend safe. Successes stay cached.
      createPromise.catch(() => this._requestIdToCreate.delete(requestId));
    }
    return createPromise;
  }

  // Update: an optional optimistic preview lands before the RPC; rolled back
  // on failure, overwritten by the authoritative server response on success.
  // Collections pick the update up automatically via the shared resource map.
  protected async updateResource(
    resource: MessageInitShape<GenMessage<R>> | undefined,
    paths: readonly string[] | undefined,
    options: UpdateOptions | undefined,
    call: () => Promise<R>,
  ): Promise<R> {
    const rollback = options?.optimistic
      ? this._applyOptimisticUpdate(resource, paths)
      : undefined;
    try {
      const updated = await call();
      this._setResource(updated);
      return updated;
    } catch (err) {
      rollback?.();
      throw err;
    }
  }

  // Soft delete: the RPC returns the deleted resource, evicted by its name.
  protected async deleteResource(
    name: string | undefined,
    options: DeleteOptions | undefined,
    call: () => Promise<R>,
  ): Promise<R> {
    const rollback =
      options?.optimistic && name
        ? this._applyOptimisticRemove(name)
        : undefined;
    try {
      const deleted = await call();
      this._removeResource(deleted.name);
      return deleted;
    } catch (err) {
      rollback?.();
      throw err;
    }
  }

  // Hard delete: the RPC returns Empty, so the request's name is all there is to evict.
  protected async deleteByName(
    name: string | undefined,
    options: DeleteOptions | undefined,
    call: () => Promise<unknown>,
  ): Promise<void> {
    const rollback =
      options?.optimistic && name
        ? this._applyOptimisticRemove(name)
        : undefined;
    try {
      await call();
      if (name) this._removeResource(name);
    } catch (err) {
      rollback?.();
      throw err;
    }
  }

  // AIP-235 hard batch delete: atomic on the server, so every name is evicted
  // on success and every optimistic removal restored on failure.
  protected async batchDeleteByNames(
    names: readonly string[],
    options: DeleteOptions | undefined,
    call: () => Promise<unknown>,
  ): Promise<void> {
    const rollbacks = options?.optimistic
      ? names.map((name) => this._applyOptimisticRemove(name))
      : [];
    try {
      await call();
      for (const name of names) this._removeResource(name);
    } catch (err) {
      // Each removal recorded its index after the earlier ones: undo newest first.
      for (const rollback of rollbacks.reverse()) rollback();
      throw err;
    }
  }

  // Caches a resource some other RPC answered with, e.g. another gateway's
  // method returning it: codegen only covers the resource's own gateway.
  set(resource: R): R {
    this._setResource(resource);
    return resource;
  }

  // Custom methods returning the resource: cache the result.
  protected async commit(call: Promise<R>): Promise<R> {
    return this.set(await call);
  }

  // Batch custom methods answering the resources under the plural field.
  protected async commitMany(
    call: Promise<{ [field in K]: readonly R[] }>,
  ): Promise<readonly R[]> {
    const resources = (await call)[this._config.field];
    this._setResources(resources);
    return resources;
  }

  // Silent in-place refetch of cached names, registered as their inflight so
  // concurrent reads piggyback. Commits fresh data (isSameContent absorbs
  // no-ops) but never touches loading/error state — a background refetch
  // failing must not blank data the user is already looking at. Interceptors
  // are skipped: each entry's dependencies were loaded when first committed.
  private _revalidate(names: string[]): Promise<void> {
    const inflight = this._config
      .batchGet(names)
      .then((response) => this._setResources(response[this._config.field]))
      .catch(() => {}) // Atomic batch: keep every stale entry.
      .finally(() => {
        for (const name of names) this._nameToInflight.delete(name);
      });
    for (const name of names) this._nameToInflight.set(name, inflight);
    return inflight;
  }

  private _evict(name: string): void {
    this._nameToFetchedAt.delete(name);
    this._nameToResource.update((map) => {
      if (!map.has(name)) return map;
      const next = new Map(map);
      next.delete(name);
      return next;
    });
  }

  // Builds the expected post-update resource locally — the request's resource
  // applied onto the cached entry per the update mask (Go pbfieldmask
  // semantics via @malonaz/aip/fieldmask). Skipped when nothing is cached (no
  // entry to preview) or the mask is absent (server semantics for a missing
  // mask depend on which request fields are "set" — undecidable here).
  private _applyOptimisticUpdate(
    init: MessageInitShape<GenMessage<R>> | undefined,
    maskPaths: readonly string[] | undefined,
  ): (() => void) | undefined {
    const name = init?.name;
    if (!init || !name) return undefined;
    const current = this._nameToResource.get().get(name);
    if (!current) return undefined;
    const paths = maskPaths ?? [];
    if (paths.length === 0) return undefined;
    // create() materializes the init shape into a real message for masked copying.
    const patch = create(this._config.schema, init);
    const merged = applyFieldMask(this._config.schema, current, patch, paths);
    // etag is server-owned; never let a masked (or "*") write blank it.
    merged.etag = current.etag;
    return this._applyOptimisticSet(merged);
  }

  // Force-writes an optimistic resource into the cache. Unlike _setResource,
  // isSameContent is skipped: the optimistic value carries the pre-mutation
  // etag, which would otherwise short-circuit the write. The returned rollback
  // only reverts if the entry still holds the optimistic object, so a server
  // response (or any newer write) landing in between is never clobbered.
  private _applyOptimisticSet(resource: R): () => void {
    const previous = this._nameToResource.get().get(resource.name);
    this._nameToResource.update((map) => {
      const next = new Map(map);
      next.set(resource.name, resource);
      return next;
    });
    return () => {
      this._nameToResource.update((map) => {
        if (map.get(resource.name) !== resource) return map; // superseded — leave it
        const next = new Map(map);
        if (previous) next.set(resource.name, previous);
        else next.delete(resource.name);
        return next;
      });
    };
  }

  private _removeResource(name: string): void {
    this._evict(name);
    for (const collection of this._keyToCollection.values())
      collection.removeByName(name);
  }

  // Drops the cached entry and all collection memberships for a name, returning
  // a rollback restoring what was removed. The cache entry is only restored if
  // still absent (a refetch that repopulated it in the meantime wins).
  private _applyOptimisticRemove(name: string): () => void {
    const removed = this._nameToResource.get().get(name);
    this._evict(name);
    const collectionUndos: (() => void)[] = [];
    for (const collection of this._keyToCollection.values()) {
      collectionUndos.push(collection.removeByNameUndoable(name));
    }
    return () => {
      if (removed) {
        this._nameToResource.update((map) => {
          if (map.has(name)) return map;
          const next = new Map(map);
          next.set(name, removed);
          return next;
        });
      }
      for (const undo of collectionUndos) undo();
    };
  }

  // Whether a fresh response carries nothing new. The etag covers the stored
  // row; query joins are compared alongside it. An empty or absent etag never matches.
  private _isSameContent(a: R, b: R): boolean {
    return (
      !!a.etag && a.etag === b.etag && (this._config.sameJoins?.(a, b) ?? true)
    );
  }

  private _setResource(resource: R): void {
    // A successful server response supersedes any cached read error.
    this._clearError(resource.name);
    this._nameToFetchedAt.set(resource.name, Date.now());
    this._nameToResource.update((map) => {
      // Identical content keeps map identity so no listeners fire.
      const existing = map.get(resource.name);
      if (existing && this._isSameContent(existing, resource)) return map;
      const next = new Map(map);
      next.set(resource.name, resource);
      return next;
    });
  }

  private _setResources(resources: readonly R[]): void {
    if (resources.length === 0) return;
    this._clearErrorMany(resources.map((resource) => resource.name));
    const now = Date.now();
    for (const resource of resources)
      this._nameToFetchedAt.set(resource.name, now);
    this._nameToResource.update((map) => {
      let next: Map<string, R> | undefined;
      for (const resource of resources) {
        const existing = map.get(resource.name);
        if (existing && this._isSameContent(existing, resource)) continue;
        next ??= new Map(map);
        next.set(resource.name, resource);
      }
      return next ?? map;
    });
  }

  private _setLoading(name: string, isLoading: boolean): void {
    this._loadingNameSet.update((set) => {
      const next = new Set(set);
      if (isLoading) next.add(name);
      else next.delete(name);
      return next;
    });
  }

  private _setLoadingMany(names: readonly string[], isLoading: boolean): void {
    this._loadingNameSet.update((set) => {
      const next = new Set(set);
      for (const name of names) {
        if (isLoading) next.add(name);
        else next.delete(name);
      }
      // Batch names are all-added or all-removed together, so an unchanged size means no-op;
      // keep set identity to avoid firing listeners.
      return next.size === set.size ? set : next;
    });
  }

  private _setError(name: string, error: ConnectError): void {
    this._nameToError.update((map) => {
      const next = new Map(map);
      next.set(name, error);
      return next;
    });
  }

  private _setErrorMany(names: readonly string[], error: ConnectError): void {
    this._nameToError.update((map) => {
      const next = new Map(map);
      for (const name of names) next.set(name, error);
      return next;
    });
  }

  private _clearError(name: string): void {
    this._nameToError.update((map) => {
      if (!map.has(name)) return map;
      const next = new Map(map);
      next.delete(name);
      return next;
    });
  }

  private _clearErrorMany(names: readonly string[]): void {
    this._nameToError.update((map) => {
      let next: Map<string, ConnectError> | undefined;
      for (const name of names) {
        if (!map.has(name)) continue;
        next ??= new Map(map);
        next.delete(name);
      }
      return next ?? map;
    });
  }
}

// AIP-155 request_id, on the create requests that carry one.
const requestIdOf = (request: object): string | undefined =>
  'requestId' in request && typeof request.requestId === 'string'
    ? request.requestId
    : undefined;
