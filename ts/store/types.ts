import type { Message } from '@bufbuild/protobuf';
import type { Observable } from 'micro-observables';

// What every stored resource carries: AIP-122 name and, unless immutable (tracker's Link), AIP-154 etag.
export type Resource = Message & { name: string; etag?: string };

// Response interceptor: runs after a read RPC resolves and BEFORE the store
// commits the result (cache write / page commit). Use it to batch-load related
// resources into their stores, so committed data guarantees its dependencies
// are cached (no partial-join renders). A rejection fails the read: nothing is
// committed and the error surfaces exactly like a failed RPC; the caller's
// normal retry surface re-runs the fetch (and the interceptor). No automatic
// retries are performed.
//
// Sharp edges:
// - Inflight dedup wins: concurrent reads for overlapping names piggyback on
//   the first inflight fetch — only the first caller's interceptor runs.
//   Interceptors must therefore be idempotent prefetches.
// - Never read the same store/name being intercepted: the interceptor runs
//   inside that name's inflight promise, so a nested get for it awaits itself
//   (deadlock). Fetch OTHER resources only.
// - The guarantee is at commit time, not forever: a later invalidate() on a
//   dependency refreshes or evicts it without re-running the interceptor.
export type Interceptor<R> = (resources: readonly R[]) => Promise<void>;

// A BatchGet/List/Search response: the resources sit in the field named after
// the plural (BatchGetBooksResponse.books).
export type Resources<K extends string, R> = { readonly [F in K]: R[] };

export type Page<K extends string, R> = Resources<K, R> & {
  readonly nextPageToken: string;
};

// The shared resource map a collection or search reads rows from and
// ingests fetched pages into.
export interface ResourceCache<R> {
  readonly nameToResource: Observable<ReadonlyMap<string, R>>;
  ingest(resources: readonly R[]): void;
}

// A list or search RPC binding: the normalized params plus the page token.
export type PageCall<P, K extends string, R, Response = Page<K, R>> = (
  request: P & { readonly pageToken: string },
) => Promise<Response>;
