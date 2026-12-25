// App-visibility revalidation shared by every resource store: each store
// registers a sweep that background-refetches whatever is currently observed.
import {
  type DescMessage,
  equals,
  type MessageShape,
} from '@bufbuild/protobuf';
import { appVisibility } from './appVisibility';
import { appShownNotifier } from './visibility';

// equals() for optional message fields: protobuf-es's takes two messages, and
// query-joined fields are absent when nothing joins.
export function sameMessage<Desc extends DescMessage>(
  schema: Desc,
  a: MessageShape<Desc> | undefined,
  b: MessageShape<Desc> | undefined,
): boolean {
  return (
    a === b || (a !== undefined && b !== undefined && equals(schema, a, b))
  );
}

// Chunk size for revalidation BatchGets.
export const REVALIDATE_BATCH_LIMIT = 100;

// Freshness window for the visibility sweep: anything fetched more recently
// is skipped. Explicit invalidation (invalidateCollections, the stale flag)
// deliberately ignores it — "I know this changed" beats "probably fresh".
export const REVALIDATE_STALE_MS = 30_000;

const appShown = appShownNotifier(appVisibility);

// Registers a callback to run when the app is shown again: the tab becomes
// visible on web, the app returns to the foreground on native
// (appVisibility). Stores are module-lifetime singletons, so there is
// deliberately no unsubscribe.
export const onAppVisible = appShown.onShown;

// When the app was last shown again (-Infinity before its first return).
export const appShownAt = appShown.shownAt;

// Whether the app is out of sight: a background tab, a backgrounded app.
export const isAppHidden = (): boolean => appVisibility.isHidden();
