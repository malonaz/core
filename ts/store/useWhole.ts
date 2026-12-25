import { useEffect } from 'react';

interface Pages {
  hasNextPage: boolean;
  loading: boolean;
  fetchNextPage: () => void;
}

/**
 * Reads a collection whole, page after page: for the few lists small enough that their page
 * groups, filters or sorts them in the browser.
 */
export const useWhole = <Collection extends Pages>(
  collection: Collection,
): Collection => {
  const { hasNextPage, loading, fetchNextPage } = collection;
  useEffect(() => {
    if (hasNextPage && !loading) fetchNextPage();
  }, [hasNextPage, loading, fetchNextPage]);
  return collection;
};
