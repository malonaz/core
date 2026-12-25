import { useCallback, useEffect, useState } from 'react';

import { isAppHidden } from './revalidation';

// The one cadence primitive: a surface whose being told is the product
// revalidates through the store on a timer, never fetching on its own.
// Everything else relies on the store's mount and visibility revalidation.

export const LIVE_INTERVAL_MS = 5000;

/**
 * Calls `refresh` every `visibleMs` while the page is visible and, when
 * `hiddenMs` is given, every `hiddenMs` while hidden (else not at all).
 * Returns the stop.
 */
export const startLive = (
  refresh: () => unknown,
  visibleMs: number,
  hiddenMs?: number,
  isHidden: () => boolean = isAppHidden,
): (() => void) => {
  let last = Date.now();
  const id = setInterval(() => {
    const now = Date.now();
    if (isHidden() && (hiddenMs === undefined || now - last < hiddenMs)) return;
    last = now;
    void refresh();
  }, visibleMs);
  return () => clearInterval(id);
};

/**
 * Runs `refresh` on a cadence while mounted (see `startLive`). Callers pass a
 * collection's `revalidate` (rows stay put, membership swaps) or a store's
 * `invalidate` — never `reset`, which blanks the view.
 */
export const useLive = (
  refresh: () => unknown,
  visibleMs = LIVE_INTERVAL_MS,
  hiddenMs?: number,
): void => {
  useEffect(
    () => startLive(refresh, visibleMs, hiddenMs),
    [refresh, visibleMs, hiddenMs],
  );
};

const NOOP = () => {};

/**
 * `Date.now()`, re-read on the live cadence while `active`: for views defined
 * against the clock (a lapsed lease) rather than the data.
 */
export const useNow = (
  active: boolean,
  interval = LIVE_INTERVAL_MS,
): number => {
  const [now, setNow] = useState(Date.now);
  const tick = useCallback(() => setNow(Date.now()), []);
  // Becoming active reads the clock at once, not a tick later.
  useEffect(() => {
    if (active) tick();
  }, [active, tick]);
  useLive(active ? tick : NOOP, interval);
  return now;
};
