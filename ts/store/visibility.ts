// Where "the app is shown again" comes from, per platform (appVisibility.ts,
// appVisibility.native.ts), and the one throttled fan-out every store and
// useRpc read listens to (revalidation.ts).

export interface AppVisibility {
  // Whether the app is out of sight: a background tab, a backgrounded app.
  isHidden(): boolean;
  // Calls back each time it comes back into sight.
  onShown(callback: () => void): void;
}

// visibilitychange only, deliberately NOT window "focus", which over-fires
// (DevTools → page clicks, file dialogs, iframes) while the tab was visible
// the whole time. Same reasoning as react-query v5's focusManager. Without a
// document (tests, SSR) it is never hidden and never shown.
export const documentVisibility = (
  doc: Pick<Document, 'visibilityState' | 'addEventListener'> | undefined,
): AppVisibility => ({
  isHidden: () => doc?.visibilityState === 'hidden',
  onShown: (callback) =>
    doc?.addEventListener('visibilitychange', () => {
      if (doc.visibilityState === 'visible') callback();
    }),
});

// React Native's AppState, as much of it as this reads.
export interface AppStateSource {
  readonly currentState: string | null | undefined;
  addEventListener(type: 'change', listener: (state: string) => void): unknown;
}

// A native app is out of sight only in the background, as a background tab:
// iOS's `inactive` (Face ID, a payment sheet, Control Center) keeps the
// screen in hand, so becoming active from it alone is no return.
export const appStateVisibility = (appState: AppStateSource): AppVisibility => {
  let away = appState.currentState === 'background';
  return {
    isHidden: () => appState.currentState === 'background',
    onShown: (callback) =>
      appState.addEventListener('change', (state) => {
        if (state === 'background') away = true;
        if (state !== 'active' || !away) return;
        away = false;
        callback();
      }),
  };
};

// Some platforms report one return in quick bursts; one sweep is enough.
export const SHOWN_THROTTLE_MS = 1_000;

export interface AppShownNotifier {
  // Registers a listener run when the app is shown again, at most once per
  // throttle window.
  onShown(listener: () => void): void;
  // When the app was last shown again: never (-Infinity) before its first return.
  shownAt(): number;
}

// Fans out `visibility`'s returns, and records the last one: a phone's network
// wakes after its screen, so its first calls may fail (isAbandoned).
export const appShownNotifier = (
  visibility: AppVisibility,
  now: () => number = Date.now,
): AppShownNotifier => {
  const listeners = new Set<() => void>();
  let shownAt = Number.NEGATIVE_INFINITY;
  let lastRunAt = Number.NEGATIVE_INFINITY;
  visibility.onShown(() => {
    shownAt = now();
    if (shownAt - lastRunAt < SHOWN_THROTTLE_MS) return;
    lastRunAt = shownAt;
    for (const listener of listeners) listener();
  });
  return {
    onShown: (listener) => {
      listeners.add(listener);
    },
    shownAt: () => shownAt,
  };
};
