import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import {
  type AppStateSource,
  appShownNotifier,
  appStateVisibility,
  documentVisibility,
  SHOWN_THROTTLE_MS,
} from '../visibility';

// An AppState whose changes the test drives.
const fakeAppState = (initial: string) => {
  const listeners: ((state: string) => void)[] = [];
  const appState: AppStateSource & {
    currentState: string;
    set(state: string): void;
  } = {
    currentState: initial,
    addEventListener: (_type, listener) => listeners.push(listener),
    set(state) {
      this.currentState = state;
      for (const listener of listeners) listener(state);
    },
  };
  return appState;
};

describe('appStateVisibility', () => {
  it('is hidden in the background and shown on each return from it, never from inactive', () => {
    const appState = fakeAppState('active');
    const visibility = appStateVisibility(appState);
    const shown: string[] = [];
    visibility.onShown(() => shown.push(appState.currentState));
    const hidden: boolean[] = [visibility.isHidden()];
    // Face ID and back; then the background, through inactive, back; again.
    for (const state of [
      'inactive',
      'active',
      'background',
      'inactive',
      'active',
      'background',
      'active',
    ]) {
      appState.set(state);
      hidden.push(visibility.isHidden());
    }
    assert.deepEqual(
      { hidden, shown },
      {
        hidden: [false, false, false, true, false, false, true, false],
        shown: ['active', 'active'],
      },
    );
  });
});

describe('documentVisibility', () => {
  it('follows the tab, and without a document is never hidden', () => {
    let visibilityState: DocumentVisibilityState = 'visible';
    let onChange = () => {};
    const doc = {
      get visibilityState() {
        return visibilityState;
      },
      addEventListener: (_type: string, listener: () => void) => {
        onChange = listener;
      },
    } as unknown as Document;
    const visibility = documentVisibility(doc);
    let shown = 0;
    visibility.onShown(() => {
      shown += 1;
    });
    visibilityState = 'hidden';
    onChange();
    const hidden = visibility.isHidden();
    visibilityState = 'visible';
    onChange();
    assert.deepEqual(
      { hidden, shown, headless: documentVisibility(undefined).isHidden() },
      { hidden: true, shown: 1, headless: false },
    );
  });
});

describe('appShownNotifier', () => {
  it('runs every listener once per return, at most once per throttle window', () => {
    const appState = fakeAppState('background');
    let now = 0;
    const appShown = appShownNotifier(appStateVisibility(appState), () => now);
    const runs: string[] = [];
    appShown.onShown(() => runs.push(`stores@${now}`));
    appShown.onShown(() => runs.push(`rpc@${now}`));
    appState.set('active');
    now = SHOWN_THROTTLE_MS - 1;
    appState.set('background');
    appState.set('active');
    now = SHOWN_THROTTLE_MS;
    appState.set('background');
    appState.set('active');
    assert.deepEqual(runs, [
      'stores@0',
      'rpc@0',
      `stores@${SHOWN_THROTTLE_MS}`,
      `rpc@${SHOWN_THROTTLE_MS}`,
    ]);
  });

  it('records every return, a throttled one included', () => {
    const appState = fakeAppState('active');
    let now = 0;
    const appShown = appShownNotifier(appStateVisibility(appState), () => now);
    const shownAt = [appShown.shownAt()];
    for (const at of [100, 100 + SHOWN_THROTTLE_MS - 1]) {
      now = at;
      appState.set('background');
      appState.set('active');
      shownAt.push(appShown.shownAt());
    }
    // Backgrounded since: no return yet.
    now = 60_000;
    appState.set('background');
    shownAt.push(appShown.shownAt());
    assert.deepEqual(shownAt, [
      Number.NEGATIVE_INFINITY,
      100,
      100 + SHOWN_THROTTLE_MS - 1,
      100 + SHOWN_THROTTLE_MS - 1,
    ]);
  });
});
