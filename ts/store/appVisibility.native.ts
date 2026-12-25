// Native implementation — Metro selects this on iOS/Android.
import { AppState } from 'react-native';
import { appStateVisibility } from './visibility';

// The app's: AppState (its generic addEventListener, narrowed to 'change').
export const appVisibility = appStateVisibility({
  get currentState() {
    return AppState.currentState;
  },
  addEventListener: (type, listener) =>
    AppState.addEventListener(type, listener),
});
