import { documentVisibility } from './visibility';

// The browser's: the tab's visibility.
export const appVisibility = documentVisibility(
  typeof document === 'undefined' ? undefined : document,
);
