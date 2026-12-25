import { toUpperSnake } from '../names';

// A label or annotation key's constant: its name past the prefix, as Go names
// its field (`user.onikisu.com/contact-classification-pin` →
// `CONTACT_CLASSIFICATION_PIN`).
export const constantName = (key: string): string =>
  toUpperSnake(key.slice(key.lastIndexOf('/') + 1));
