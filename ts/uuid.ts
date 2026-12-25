import { v4, v5 } from 'uuid';

// A random id: crypto.randomUUID is missing before Safari 15.4.
export const randomUuid = (): string => v4();

// Go's uuid.NewV5(namespace, name), in uuid's argument order.
export const namedUuid = (name: string, namespace: string): string =>
  v5(name, namespace);

export const namedUuidBytes = (name: string, namespace: string): Uint8Array =>
  v5(name, namespace, new Uint8Array(16));
