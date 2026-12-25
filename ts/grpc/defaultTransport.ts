import type { Transport } from '@connectrpc/connect';

let current: Transport | undefined;

/**
 * Sets the transport `defaultTransport` forwards every call to: an app sets its
 * own once, at startup, before its first call. Setting it again replaces it,
 * on purpose: a test or a fixture answers in the app's place.
 */
export const setDefaultTransport = (transport: Transport): void => {
  current = transport;
};

const resolve = (): Transport => {
  if (current === undefined) {
    throw new Error(
      'no default transport: call setDefaultTransport before the first call',
    );
  }
  return current;
};

/**
 * The transport generated clients are created on. It resolves the app's on
 * each call rather than at import, so generated code imports nothing of the
 * app's and loading it never depends on the app's transport having loaded.
 */
export const defaultTransport: Transport = {
  unary: (method, signal, timeoutMs, header, input, contextValues) =>
    resolve().unary(method, signal, timeoutMs, header, input, contextValues),
  stream: (method, signal, timeoutMs, header, input, contextValues) =>
    resolve().stream(method, signal, timeoutMs, header, input, contextValues),
};
