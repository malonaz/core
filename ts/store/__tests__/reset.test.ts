import './dom';
import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Code, ConnectError } from '@connectrpc/connect';
import { act, renderHook } from '@testing-library/react';

import { useResource, useResources } from '../hooks';
import { book, flush, setup } from './harness';

const A = book('a');
const B = book('b');
const unavailable = () => new ConnectError('down', Code.Unavailable);

// What a result shows, without its functions.
const shown = ({
  data,
  loading,
  error,
}: {
  data: unknown;
  loading: boolean;
  error: ConnectError | undefined;
}) => ({ data, loading, error: error?.code });

describe('reset', () => {
  it('reads a failed resource again, and its success clears the error', async () => {
    const { gateway, store } = setup();
    const { result, unmount } = renderHook(() =>
      useResource(store, A.name, []),
    );
    await act(async () => {
      gateway.gets[0]?.reply.reject(unavailable());
      await flush();
    });
    const failed = shown(result.current);
    await act(async () => {
      result.current.reset();
      gateway.gets[1]?.reply.resolve(A);
      await flush();
    });
    const after = shown(result.current);
    unmount();
    assert.deepEqual(
      { failed, after, gets: gateway.gets.length },
      {
        failed: { data: undefined, loading: false, error: Code.Unavailable },
        after: { data: A, loading: false, error: undefined },
        gets: 2,
      },
    );
  });

  it('reads failed resources again, together', async () => {
    const { gateway, store } = setup();
    const names = [A.name, B.name];
    const { result, unmount } = renderHook(() =>
      useResources(store, names, []),
    );
    await act(async () => {
      gateway.batchGets[0]?.reply.reject(unavailable());
      await flush();
    });
    const failed = shown(result.current);
    await act(async () => {
      result.current.reset();
      gateway.batchGets[1]?.reply.resolve({ books: [A, B] });
      await flush();
    });
    const after = shown(result.current);
    unmount();
    assert.deepEqual(
      { failed, after, asked: gateway.batchGets.map((call) => call.names) },
      {
        failed: { data: undefined, loading: false, error: Code.Unavailable },
        after: { data: [A, B], loading: false, error: undefined },
        asked: [names, names],
      },
    );
  });
});
