import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { create } from '@bufbuild/protobuf';
import type { CallOptions, Client } from '@connectrpc/connect';
import {
  type Operation,
  OperationSchema,
  type Operations,
} from '@proto/google/longrunning/operations_pb';
import { waitOperationDone } from '../operations';

const started = create(OperationSchema, { name: 'operations/1' });
const running = create(OperationSchema, { name: 'operations/1' });
const done = create(OperationSchema, { name: 'operations/1', done: true });

// Answers each wait with the next operation; past them, holds until aborted.
const fakeOperations = (answers: Operation[]) => {
  const waits: string[] = [];
  const client = {
    waitOperation: ({ name }: { name: string }, { signal }: CallOptions) => {
      waits.push(name);
      const answer = answers.shift();
      if (answer) return Promise.resolve(answer);
      return new Promise((_, reject) =>
        signal?.addEventListener('abort', () => reject(signal.reason)),
      );
    },
  } as unknown as Client<typeof Operations>;
  return { client, waits };
};

describe('waitOperationDone', () => {
  it('waits until done, reporting each operation seen', async () => {
    const { client } = fakeOperations([running, done]);
    const seen: Operation[] = [];
    const result = await waitOperationDone(client, started, {
      onProgress: (operation) => seen.push(operation),
    });
    assert.deepEqual(
      { result, seen },
      {
        result: done,
        seen: [started, running, done],
      },
    );
  });

  it('stops waiting once its signal aborts', async () => {
    const { client, waits } = fakeOperations([running]);
    const controller = new AbortController();
    const waiting = waitOperationDone(client, started, {
      signal: controller.signal,
    });
    const reason = new Error('left');
    setTimeout(() => controller.abort(reason), 0);
    await assert.rejects(waiting, reason);
    assert.deepEqual(waits, ['operations/1', 'operations/1']);
  });
});
