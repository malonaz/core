import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { createClient, createRouterTransport } from '@connectrpc/connect';
import { Operations } from '@proto/google/longrunning/operations_pb';
import { defaultTransport, setDefaultTransport } from '../defaultTransport';

const client = createClient(Operations, defaultTransport);

describe('defaultTransport', () => {
  it('refuses a call made before a transport is set', async () => {
    await assert.rejects(client.getOperation({ name: 'operations/a' }), {
      message:
        'no default transport: call setDefaultTransport before the first call',
    });
  });

  it('forwards each call to the transport set last', async () => {
    const answering = (done: boolean) =>
      createRouterTransport(({ service }) =>
        service(Operations, { getOperation: ({ name }) => ({ name, done }) }),
      );
    setDefaultTransport(answering(false));
    assert.equal(
      (await client.getOperation({ name: 'operations/a' })).done,
      false,
    );
    setDefaultTransport(answering(true));
    assert.equal(
      (await client.getOperation({ name: 'operations/a' })).done,
      true,
    );
  });
});
