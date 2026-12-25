import type { DescMessage, MessageShape } from '@bufbuild/protobuf';
import { anyUnpack } from '@bufbuild/protobuf/wkt';
import { type Client, Code, ConnectError } from '@connectrpc/connect';
import type {
  Operation,
  Operations,
} from '@proto/google/longrunning/operations_pb';
import type { Status } from '@proto/google/rpc/status_pb';

// Each WaitOperation call holds under the transport's 30s deadline.
const WAIT_SECONDS = 20;

// A failed operation, thrown as the call would have: google.rpc.Status codes
// are Connect codes, and its details are carried as incoming details so
// fieldViolations / localizedMessages read them unchanged.
export const errorFromStatus = (status: Status): ConnectError => {
  const error = new ConnectError(status.message, status.code as Code);
  for (const detail of status.details) {
    error.details.push({
      type: detail.typeUrl.replace(/^.*\//, ''),
      value: detail.value,
    });
  }
  return error;
};

export interface WaitOptions {
  timeoutMs?: number;
  // Aborts the wait in flight, and so the whole wait.
  signal?: AbortSignal;
  // Sees the operation after every wait, done or not, to read the progress
  // its metadata reports; waits turn short so that progress stays live.
  onProgress?: (operation: Operation) => void;
}

// Each wait holds this long when a caller follows the operation's progress.
const PROGRESS_WAIT_SECONDS = 2;

// Waits out an AIP-151 operation and returns it done, its outcome unread:
// for callers that keep a failure as its google.rpc.Status, not a throw.
export const waitOperationDone = async (
  operations: Client<typeof Operations>,
  started: Operation,
  { timeoutMs, signal, onProgress }: WaitOptions = {},
): Promise<Operation> => {
  const seconds = BigInt(onProgress ? PROGRESS_WAIT_SECONDS : WAIT_SECONDS);
  let operation = started;
  onProgress?.(operation);
  while (!operation.done) {
    operation = await operations.waitOperation(
      { name: operation.name, timeout: { seconds } },
      { timeoutMs, signal },
    );
    onProgress?.(operation);
  }
  return operation;
};

// An operation's metadata as `schema`, if it reports any.
export const operationMetadata = <Desc extends DescMessage>(
  operation: Operation,
  schema: Desc,
): MessageShape<Desc> | undefined =>
  operation.metadata && anyUnpack(operation.metadata, schema);

// A done operation's response as `schema`; a failed operation throws its
// status as a ConnectError.
export const operationResponse = <Desc extends DescMessage>(
  operation: Operation,
  schema: Desc,
): MessageShape<Desc> => {
  if (operation.result.case === 'error') {
    throw errorFromStatus(operation.result.value);
  }
  const response =
    operation.result.case === 'response'
      ? anyUnpack(operation.result.value, schema)
      : undefined;
  if (!response) {
    throw new ConnectError(
      `operation ${operation.name} finished without a ${schema.typeName}`,
      Code.Internal,
    );
  }
  return response;
};

// Runs an AIP-151 operation to completion and returns its response as
// `schema`; a failed operation throws its status as a ConnectError, so
// callers handle a long-running method exactly like a unary one.
export const awaitOperation = async <Desc extends DescMessage>(
  operations: Client<typeof Operations>,
  started: Operation,
  schema: Desc,
  options?: WaitOptions,
): Promise<MessageShape<Desc>> =>
  operationResponse(
    await waitOperationDone(operations, started, options),
    schema,
  );
