import {
  createRegistry,
  type DescMessage,
  type MessageShape,
  toJson,
} from '@bufbuild/protobuf';
import { Code, ConnectError, type Interceptor } from '@connectrpc/connect';
import { file_google_rpc_error_details } from '@proto/google/rpc/error_details_pb';

/**
 * Sets a deadline on every unary call via the `grpc-timeout` header ("m" =
 * milliseconds). Skips requests that already carry an explicit timeout, and
 * streams: a stream is open for as long as the caller keeps it, so a deadline
 * there is the caller's to set via `timeoutMs`.
 */
export const timeoutInterceptor =
  (durationMs: number): Interceptor =>
  (next) =>
  async (request) => {
    if (!request.stream && !request.header.get('grpc-timeout')) {
      request.header.set('grpc-timeout', `${durationMs}m`);
    }
    return next(request);
  };

/**
 * Injects a Bearer token from an async provider.
 * Pass your app's token-fetching function (e.g. Firebase getToken).
 */
export const jwtInterceptor =
  (getToken: () => Promise<string | null | undefined>): Interceptor =>
  (next) =>
  async (request) => {
    const token = await getToken();
    if (token) {
      request.header.set('Authorization', `Bearer ${token}`);
    }
    return next(request);
  };

// Registry of the standard google.rpc error detail messages, used both to
// decode ConnectError details and to look up their schemas for serialization.
const errorDetailsRegistry = createRegistry(file_google_rpc_error_details);

// Any-typed fields (e.g. google.rpc.Status.details) can only be encoded to JSON
// when their concrete type is in the registry; fall back to the raw message so
// logging never throws.
const safeToJson = <Desc extends DescMessage>(
  schema: Desc,
  message: MessageShape<Desc>,
): unknown => {
  try {
    return toJson(schema, message, { registry: errorDetailsRegistry });
  } catch {
    return message;
  }
};

/** Decode and JSON-serialize a ConnectError's google.rpc details. */
const errorDetailsForLog = (err: ConnectError): unknown[] =>
  err.findDetails(errorDetailsRegistry).map((detail) => {
    const schema = errorDetailsRegistry.getMessage(detail.$typeName);
    return schema ? safeToJson(schema, detail) : detail;
  });

interface TapHandlers<T> {
  onChunk: (chunk: T, index: number) => void;
  onEnd?: (count: number) => void;
  onError?: (err: unknown, count: number) => void;
}

// Generic pass-through tap: preserves the iterable's element type so stream
// requests/responses can be observed without any type assertions.
async function* tapStream<T>(
  iterable: AsyncIterable<T>,
  handlers: TapHandlers<T>,
): AsyncIterable<T> {
  let count = 0;
  try {
    for await (const chunk of iterable) {
      count += 1;
      handlers.onChunk(chunk, count);
      yield chunk;
    }
    handlers.onEnd?.(count);
  } catch (err) {
    handlers.onError?.(err, count);
    throw err;
  }
}

interface LoggingInterceptorOptions {
  /** Whether logging is enabled. When false the interceptor is a passthrough. */
  enabled: boolean;
  /** Label prefix for log lines (default: "gRPC"). */
  label?: string;
}

/**
 * Logs unary and streaming gRPC calls with timing, request/response bodies,
 * and decoded google.rpc error details. Messages are logged via proto JSON
 * (`toJson`), which snapshots them and handles bigint/bytes fields. The
 * caller decides `enabled` (no env access here).
 */
export const loggingInterceptor =
  ({ enabled, label = 'gRPC' }: LoggingInterceptorOptions): Interceptor =>
  (next) =>
  async (request) => {
    if (!enabled) return next(request);

    const method = `${request.service.typeName}/${request.method.name}`;
    const start = performance.now();
    const requestHeaders = Object.fromEntries(request.header);
    const durationMs = () => `${Math.round(performance.now() - start)}ms`;

    const requestChunks: unknown[] = [];
    const requestMessage = (): unknown =>
      request.stream
        ? requestChunks.length === 1
          ? requestChunks[0]
          : requestChunks
        : safeToJson(request.method.input, request.message);

    const logError = (err: unknown, context?: string) => {
      try {
        const suffix = context ? ` (${context})` : '';
        console.groupCollapsed(`🔴 ${label} ${method}${suffix}`);
        console.log('Duration:', durationMs());
        console.log('Request headers:', requestHeaders);
        console.log('Request message:', requestMessage());
        if (err instanceof ConnectError) {
          console.log('Code:', `${Code[err.code] ?? 'Unknown'} (${err.code})`);
          console.log('Message:', err.message);
          if (err.details.length > 0) {
            console.log('Details:', errorDetailsForLog(err));
          }
        } else {
          console.error(err);
        }
        console.groupEnd();
      } catch {}
    };

    let nextRequest = request;
    if (request.stream) {
      nextRequest = {
        ...request,
        message: tapStream(request.message, {
          onChunk: (chunk, index) => {
            const captured = safeToJson(request.method.input, chunk);
            requestChunks.push(captured);
            try {
              console.log(
                `📤 ${label} ${method} request chunk #${index}:`,
                captured,
              );
            } catch {}
          },
        }),
      };
    }

    try {
      console.groupCollapsed(`🔵 ${label} ${method}`);
      console.log('Request headers:', requestHeaders);
      if (request.stream) {
        console.log('Request: streaming — chunks logged inline as 📤');
      } else {
        console.log('Request message:', requestMessage());
      }
      console.log('Started at:', new Date().toISOString());
      console.groupEnd();
    } catch {}

    try {
      const response = await next(nextRequest);

      if (response.stream) {
        const chunks: unknown[] = [];
        return {
          ...response,
          message: tapStream(response.message, {
            onChunk: (chunk, index) => {
              const captured = safeToJson(request.method.output, chunk);
              chunks.push(captured);
              try {
                console.log(`🟡 ${label} ${method} chunk #${index}:`, captured);
              } catch {}
            },
            onEnd: (count) => {
              try {
                console.groupCollapsed(
                  `🟢 ${label} ${method} (stream end · ${count} chunks)`,
                );
                console.log('Duration:', durationMs());
                console.log('Request headers:', requestHeaders);
                console.log('Request message:', requestMessage());
                console.log(
                  'Response headers:',
                  Object.fromEntries(response.header),
                );
                console.log('All chunks:', chunks);
                console.log('Trailers:', Object.fromEntries(response.trailer));
                console.groupEnd();
              } catch {}
            },
            onError: (err, count) =>
              logError(err, `stream error after ${count} chunks`),
          }),
        };
      }

      try {
        console.groupCollapsed(`🟢 ${label} ${method}`);
        console.log('Duration:', durationMs());
        console.log('Request headers:', requestHeaders);
        console.log('Request message:', requestMessage());
        console.log('Response headers:', Object.fromEntries(response.header));
        console.log(
          'Response message:',
          safeToJson(request.method.output, response.message),
        );
        console.log('Trailers:', Object.fromEntries(response.trailer));
        console.groupEnd();
      } catch {}

      return response;
    } catch (err) {
      logError(err);
      throw err;
    }
  };
