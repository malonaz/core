import type { DescField, DescMessage, MessageShape } from '@bufbuild/protobuf';
import { ConnectError } from '@connectrpc/connect';
import {
  type Violation,
  ViolationsSchema,
} from '@proto/buf/validate/validate_pb';
import {
  type ErrorInfo,
  ErrorInfoSchema,
  LocalizedMessageSchema,
} from '@proto/google/rpc/error_details_pb';

export const rangeErrorDetails = <Desc extends DescMessage>(
  err: unknown,
  schema: Desc,
  fn: (detail: MessageShape<Desc>) => boolean,
): void => {
  if (!(err instanceof ConnectError)) return;
  for (const detail of ConnectError.from(err).findDetails(schema)) {
    if (!fn(detail)) return;
  }
};

// protovalidate rejections (core's validation middleware) attach a
// buf.validate.Violations detail to the InvalidArgument status. Returns the
// violations, empty for any other error shape.
export const fieldViolations = (err: unknown): Violation[] => {
  if (!(err instanceof ConnectError)) return [];
  return ConnectError.from(err)
    .findDetails(ViolationsSchema)
    .flatMap((detail) => detail.violations);
};

export const localizedMessages = (err: unknown): string[] => {
  if (!(err instanceof ConnectError)) return [];
  return ConnectError.from(err)
    .findDetails(LocalizedMessageSchema)
    .map((detail) => detail.message)
    .filter(Boolean);
};

// The ErrorInfo a service of `domain` (e.g. "library.test.malonaz.com") attached to its
// refusal: its reason and metadata. Undefined for any other error. Core's
// injector adds a reasonless one beside the service's own: never this one.
export const errorInfo = (
  err: unknown,
  domain: string,
): ErrorInfo | undefined => {
  if (!(err instanceof ConnectError)) return undefined;
  return ConnectError.from(err)
    .findDetails(ErrorInfoSchema)
    .find((detail) => detail.domain === domain && detail.reason !== '');
};

// A generated proto enum: its value names map to numbers (and back).
type ProtoEnum = Record<string, string | number>;

// The typed reason of a refusal by a service of `domain`, read against its
// ErrorReason enum (e.g. `errorReason(err, 'library.test.malonaz.com', ErrorReason)`).
// The wire reason is the value's `external` name, the enum's local name; an
// unknown or UNSPECIFIED reason is undefined.
export const errorReason = <E extends ProtoEnum>(
  err: unknown,
  domain: string,
  reasons: E,
): E[keyof E] | undefined => {
  const reason = errorInfo(err, domain)?.reason;
  if (!reason) return undefined;
  // A numeric enum maps values back to names too: only a name is a reason.
  const value = reasons[reason];
  return typeof value === 'number' && value !== 0
    ? (value as E[keyof E])
    : undefined;
};

// Property path into the generated message shape: camelCase localNames with
// list indices and map keys as segments, e.g. "metadata.postalAddress.locality"
// or "items.0.name". Anything mirroring the generated init shape (stores,
// form values) can be addressed with this path directly.
//
// Walks `schema` by field number via reflection; returns undefined when the
// violation does not resolve within it (e.g. a request-level field).
export const violationLocalPath = (
  schema: DescMessage,
  violation: Violation,
  // The request field wrapping the resource (e.g. "book"): server
  // violations are request-relative, client-side ones resource-relative.
  prefix?: string,
): string | undefined => {
  const elements = violation.field?.elements ?? [];
  const start = prefix && elements[0]?.fieldName === prefix ? 1 : 0;
  if (start >= elements.length) return undefined;
  let desc: DescMessage | undefined = schema;
  const parts: string[] = [];
  for (const element of elements.slice(start)) {
    // Match number AND name: a violation from a different message (e.g. a
    // request-level field when this walk expects the resource) must not
    // resolve through an accidental field-number collision.
    const field: DescField | undefined = desc?.fields.find(
      (f) => f.number === element.fieldNumber && f.name === element.fieldName,
    );
    if (!field) return undefined;
    parts.push(field.localName);
    const { subscript } = element;
    if (subscript.case !== undefined) parts.push(String(subscript.value));
    // Only message kinds descend; a scalar mid-path fails the next lookup.
    desc = field.message;
  }
  return parts.join('.');
};
