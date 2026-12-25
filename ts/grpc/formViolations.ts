import type { DescMessage, MessageInitShape } from '@bufbuild/protobuf';
import { Code, ConnectError } from '@connectrpc/connect';
import type { Violation } from '@proto/buf/validate/validate_pb';
import { fieldViolations, violationLocalPath } from './errors';

// The client-side validator (./validate), loaded on first use: protovalidate
// and CEL stay out of the importing chunk. Calling it early preloads them.
// Unmemoized, so a rejection is never replayed from here; Chrome and Firefox
// still keep a chunk that failed to load failed until the page reloads.
export const loadValidator = () =>
  import('./validate').then((module) => module.validateMessage);

// A violation resolved onto a form field, in violation order.
export interface ViolationEntry<Field extends string> {
  field: Field;
  message: string;
}

export type FieldErrors<Field extends string> = Partial<Record<Field, string>>;

// Collapses ordered entries into the record shape plain-state forms consume;
// first violation per field wins.
export const toFieldErrors = <Field extends string>(
  entries: ViolationEntry<Field>[],
): FieldErrors<Field> => {
  const errors: FieldErrors<Field> = {};
  for (const { field, message } of entries) errors[field] ??= message;
  return errors;
};

/**
 * Binds a resource message's buf.validate rules to a form, form-library
 * agnostic: violations resolve to field names via the mirror-naming
 * convention — form fields are named after
 * the resource's generated proto properties, so the derived path *is* the
 * field name. `aliases` is the escape hatch for fields that deliberately
 * break the mirror, keyed by derived path; `messages` words a field for the
 * person, over the rules' own messages (written for developers). A service's
 * refusal in its own words (FailedPrecondition: "Use your customer's email
 * address") keeps them. `isField` decides whether an
 * unaliased derived path is a real form field: react-hook-form adapters gate
 * on getValues, state forms on a name whitelist.
 *
 * - `fromViolations` maps violations: a pre-flight's (validateMessage run
 *   on the message about to be sent) or those a resource holds as state.
 * - `fromError` maps a failed RPC's InvalidArgument violations back.
 */
export const violationBinding = <
  Desc extends DescMessage,
  Field extends string,
>({
  schema,
  prefix,
  aliases = {},
  messages = {},
}: {
  // The resource message whose rules to enforce.
  schema: Desc;
  // The request field wrapping the resource (e.g. "book"): server
  // violations are request-relative, pre-flight ones resource-relative.
  prefix?: string;
  aliases?: Record<string, Field>;
  messages?: Partial<Record<Field, string>>;
}) => {
  const map = (
    violations: Violation[],
    isField: (path: string) => boolean,
    keepMessages = false,
  ): ViolationEntry<Field>[] => {
    const entries: ViolationEntry<Field>[] = [];
    for (const violation of violations) {
      const path = violationLocalPath(schema, violation, prefix);
      if (!path) continue;
      const field =
        aliases[path] ?? (isField(path) ? (path as Field) : undefined);
      if (!field) continue;
      const message = keepMessages ? undefined : messages[field];
      entries.push({ field, message: message ?? violation.message });
    }
    return entries;
  };
  return {
    fromError: (
      err: unknown,
      isField: (path: string) => boolean,
    ): ViolationEntry<Field>[] =>
      map(
        fieldViolations(err),
        isField,
        err instanceof ConnectError && err.code === Code.FailedPrecondition,
      ),
    fromViolations: (
      violations: Violation[],
      isField: (path: string) => boolean,
    ): ViolationEntry<Field>[] => map(violations, isField),
  };
};

// State-form flavor (apps without react-hook-form): mirrored
// field names are whitelisted up front and violations come back as an
// errors record. Its preflight awaits the lazily loaded validator.
export const stateViolationBinding = <
  Desc extends DescMessage,
  Field extends string,
>({
  fields,
  ...options
}: {
  schema: Desc;
  prefix?: string;
  fields: readonly Field[];
  aliases?: Record<string, Field>;
  messages?: Partial<Record<Field, string>>;
}) => {
  const binding = violationBinding<Desc, Field>(options);
  const isField = (path: string) => fields.includes(path as Field);
  return {
    preflight: async (
      init: MessageInitShape<Desc>,
    ): Promise<FieldErrors<Field>> => {
      const validateMessage = await loadValidator();
      return toFieldErrors(
        binding.fromViolations(validateMessage(options.schema, init), isField),
      );
    },
    fromError: (err: unknown): FieldErrors<Field> =>
      toFieldErrors(binding.fromError(err, isField)),
  };
};
