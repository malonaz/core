import {
  create,
  type DescMessage,
  type MessageInitShape,
} from '@bufbuild/protobuf';
import { createValidator, violationsToProto } from '@bufbuild/protovalidate';
import type { Violation } from '@proto/buf/validate/validate_pb';

// NOTE: protovalidate and its CEL runtime are ~230KB minified — consuming apps
// must declare @bufbuild/protovalidate. Apps minding their entry chunk import
// this lazily, through formViolations' loadValidator.

// Singleton: the validator caches compiled rules per message type.
const validator = createValidator();

// Runs the same buf.validate rules the server enforces (core's validation
// middleware) against a message built from `init`. Violations are normalized
// to the wire proto — identical to the server's InvalidArgument details — so
// pre-flight and server errors share one violation -> field mapping.
export const validateMessage = <Desc extends DescMessage>(
  schema: Desc,
  init: MessageInitShape<Desc>,
): Violation[] => {
  const result = validator.validate(schema, create(schema, init));
  // "error" means a rule failed to compile/evaluate — a programming error,
  // not bad user input; defer to the server as the authority.
  if (result.kind !== 'invalid') return [];
  const [violations] = violationsToProto(result.violations);
  return violations.violations;
};
