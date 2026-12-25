import { fromBinary, type Message, toBinary } from '@bufbuild/protobuf';
import type { GenMessage } from '@bufbuild/protobuf/codegenv2';
import { base64Decode, base64Encode } from '@bufbuild/protobuf/wire';

export interface Annotatable {
  annotations?: Record<string, string>;
}

// Handle for a declared annotation whose value is an opaque string — the
// counterpart of Go's aip.StringAnnotation. Annotations are bookkeeping
// written by tooling, never by users: no filter clauses, no update masks.
export class Annotation {
  constructor(readonly key: string) {}

  has(resource: Annotatable | undefined): boolean {
    return resource?.annotations != null && this.key in resource.annotations;
  }

  get(resource: Annotatable | undefined): string | undefined {
    return resource?.annotations?.[this.key];
  }

  set(resource: Annotatable, value: string): void {
    (resource.annotations ??= {})[this.key] = value;
  }

  delete(resource: Annotatable): void {
    delete resource.annotations?.[this.key];
  }

  toString(): string {
    return this.key;
  }
}

// Handle for a declared annotation whose value is a proto message on the
// wire (binary, base64) — the counterpart of Go's aip.TypedAnnotation[T].
export class TypedAnnotation<T extends Message> {
  constructor(
    readonly key: string,
    readonly schema: GenMessage<T>,
  ) {}

  has(resource: Annotatable | undefined): boolean {
    return resource?.annotations != null && this.key in resource.annotations;
  }

  // Throws on a malformed value, as the Go accessor returns an error.
  get(resource: Annotatable | undefined): T | undefined {
    const raw = resource?.annotations?.[this.key];
    if (raw === undefined) return undefined;
    return fromBinary(this.schema, base64Decode(raw));
  }

  set(resource: Annotatable, value: T): void {
    (resource.annotations ??= {})[this.key] = base64Encode(
      toBinary(this.schema, value),
    );
  }

  delete(resource: Annotatable): void {
    delete resource.annotations?.[this.key];
  }

  toString(): string {
    return this.key;
  }
}
