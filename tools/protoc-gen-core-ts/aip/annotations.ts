import {
  type DescFile,
  type DescMessage,
  getOption,
  type Registry,
} from '@bufbuild/protobuf';
import type { GeneratedFile } from '@bufbuild/protoplugin';
import { annotation } from '@proto/malonaz/codegen/aip/v1/annotation_pb';
import { constantName } from './keys';

interface AnnotationEntry {
  name: string;
  key: string;
  // The message a typed annotation's value encodes; undefined for a string.
  valueType: DescMessage | undefined;
}

// An annotation's value_type, resolved as Go does: a bare name is relative to
// the declaring package, and the message must be a top-level one of the
// compilation unit (its file imported, or generated along).
const resolveValueType = (
  registry: Registry,
  file: DescFile,
  key: string,
  valueType: string,
): DescMessage => {
  const name = valueType.includes('.')
    ? valueType
    : `${file.proto.package}.${valueType}`;
  const message = registry.getMessage(name);
  if (message === undefined || message.parent !== undefined) {
    throw new Error(
      `${file.name}: annotation ${key}: value_type ${name} is not a top-level message of the compilation unit; import its proto`,
    );
  }
  return message;
};

// The annotations `file` declares, by name.
export const annotationsOf = (
  file: DescFile,
  registry: Registry,
): AnnotationEntry[] => {
  const entries = new Map<string, AnnotationEntry>();
  for (const { key, valueType } of getOption(file, annotation)) {
    const name = constantName(key);
    const declared = entries.get(name);
    if (declared !== undefined) {
      throw new Error(
        `${file.name}: annotations ${declared.key} and ${key} are both ${name}`,
      );
    }
    entries.set(name, {
      name,
      key,
      valueType:
        valueType === ''
          ? undefined
          : resolveValueType(registry, file, key, valueType),
    });
  }
  return [...entries.values()].sort((a, b) => a.name.localeCompare(b.name));
};

// `{Prefix}Annotations`: an Annotation handle per string annotation, a
// TypedAnnotation per typed one.
export const printAnnotations = (
  f: GeneratedFile,
  prefix: string,
  entries: readonly AnnotationEntry[],
) => {
  f.print`${f.export('const', `${prefix}Annotations`)} = {`;
  for (const { name, key, valueType } of entries) {
    if (valueType === undefined) {
      const Annotation = f.import('Annotation', '@malonaz/aip/annotation');
      f.print`  ${name}: new ${Annotation}(${f.string(key)}),`;
      continue;
    }
    const TypedAnnotation = f.import(
      'TypedAnnotation',
      '@malonaz/aip/annotation',
    );
    f.print`  ${name}: new ${TypedAnnotation}<${f.importShape(valueType)}>(${f.string(key)}, ${f.importSchema(valueType)}),`;
  }
  f.print`} as const;`;
};
