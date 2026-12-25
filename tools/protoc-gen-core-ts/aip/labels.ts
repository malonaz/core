import { type DescFile, getOption } from '@bufbuild/protobuf';
import type { GeneratedFile, Printable } from '@bufbuild/protoplugin';
import { label } from '@proto/malonaz/codegen/aip/v1/label_pb';
import { toUpperSnake, upperSnakeToPascal } from '../names';
import { constantName } from './keys';

interface LabelEntry {
  name: string;
  key: string;
  values: string[];
}

// The labels `file` declares, by name. Dynamic keys have no handle: their
// keys are built from values only known at run time.
export const labelsOf = (file: DescFile): LabelEntry[] => {
  const entries = new Map<string, LabelEntry>();
  for (const { key, values } of getOption(file, label)) {
    if (key === '') continue;
    const name = constantName(key);
    const declared = entries.get(name);
    if (declared !== undefined) {
      throw new Error(
        `${file.name}: labels ${declared.key} and ${key} are both ${name}`,
      );
    }
    entries.set(name, { name, key, values });
  }
  return [...entries.values()].sort((a, b) => a.name.localeCompare(b.name));
};

// `{Prefix}Labels`, a Label handle per label, its value set narrowing it, and
// `{Prefix}LabelValues` holding each set.
export const printLabels = (
  f: GeneratedFile,
  prefix: string,
  entries: readonly LabelEntry[],
) => {
  const Label = f.import('Label', '@malonaz/aip/label');
  const valued = entries.filter(({ values }) => values.length > 0);
  const valueType = ({ name }: LabelEntry) =>
    `${prefix}LabelValue${upperSnakeToPascal(name)}`;

  // A named type per value set, so callers annotate with the label's values
  // rather than restate them.
  for (const entry of valued) {
    const union = entry.values.flatMap((value, i): Printable[] =>
      i === 0 ? [f.string(value)] : [' | ', f.string(value)],
    );
    f.print`${f.export('type', valueType(entry))} = ${union};`;
  }
  if (valued.length > 0) f.print();

  f.print`${f.export('const', `${prefix}Labels`)} = {`;
  for (const entry of entries) {
    const narrowed = entry.values.length > 0 ? `<${valueType(entry)}>` : '';
    f.print`  ${entry.name}: new ${Label}${narrowed}(${f.string(entry.key)}),`;
  }
  f.print`} as const;`;

  if (valued.length === 0) return;
  f.print();
  f.print`${f.export('const', `${prefix}LabelValues`)} = {`;
  for (const { name, values } of valued) {
    f.print`  ${name}: {`;
    for (const value of values) {
      f.print`    ${toUpperSnake(value)}: ${f.string(value)},`;
    }
    f.print`  },`;
  }
  f.print`} as const;`;
};
