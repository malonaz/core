import { createRegistry } from '@bufbuild/protobuf';
import type { Schema } from '@bufbuild/protoplugin';
import { packagePrefix, packagesOf } from '../packages';
import { annotationsOf, printAnnotations } from './annotations';
import { labelsOf, printLabels } from './labels';
import {
  aipFileOf,
  printResourceNames,
  resourceTypesOf,
} from './resourceNames';

// Beside each file's stubs, `{file}_aip.ts`: the TS counterpart of the Go aip
// plugin's `{file}_aip.pb.go`, with the resource names, Labels and Annotations
// the file declares. A package's files are read together: a resource declared
// in several files is named in the first, and names reach across files.
export const generateAip = (schema: Schema): void => {
  const registry = createRegistry(...schema.allFiles);
  for (const pkg of packagesOf(schema.files)) {
    const resourceTypes = resourceTypesOf(pkg.files);
    const prefix = packagePrefix(pkg.name);
    for (const file of pkg.files) {
      const resources = resourceTypes.some((type) => type.file === file);
      const labels = labelsOf(file);
      const annotations = annotationsOf(file, registry);
      if (!resources && labels.length + annotations.length === 0) continue;
      const f = schema.generateFile(aipFileOf(file));
      f.preamble(file);
      if (resources) printResourceNames(f, file, resourceTypes);
      if (labels.length > 0) {
        printLabels(f, prefix, labels);
        f.print();
      }
      if (annotations.length > 0) {
        printAnnotations(f, prefix, annotations);
        f.print();
      }
    }
  }
};
