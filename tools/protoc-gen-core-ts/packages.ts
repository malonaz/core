import type { DescFile } from '@bufbuild/protobuf';
import { snakeToPascal } from './names';

// A proto package among the files to generate.
export interface ProtoPackage {
  // The package's full name, e.g. `user.v1`.
  name: string;
  // The directory its files live in, e.g. `user/v1`.
  dir: string;
  files: DescFile[];
}

// The directory a file lives in.
export const dirOf = (file: DescFile): string =>
  file.name.slice(0, file.name.lastIndexOf('/'));

// The packages of `files`, in the order their first file comes.
export const packagesOf = (files: readonly DescFile[]): ProtoPackage[] => {
  const packages = new Map<string, ProtoPackage>();
  for (const file of files) {
    const name = file.proto.package;
    const dir = dirOf(file);
    const pkg = packages.get(name);
    if (pkg === undefined) {
      packages.set(name, { name, dir, files: [file] });
      continue;
    }
    if (pkg.dir !== dir) {
      throw new Error(`package ${name} spans ${pkg.dir} and ${dir}`);
    }
    pkg.files.push(file);
  }
  return [...packages.values()];
};

const VERSION = /^v\d+((alpha|beta)\d*)?$/;

// What a package's label and annotation sets are named after: its last
// segment that is not a version, e.g. `Kenji` for `app.kenji.v1`.
export const packagePrefix = (name: string): string => {
  const segments = name.split('.').filter((segment) => !VERSION.test(segment));
  const last = segments.at(-1);
  if (last === undefined) throw new Error(`package ${name} has no name`);
  return snakeToPascal(last);
};
