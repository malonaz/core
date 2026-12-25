import { type DescFile, getOption, hasOption } from '@bufbuild/protobuf';
import {
  type GeneratedFile,
  type Printable,
  safeIdentifier,
} from '@bufbuild/protoplugin';
import {
  type ResourceDescriptor,
  resource,
  resource_definition,
} from '@proto/google/api/resource_pb';
import { uuid_namespace } from '@proto/malonaz/codegen/aip/v1/aip_pb';
import { lowerFirst, snakeToCamel, snakeToPascal } from '../names';

// A resource type of the package, with every pattern its declarations give it.
export interface ResourceType {
  // The type without its service, e.g. `Contact` of `user.onikisu.com/Contact`.
  name: string;
  type: string;
  uuidNamespace: string | undefined;
  patterns: string[];
  // The first file declaring it: its module holds the type's names.
  file: DescFile;
}

// The module holding a file's resource names, labels and annotations, beside
// its stubs.
export const aipFileOf = (file: DescFile): string => `${file.name}_aip.ts`;

interface Segment {
  collection: string;
  variable?: string;
}

// One pattern of a resource type: one class each.
interface Pattern {
  className: string;
  resourceType: ResourceType;
  segments: Segment[];
}

// The resource types a package's `files` declare, from their messages then
// their file-level definitions; a type declared in several places gathers
// every pattern.
export const resourceTypesOf = (files: readonly DescFile[]): ResourceType[] => {
  const types = new Map<string, ResourceType>();
  const add = (
    file: DescFile,
    descriptor: ResourceDescriptor,
    uuidNamespace?: string,
  ) => {
    if (descriptor.type === '' || descriptor.pattern.length === 0) return;
    let resourceType = types.get(descriptor.type);
    if (resourceType === undefined) {
      resourceType = {
        name: descriptor.type.slice(descriptor.type.indexOf('/') + 1),
        type: descriptor.type,
        uuidNamespace: undefined,
        patterns: [],
        file,
      };
      types.set(descriptor.type, resourceType);
    }
    resourceType.uuidNamespace ??= uuidNamespace;
    for (const pattern of descriptor.pattern) {
      if (!resourceType.patterns.includes(pattern)) {
        resourceType.patterns.push(pattern);
      }
    }
  };
  for (const file of files) {
    for (const message of file.messages) {
      if (!hasOption(message, resource)) continue;
      add(
        file,
        getOption(message, resource),
        getOption(message, uuid_namespace) || undefined,
      );
    }
    for (const definition of getOption(file, resource_definition)) {
      add(file, definition);
    }
  }
  return [...types.values()];
};

const parsePattern = (pattern: string): Segment[] => {
  const parts = pattern.split('/');
  const segments: Segment[] = [];
  for (let i = 0; i < parts.length; i++) {
    const collection = parts[i] ?? '';
    const next = parts[i + 1];
    if (next?.startsWith('{') && next.endsWith('}')) {
      segments.push({ collection, variable: next.slice(1, -1) });
      i++;
    } else {
      segments.push({ collection });
    }
  }
  return segments;
};

const fieldsOf = (segments: readonly Segment[]): string[] =>
  segments.flatMap(({ variable }) =>
    variable === undefined ? [] : [snakeToCamel(variable)],
  );

// The pattern spelled segment by segment, its variables rendered by `variable`.
const spell = (
  segments: readonly Segment[],
  variable: (collection: string, field: string) => string,
): string =>
  segments
    .map((segment) =>
      segment.variable === undefined
        ? segment.collection
        : variable(segment.collection, snakeToCamel(segment.variable)),
    )
    .join('/');

const isAncestor = (ancestor: Pattern, descendant: Pattern): boolean =>
  ancestor.segments.length < descendant.segments.length &&
  ancestor.segments.every(
    (segment, i) =>
      segment.collection === descendant.segments[i]?.collection &&
      segment.variable === descendant.segments[i]?.variable,
  );

const isChild = (parent: Pattern, child: Pattern): boolean =>
  isAncestor(parent, child) &&
  child.segments.length === parent.segments.length + 1;

// A single-pattern resource is `{Type}ResourceName`; a multi-pattern one gets a
// class per pattern prefixed with its ancestor collections, e.g.
// `OrganizationsUsersContactsLinkResourceName`.
const patternsOf = (resourceTypes: readonly ResourceType[]): Pattern[] => {
  const patterns: Pattern[] = [];
  const classNames = new Set<string>();
  for (const resourceType of resourceTypes) {
    const multiPattern = resourceType.patterns.length > 1;
    for (const value of resourceType.patterns) {
      const segments = parsePattern(value);
      const prefix = multiPattern
        ? segments
            .slice(0, -1)
            .map(({ collection }) => snakeToPascal(collection))
            .join('')
        : '';
      const className = `${prefix}${resourceType.name}ResourceName`;
      if (classNames.has(className)) {
        throw new Error(
          `${resourceType.type}: pattern ${value} generates ${className} again`,
        );
      }
      classNames.add(className);
      patterns.push({ className, resourceType, segments });
    }
  }
  return patterns;
};

// A parent pins the ancestry, so its accessor drops a multi-pattern child's
// prefix (`organization.documentResourceName(id)`), unless the parent has
// several patterns of that child, which only the prefix tells apart.
const childAccessor = (
  parent: Pattern,
  child: Pattern,
  patterns: readonly Pattern[],
): string => {
  const siblings = patterns.filter(
    (other) =>
      isChild(parent, other) && other.resourceType === child.resourceType,
  );
  return lowerFirst(
    siblings.length > 1
      ? child.className
      : `${child.resourceType.name}ResourceName`,
  );
};

// A pattern's class as `file` names it: its own, or imported from the module
// of the file declaring its type.
const classRef = (
  f: GeneratedFile,
  file: DescFile,
  pattern: Pattern,
): Printable =>
  pattern.resourceType.file === file
    ? pattern.className
    : f.import(
        pattern.className,
        `./${aipFileOf(pattern.resourceType.file).replace(/\.ts$/, '.js')}`,
      );

const printClass = (
  f: GeneratedFile,
  file: DescFile,
  pattern: Pattern,
  patterns: readonly Pattern[],
) => {
  const name = pattern.className;
  const fields = fieldsOf(pattern.segments);
  const nameType = spell(
    pattern.segments,
    (collection) => `${collection}/\${string}`,
  );
  const regex = spell(
    pattern.segments,
    (collection) => `${collection}/([^/]+)`,
  );
  const path = spell(
    pattern.segments,
    (collection, field) => `${collection}/\${this.${field}}`,
  );
  const route = spell(
    pattern.segments,
    (collection, field) => `${collection}/:${field}`,
  );

  f.print`${f.export('type', `${name}String`)} = \`${nameType}\`;`;
  f.print();
  f.print`${f.export('interface', `${name}Args`)} {`;
  for (const field of fields) f.print`  ${field}: string;`;
  f.print`}`;
  f.print();
  f.print`const ${name}_REGEX = new RegExp(${f.string(`^${regex}$`)});`;
  f.print();
  f.print`${f.export('class', name)} {`;
  for (const field of fields) f.print`  readonly ${field}: string;`;
  f.print();
  if (fields.length === 0) {
    f.print`  constructor(_args?: ${name}Args) {}`;
  } else {
    f.print`  constructor(args: ${name}Args) {`;
    for (const field of fields) f.print`    this.${field} = args.${field};`;
    f.print`  }`;
  }
  f.print();
  f.print`  static matches(name: string): boolean {`;
  f.print`    return ${name}_REGEX.test(name);`;
  f.print`  }`;
  f.print();
  f.print`  static parse(name: string): ${name} {`;
  f.print`    const match = ${name}_REGEX.exec(name);`;
  f.print`    if (!match) {`;
  f.print`      throw new Error(\`Invalid ${name}: \${name}\`);`;
  f.print`    }`;
  if (fields.length === 0) {
    f.print`    return new ${name}();`;
  } else {
    f.print`    return new ${name}({`;
    for (const [i, field] of fields.entries()) {
      f.print`      ${field}: match[${i + 1}]!,`;
    }
    f.print`    });`;
  }
  f.print`  }`;
  f.print();
  f.print`  toString(): ${name}String {`;
  f.print`    return \`${path}\`;`;
  f.print`  }`;
  f.print`  static pattern(): string {`;
  f.print`    return ${f.string(route)};`;
  f.print`  }`;

  for (const ancestor of patterns) {
    if (!isAncestor(ancestor, pattern)) continue;
    const Ancestor = classRef(f, file, ancestor);
    f.print();
    f.print`  ${lowerFirst(ancestor.className)}(): ${Ancestor} {`;
    f.print`    return new ${Ancestor}({`;
    for (const field of fieldsOf(ancestor.segments)) {
      f.print`      ${field}: this.${field},`;
    }
    f.print`    });`;
    f.print`  }`;
  }

  for (const child of patterns) {
    if (!isChild(pattern, child)) continue;
    const Child = classRef(f, file, child);
    // A variable may be a reserved word (`{case}`): its parameter is renamed.
    const own = fieldsOf(child.segments)
      .slice(fields.length)
      .map((field) => ({ field, param: safeIdentifier(field) }));
    const params = own.map(({ param }) => `${param}: string`).join(', ');
    f.print();
    f.print`  ${childAccessor(pattern, child, patterns)}(${params}): ${Child} {`;
    f.print`    return new ${Child}({`;
    for (const field of fields) f.print`      ${field}: this.${field},`;
    for (const { field, param } of own) {
      f.print`      ${field === param ? field : `${field}: ${param}`},`;
    }
    f.print`    });`;
    f.print`  }`;
  }
  f.print`}`;
};

// The union of a multi-pattern resource's classes and the parser picking the
// one a name follows, as Go's Parse{Type}Rn does.
const printMultiPatternParser = (
  f: GeneratedFile,
  resourceType: ResourceType,
  patterns: readonly Pattern[],
) => {
  const union = `${resourceType.name}MultiPatternResourceName`;
  f.print`${f.export('type', union)} =`;
  f.print`${patterns.map(({ className }) => `  | ${className}`).join('\n')};`;
  f.print();
  f.print`${f.export('function', `parse${union}`)}(name: string): ${union} {`;
  for (const { className } of patterns) {
    f.print`  if (${className}.matches(name)) {`;
    f.print`    return ${className}.parse(name);`;
    f.print`  }`;
  }
  f.print`  throw new Error(\`Invalid ${union}: \${name}\`);`;
  f.print`}`;
};

// The resource names of the types `file` declares first: uuid namespaces,
// resource types, a class per pattern with typed ancestor and child navigation
// across the package (a sibling's classes imported from its module),
// multi-pattern parsers.
export const printResourceNames = (
  f: GeneratedFile,
  file: DescFile,
  resourceTypes: readonly ResourceType[],
) => {
  const patterns = patternsOf(resourceTypes);
  const owned = resourceTypes.filter(
    (resourceType) => resourceType.file === file,
  );
  for (const { name, uuidNamespace } of owned) {
    if (uuidNamespace === undefined) continue;
    f.print`${f.export('const', `${name}UuidNamespace`)} = ${f.string(uuidNamespace)};`;
    f.print();
  }
  // So callers dispatch on a stored resource_type without restating it.
  for (const { name, type } of owned) {
    f.print`${f.export('const', `${name}ResourceType`)} = ${f.string(type)};`;
  }
  f.print();
  for (const pattern of patterns) {
    if (pattern.resourceType.file !== file) continue;
    printClass(f, file, pattern, patterns);
    f.print();
  }
  for (const resourceType of owned) {
    if (resourceType.patterns.length <= 1) continue;
    const own = patterns.filter(
      (pattern) => pattern.resourceType === resourceType,
    );
    printMultiPatternParser(f, resourceType, own);
    f.print();
  }
};
