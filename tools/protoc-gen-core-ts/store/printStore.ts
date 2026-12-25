import type { DescField, DescMethod } from '@bufbuild/protobuf';
import type {
  GeneratedFile,
  ImportSymbol,
  Printable,
} from '@bufbuild/protoplugin';
import { lowerFirst, snakeToCamel, snakeToPascal } from '../names';
import type { ServedResource } from './resources';

const STORE = '@malonaz/store/store';

const hasField = (method: DescMethod | undefined, name: string): boolean =>
  method?.input.fields.some((field) => field.name === name) ?? false;

// What `delete<Singular>` resolves to: the resource, or nothing for a hard delete.
export const deleteResult = (
  r: ServedResource,
  resource: ImportSymbol,
): ImportSymbol | 'void' =>
  r.delete?.output === r.message ? resource : 'void';

// The List request's optional fields: a catalog-backed list may take neither
// filter nor order_by.
export const listFields = (r: ServedResource) => ({
  filter: hasField(r.list, 'filter'),
  orderBy: hasField(r.list, 'order_by'),
  showDeleted: hasField(r.list, 'show_deleted'),
});

// What the module is, after its imports (the preamble says it is generated).
export const printHeader = (
  f: GeneratedFile,
  r: ServedResource,
  what: string,
): void => {
  f.print`// ${r.message.typeName} through ${r.service.typeName}: ${what}; the semantics live there.`;
  f.print();
};

// The etag covers the stored row; query-joined fields are resolved at read
// time and can move without it. Messages compare through their schema;
// scalars and enums by identity.
const sameJoins = (f: GeneratedFile, joins: readonly DescField[]): Printable =>
  joins.map((join, i): Printable => {
    const and = i === 0 ? '' : ' && ';
    const name = join.localName;
    switch (join.fieldKind) {
      case 'message': {
        const sameMessage = f.import(
          'sameMessage',
          '@malonaz/store/revalidation',
        );
        return [
          and,
          sameMessage,
          '(',
          f.importSchema(join.message),
          `, a.${name}, b.${name})`,
        ];
      }
      case 'scalar':
      case 'enum':
        return `${and}a.${name} === b.${name}`;
      default:
        throw new Error(
          `${join.parent.typeName}.${join.name}: unsupported join field kind ${join.fieldKind}`,
        );
    }
  });

// A typed configuration of @malonaz/store's ResourceStore: what is per
// resource (the service's methods, params, joins, names) is printed here; the
// cache, collections and revalidation live in the runtime.
export const printStore = (f: GeneratedFile, r: ServedResource): void => {
  const Singular = snakeToPascal(r.singular);
  const Plural = snakeToPascal(r.plural);
  const plural = snakeToCamel(r.plural);
  const field = f.string(plural);
  const list = listFields(r);

  const Resource = f.importShape(r.message);
  const Observable = f.import('Observable', 'micro-observables', true);
  const ConnectError = f.import(
    'ConnectError',
    '@connectrpc/connect',
    r.get !== undefined,
  );

  printHeader(f, r, "a typed configuration of @malonaz/store's ResourceStore");

  f.print`${f.export('type', `${Singular}Interceptor`)} = ${f.import('Interceptor', '@malonaz/store/types', true)}<${Resource}>;`;
  f.print`${f.export('type', `${Singular}ReadOptions`)} = ${f.import('ReadOptions', STORE, true)}<${Resource}>;`;
  f.print`${f.export('type', `${Singular}CollectionOptions`)} = ${f.import('CollectionOptions', STORE, true)}<${Resource}>;`;
  if (r.update) {
    f.print`${f.export('type', `${Singular}UpdateOptions`)} = ${f.import('UpdateOptions', STORE, true)};`;
  }
  if (r.delete) {
    f.print`${f.export('type', `${Singular}DeleteOptions`)} = ${f.import('DeleteOptions', STORE, true)};`;
  }
  f.print();

  f.print`${f.export('interface', `${Singular}CollectionParams`)} {`;
  if (r.parented) f.print`  parent: string;`;
  if (list.filter) f.print`  filter?: string;`;
  if (list.orderBy) f.print`  orderBy?: string;`;
  f.print`  pageSize?: number;`;
  if (list.showDeleted) f.print`  showDeleted?: boolean;`;
  f.print`}`;
  f.print();

  if (r.search) {
    f.print`// AIP-136 relevance search: results are ranked server-side (no order_by).`;
    f.print`${f.export('interface', `${Singular}SearchParams`)} {`;
    if (r.parented) f.print`  parent: string;`;
    f.print`  // Needs a searchable term (hasSearchTerm): one without settles empty, no RPC.`;
    f.print`  query: string;`;
    f.print`  // AIP-160 filter, ANDed with the query.`;
    f.print`  filter?: string;`;
    f.print`  pageSize?: number;`;
    if (r.search.showDeleted) f.print`  showDeleted?: boolean;`;
    f.print`  // Compute highlighted snippets server-side (paid per request).`;
    f.print`  includeSnippets?: boolean;`;
    f.print`}`;
    f.print();
  }

  const createClient = f.import('createClient', '@connectrpc/connect');
  const defaultTransport = f.import(
    'defaultTransport',
    '@malonaz/grpc/defaultTransport',
  );
  f.print`const client = ${createClient}(${f.importSchema(r.service)}, ${defaultTransport});`;
  f.print();

  const ResourceCollection = f.import(
    'ResourceCollection',
    '@malonaz/store/collection',
  );
  f.print`${f.export('class', `${Singular}Collection`)} extends ${ResourceCollection}<${Resource}, Required<${Singular}CollectionParams>, ${field}> {`;
  f.print`  get ${plural}(): ${Observable}<readonly ${Resource}[]> {`;
  f.print`    return this.resources;`;
  f.print`  }`;
  f.print`}`;
  f.print();

  if (r.search) {
    const SearchBase = f.import(
      r.search.snippets ? 'SnippetSearch' : 'ResourceSearch',
      '@malonaz/store/search',
    );
    f.print`${f.export('class', `${Singular}Search`)} extends ${SearchBase}<${Resource}, Required<${Singular}SearchParams>, ${field}> {`;
    f.print`  get ${plural}(): ${Observable}<readonly ${Resource}[]> {`;
    f.print`    return this.resources;`;
    f.print`  }`;
    f.print`}`;
    f.print();
  }

  f.print`class ${Singular}Store extends ${f.import('ResourceStore', STORE)}<${Resource}, ${Singular}CollectionParams, ${field}, ${Singular}Collection> {`;
  f.print`  observe${Singular}(name: string | undefined): ${Observable}<${Resource} | undefined> {`;
  f.print`    return this.observe(name);`;
  f.print`  }`;
  f.print();
  f.print`  observe${Singular}Error(name: string | undefined): ${Observable}<${ConnectError} | undefined> {`;
  f.print`    return this.observeError(name);`;
  f.print`  }`;
  f.print();
  f.print`  observe${Plural}(names: readonly string[] | undefined): ${Observable}<ReadonlyMap<string, ${Resource}>> {`;
  f.print`    return this.observeMany(names);`;
  f.print`  }`;
  f.print();
  f.print`  observe${Plural}Error(names: readonly string[] | undefined): ${Observable}<${ConnectError} | undefined> {`;
  f.print`    return this.observeManyError(names);`;
  f.print`  }`;
  f.print();
  f.print`  get${Singular}(name: string, options?: ${Singular}ReadOptions): Promise<${Resource}> {`;
  f.print`    return this.get(name, options);`;
  f.print`  }`;
  f.print();
  f.print`  batchGet${Plural}(names: readonly string[], options?: ${Singular}ReadOptions): Promise<readonly ${Resource}[]> {`;
  f.print`    return this.batchGet(names, options);`;
  f.print`  }`;

  if (r.search) {
    const params = [
      ...(r.parented ? ['parent: params.parent'] : []),
      'query: params.query',
      'filter: params.filter ?? ""',
      'pageSize: params.pageSize ?? 100',
      ...(r.search.showDeleted
        ? ['showDeleted: params.showDeleted ?? false']
        : []),
      'includeSnippets: params.includeSnippets ?? false',
    ];
    f.print();
    f.print`  // Always a fresh instance: unlike collections, searches are never shared`;
    f.print`  // across callers — a cached search has no invalidation path and would pin`;
    f.print`  // stale results. The hook's useMemo keeps it alive for the query's lifetime.`;
    f.print`  search${Plural}(params: ${Singular}SearchParams, options?: ${Singular}CollectionOptions): ${Singular}Search {`;
    f.print`    return new ${Singular}Search(`;
    f.print`      this.searchInit(`;
    f.print`        (request) => client.search${Plural}(request),`;
    f.print`        { ${params.join(', ')} },`;
    f.print`        options,`;
    f.print`      ),`;
    f.print`    );`;
    f.print`  }`;
  }

  if (r.create) {
    const call = lowerFirst(r.create.name);
    f.print();
    f.print`  create${Singular}(request: Parameters<typeof client.${call}>[0]): Promise<${Resource}> {`;
    f.print`    return this.createResource(request, () => client.${call}(request));`;
    f.print`  }`;
  }

  if (r.update) {
    const call = lowerFirst(r.update.name);
    // AIP-134: the request carries the resource in a field named after it.
    const resource = lowerFirst(r.message.name);
    f.print();
    f.print`  update${Singular}(request: Parameters<typeof client.${call}>[0], options?: ${Singular}UpdateOptions): Promise<${Resource}> {`;
    f.print`    return this.updateResource(request.${resource}, request.updateMask?.paths, options, () => client.${call}(request));`;
    f.print`  }`;
  }

  if (r.delete) {
    const call = lowerFirst(r.delete.name);
    const helper =
      r.delete.output === r.message ? 'deleteResource' : 'deleteByName';
    f.print();
    f.print`  delete${Singular}(request: Parameters<typeof client.${call}>[0], options?: ${Singular}DeleteOptions): Promise<${deleteResult(r, Resource)}> {`;
    f.print`    return this.${helper}(request.name, options, () => client.${call}(request));`;
    f.print`  }`;
  }

  if (r.batchDelete) {
    const call = lowerFirst(r.batchDelete.name);
    f.print();
    f.print`  ${call}(request: Parameters<typeof client.${call}>[0], options?: ${Singular}DeleteOptions): Promise<void> {`;
    f.print`    return this.batchDeleteByNames(request.names ?? [], options, () => client.${call}(request));`;
    f.print`  }`;
  }

  for (const method of r.custom) {
    const call = lowerFirst(method.name);
    f.print();
    f.print`  ${call}(request: Parameters<typeof client.${call}>[0]): Promise<${Resource}> {`;
    f.print`    return this.commit(client.${call}(request));`;
    f.print`  }`;
  }

  for (const method of r.batchCustom) {
    const call = lowerFirst(method.name);
    f.print();
    f.print`  ${call}(request: Parameters<typeof client.${call}>[0]): Promise<readonly ${Resource}[]> {`;
    f.print`    return this.commitMany(client.${call}(request));`;
    f.print`  }`;
  }
  f.print`}`;
  f.print();

  const normalized = [
    ...(r.parented ? ['parent: params.parent'] : []),
    ...(list.filter ? ['filter: params.filter ?? ""'] : []),
    ...(list.orderBy ? ['orderBy: params.orderBy ?? ""'] : []),
    'pageSize: params.pageSize ?? 100',
    ...(list.showDeleted ? ['showDeleted: params.showDeleted ?? false'] : []),
  ];

  f.print`${f.export('const', `${snakeToCamel(r.singular)}Store`)} = new ${Singular}Store({`;
  f.print`  schema: ${f.importSchema(r.message)},`;
  f.print`  singular: ${f.string(Singular)},`;
  f.print`  plural: ${f.string(Plural)},`;
  f.print`  field: ${field},`;
  if (r.get) {
    f.print`  get: (name) => client.${lowerFirst(r.get.name)}({ name }),`;
  } else {
    // Without Get, a get is a BatchGet of one.
    const Code = f.import('Code', '@connectrpc/connect');
    f.print`  get: async (name) => {`;
    f.print`    const [item] = (await client.batchGet${Plural}({ names: [name] })).${plural};`;
    f.print`    if (!item) throw new ${ConnectError}(\`${Singular} not found: \${name}\`, ${Code}.NotFound);`;
    f.print`    return item;`;
    f.print`  },`;
  }
  if (r.batchGet) {
    f.print`  batchGet: (names) => client.${lowerFirst(r.batchGet.name)}({ names }),`;
  } else {
    // Without BatchGet, a batch is a Get per name.
    f.print`  batchGet: async (names) => ({ ${field}: await Promise.all(names.map((name) => client.get${r.message.name}({ name }))) }),`;
  }
  if (r.list) {
    f.print`  list: (request) => client.${lowerFirst(r.list.name)}(request),`;
  } else {
    f.print`  list: () => Promise.reject(new Error(${f.string(`${Plural} cannot be listed`)})),`;
  }
  f.print`  normalize: (params) => ({ ${normalized.join(', ')} }),`;
  if (r.joins.length > 0) {
    f.print`  sameJoins: (a, b) => ${sameJoins(f, r.joins)},`;
  }
  f.print`  Collection: ${Singular}Collection,`;
  f.print`});`;
};
