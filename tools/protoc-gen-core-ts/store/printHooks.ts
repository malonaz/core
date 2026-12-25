import type { DescMethod } from '@bufbuild/protobuf';
import type {
  GeneratedFile,
  ImportSymbol,
  Printable,
} from '@bufbuild/protoplugin';
import { snakeToCamel, snakeToPascal, upperFirst } from '../names';
import { deleteResult, listFields, printHeader } from './printStore';
import type { ServedResource } from './resources';

const HOOKS = '@malonaz/store/hooks';

interface Mutation {
  verb: 'create' | 'update' | 'delete';
  method: DescMethod;
  result: Printable;
  // The store's optimistic options type, for update and delete.
  options?: ImportSymbol;
}

// Resource-named bindings of @malonaz/store/hooks over the resource's store,
// imported from `storeModule`.
export const printHooks = (
  f: GeneratedFile,
  r: ServedResource,
  storeModule: string,
): void => {
  const Singular = snakeToPascal(r.singular);
  const Plural = snakeToPascal(r.plural);
  const list = listFields(r);
  const Resource = f.importShape(r.message);
  const store = f.import(`${snakeToCamel(r.singular)}Store`, storeModule);
  const fromStore = (name: string) => f.import(name, storeModule, true);
  const hook = (name: string) => f.import(name, HOOKS);
  const hookType = (name: string) => f.import(name, HOOKS, true);
  const ParamsKey = hookType('ParamsKey');
  const CollectionParams = fromStore(`${Singular}CollectionParams`);
  const SearchParams = fromStore(`${Singular}SearchParams`);

  printHeader(f, r, 'resource-named bindings of @malonaz/store/hooks');

  f.print`${f.export('type', `${Singular}HookOptions`)} = ${hookType('HookOptions')}<${Resource}>;`;
  f.print`${f.export('type', `${Singular}Result`)} = ${hookType('ResourceResult')}<${Resource}>;`;
  f.print`${f.export('type', `${Plural}Result`)} = ${hookType('ResourcesResult')}<${Resource}>;`;
  f.print`${f.export('type', `${Singular}CollectionResult`)} = ${hookType('CollectionResult')}<${Resource}>;`;
  if (r.search) {
    const SearchResult = hookType(
      r.search.snippets ? 'SnippetSearchResult' : 'SearchResult',
    );
    f.print`${f.export('type', `Search${Plural}Result`)} = ${SearchResult}<${Resource}>;`;
  }
  f.print();

  // Collection identity: the params' fields with their defaults, so inline
  // literals keep one instance.
  const collectionKey = [
    ...(r.parented ? ['params?.parent'] : []),
    ...(list.filter ? ['params?.filter ?? ""'] : []),
    ...(list.orderBy ? ['params?.orderBy ?? ""'] : []),
    'params?.pageSize ?? 100',
    ...(list.showDeleted ? ['params?.showDeleted ?? false'] : []),
  ];
  f.print`const collectionKey: ${ParamsKey}<${CollectionParams}> = (params) => [${collectionKey.join(', ')}];`;
  if (r.search) {
    const searchKey = [
      ...(r.parented ? ['params?.parent'] : []),
      'params?.query',
      'params?.filter ?? ""',
      'params?.pageSize ?? 100',
      ...(r.search.showDeleted ? ['params?.showDeleted ?? false'] : []),
    ];
    f.print`const searchKey: ${ParamsKey}<${SearchParams}> = (params) => [${searchKey.join(', ')}];`;
    f.print`const search${Plural} = (params: ${SearchParams}) => ${store}.search${Plural}(params);`;
  }
  f.print();

  f.print`${f.export('function', `use${Singular}`)}(name: string | undefined, deps: readonly unknown[], options?: ${Singular}HookOptions): ${Singular}Result {`;
  f.print`  return ${hook('useResource')}(${store}, name, deps, options);`;
  f.print`}`;
  f.print();
  f.print`${f.export('function', `use${Singular}Field`)}<T>(name: string | undefined, selector: (resource: ${Resource}) => T, deps: readonly unknown[], options?: ${Singular}HookOptions): T | undefined {`;
  f.print`  return ${hook('useResourceField')}(${store}, name, selector, deps, options);`;
  f.print`}`;
  f.print();
  f.print`${f.export('function', `use${Plural}`)}(names: readonly string[] | undefined, deps: readonly unknown[], options?: ${Singular}HookOptions): ${Plural}Result {`;
  f.print`  return ${hook('useResources')}(${store}, names, deps, options);`;
  f.print`}`;
  f.print();
  f.print`${f.export('function', `use${Singular}Collection`)}(params: ${CollectionParams} | undefined, deps: readonly unknown[], options?: ${Singular}HookOptions): ${Singular}CollectionResult {`;
  f.print`  return ${hook('useResourceCollection')}(${store}, params, collectionKey, deps, options);`;
  f.print`}`;

  if (r.search) {
    const useSearch = hook(
      r.search.snippets ? 'useSnippetSearch' : 'useResourceSearch',
    );
    f.print();
    f.print`// AIP-136 relevance search. Undefined params, or a query with no searchable`;
    f.print`// term (InvalidArgument server-side), leave the hook inactive.`;
    f.print`${f.export('function', `useSearch${Plural}`)}(params: ${SearchParams} | undefined, deps: readonly unknown[], options?: ${Singular}HookOptions): Search${Plural}Result {`;
    f.print`  return ${useSearch}(search${Plural}, params, searchKey, deps, options);`;
    f.print`}`;
  }

  const mutations: Mutation[] = [];
  if (r.create) {
    mutations.push({ verb: 'create', method: r.create, result: Resource });
  }
  if (r.update) {
    mutations.push({
      verb: 'update',
      method: r.update,
      result: Resource,
      options: fromStore(`${Singular}UpdateOptions`),
    });
  }
  if (r.delete) {
    mutations.push({
      verb: 'delete',
      method: r.delete,
      result: deleteResult(r, Resource),
      options: fromStore(`${Singular}DeleteOptions`),
    });
  }
  if (mutations.length === 0) return;

  const MessageInitShape = f.import(
    'MessageInitShape',
    '@bufbuild/protobuf',
    true,
  );
  f.print();
  f.print`${f.export('type', `${Singular}MutationState`)}<R = ${Resource}> = ${hookType('MutationState')}<R>;`;
  for (const { verb, method, result, options } of mutations) {
    const call = `${verb}${Singular}`;
    const Call = upperFirst(call);
    const request: Printable = [
      MessageInitShape,
      '<typeof ',
      f.importSchema(method.input, true),
      '>',
    ];
    const params: Printable = options
      ? ['request: ', request, ', options?: ', options]
      : ['request: ', request];
    const state: Printable =
      result === Resource
        ? `${Singular}MutationState`
        : [`${Singular}MutationState<`, result, '>'];
    f.print();
    f.print`${f.export('type', `${Call}Result`)} = ${state} & {`;
    f.print`  ${call}: (${params}) => Promise<${result}>;`;
    f.print`  reset: () => void;`;
    f.print`};`;
    f.print();
    f.print`// Module-level wrapper keeps the callback identity stable across renders.`;
    f.print`const _${call} = (${params}) => ${store}.${call}(${options ? 'request, options' : 'request'});`;
    f.print();
    f.print`${f.export('function', `use${Call}`)}(): ${Call}Result {`;
    f.print`  const [state, run, reset] = ${hook('useMutation')}(_${call});`;
    f.print`  return { ...state, ${call}: run, reset };`;
    f.print`}`;
  }
};
