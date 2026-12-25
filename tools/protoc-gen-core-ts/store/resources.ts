import {
  type DescField,
  type DescMessage,
  type DescMethod,
  type DescService,
  getOption,
  hasOption,
} from '@bufbuild/protobuf';
import { resource } from '@proto/google/api/resource_pb';
import { field_opts } from '@proto/malonaz/codegen/model/v1/model_pb';
import { snakeToPascal } from '../names';

// AIP-136 search, as the service declares it.
export interface Search {
  // The request declares show_deleted.
  showDeleted: boolean;
  // The response carries index-aligned SearchSnippet highlights.
  snippets: boolean;
}

// A resource a service serves, with every method of the service bound to it.
// The service is the source of truth: a method exists only if it declares it.
export interface ServedResource {
  message: DescMessage;
  service: DescService;
  singular: string;
  plural: string;
  // A pattern ends on a literal (`.../config`): never created nor deleted.
  singleton: boolean;
  // A pattern has anything before its own id: List takes a parent.
  parented: boolean;
  get: DescMethod | undefined;
  batchGet: DescMethod | undefined;
  list: DescMethod | undefined;
  create: DescMethod | undefined;
  update: DescMethod | undefined;
  // Returns the resource (a soft delete) or Empty (a hard one).
  delete: DescMethod | undefined;
  // AIP-235, beside a hard delete.
  batchDelete: DescMethod | undefined;
  search: Search | undefined;
  // Any other method returning the resource.
  custom: DescMethod[];
  // Batch<Verb><Plural> answering the resources under the plural field.
  batchCustom: DescMethod[];
  // Fields resolved by a query join (model field_opts.join): read-time data
  // the row's etag does not cover, so the store compares them itself.
  joins: DescField[];
}

const STANDARD_PREFIXES = [
  'Get',
  'List',
  'BatchGet',
  'Create',
  'Update',
  'Delete',
];
const BATCH_STANDARD_PREFIXES = [
  'BatchGet',
  'BatchCreate',
  'BatchUpdate',
  'BatchDelete',
];

const EMPTY = 'google.protobuf.Empty';

const isSingletonPattern = (pattern: string): boolean => {
  const last = pattern.split('/').at(-1) ?? '';
  return !(last.startsWith('{') && last.endsWith('}'));
};

// Counting `{}` variables gets singletons wrong: a singleton child like
// `organizations/{organization}/profile` has one variable but a parent.
const isParentedPattern = (pattern: string): boolean =>
  isSingletonPattern(pattern)
    ? pattern.split('/').length > 1
    : (pattern.match(/\{/g) ?? []).length > 1;

const answersPlural = (
  method: DescMethod,
  message: DescMessage,
  plural: string,
) =>
  method.output.fields.some(
    (field) =>
      field.name === plural &&
      field.fieldKind === 'list' &&
      field.message === message,
  );

// The resources a service serves: those it Gets or BatchGets.
const servedBy = (service: DescService): DescMessage[] => {
  const messages = new Set<DescMessage>();
  for (const method of service.methods) {
    if (
      method.name === `Get${method.output.name}` &&
      hasOption(method.output, resource)
    ) {
      messages.add(method.output);
    }
    if (!method.name.startsWith('BatchGet')) continue;
    for (const field of method.output.fields) {
      if (field.fieldKind !== 'list' || field.message === undefined) continue;
      if (!hasOption(field.message, resource)) continue;
      const { plural } = getOption(field.message, resource);
      if (
        field.name === plural &&
        method.name === `BatchGet${snakeToPascal(plural)}`
      ) {
        messages.add(field.message);
      }
    }
  }
  // A resource whose plural is its singular (the root singleton
  // `spendLimitDefaults`) has no store: its singular and plural names collide.
  return [...messages].filter((message) => {
    const { type, pattern, singular, plural } = getOption(message, resource);
    return type !== '' && pattern.length > 0 && singular !== plural;
  });
};

const bind = (message: DescMessage, service: DescService): ServedResource => {
  const descriptor = getOption(message, resource);
  const typeName = descriptor.type.slice(descriptor.type.indexOf('/') + 1);
  const plural = descriptor.plural;
  const pluralPascal = snakeToPascal(plural);
  const method = (name: string) => service.methods.find((m) => m.name === name);
  const pattern = descriptor.pattern[0] ?? '';
  const singleton = isSingletonPattern(pattern);

  const remove = method(`Delete${message.name}`);
  const removeReturns = remove?.output === message;
  const hardRemove = remove?.output.typeName === EMPTY;
  const batchRemove = method(`BatchDelete${pluralPascal}`);
  const search = method(`Search${pluralPascal}`);

  return {
    message,
    service,
    singular: descriptor.singular || typeName.toLowerCase(),
    plural,
    singleton,
    parented: descriptor.pattern.some(isParentedPattern),
    get: method(`Get${message.name}`),
    batchGet: method(`BatchGet${pluralPascal}`),
    list: method(`List${pluralPascal}`),
    create: singleton ? undefined : method(`Create${message.name}`),
    update: method(`Update${message.name}`),
    delete: !singleton && (removeReturns || hardRemove) ? remove : undefined,
    batchDelete:
      !singleton && hardRemove && batchRemove?.output.typeName === EMPTY
        ? batchRemove
        : undefined,
    search: search && {
      showDeleted: search.input.fields.some(
        (field) => field.name === 'show_deleted',
      ),
      snippets: search.output.fields.some((field) => field.name === 'snippets'),
    },
    custom: service.methods.filter(
      (m) =>
        m.output === message &&
        !STANDARD_PREFIXES.some((prefix) => m.name.startsWith(prefix)),
    ),
    batchCustom: service.methods.filter(
      (m) =>
        m.name.startsWith('Batch') &&
        !BATCH_STANDARD_PREFIXES.some((prefix) => m.name.startsWith(prefix)) &&
        answersPlural(m, message, plural),
    ),
    joins: message.fields.filter(
      (field) =>
        hasOption(field, field_opts) &&
        getOption(field, field_opts).join !== undefined,
    ),
  };
};

// Every resource `service` serves, bound to its methods.
export const servedResourcesOf = (service: DescService): ServedResource[] =>
  servedBy(service).map((message) => bind(message, service));
