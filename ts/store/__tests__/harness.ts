// A hand-written stand-in for a generated store over Book, with a fake
// gateway whose calls resolve when the test says so.
import { create, type MessageInitShape } from '@bufbuild/protobuf';
import type { SearchSnippet } from '@proto/malonaz/aip/v1/aip_pb';
import { type Book, BookSchema } from '@proto/malonaz/test/library/v1/book_pb';
import type { Observable } from 'micro-observables';

import { ResourceCollection } from '../collection';
import { SnippetSearch } from '../search';
import {
  type DeleteOptions,
  ResourceStore,
  type UpdateOptions,
} from '../store';
import type { Page } from '../types';

export interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason: unknown) => void;
}

export function deferred<T>(): Deferred<T> {
  let resolve: (value: T) => void = () => {};
  let reject: (reason: unknown) => void = () => {};
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

// Lets every pending continuation run.
export const flush = () => new Promise<void>((resolve) => setTimeout(resolve));

export const book = (
  id: string,
  init: MessageInitShape<typeof BookSchema> = {},
): Book =>
  create(BookSchema, {
    name: `organizations/1/books/${id}`,
    etag: 'e1',
    ...init,
  });

export interface Params {
  parent: string;
  filter?: string;
  orderBy?: string;
  pageSize?: number;
}

export interface SearchParams {
  parent: string;
  query: string;
  includeSnippets?: boolean;
}

type BooksPage = Page<'books', Book>;
type SearchPage = BooksPage & { snippets?: SearchSnippet[] };

// Every call the fake gateway received, answered through its deferred.
export class FakeGateway {
  readonly gets: { name: string; reply: Deferred<Book> }[] = [];
  readonly batchGets: {
    names: string[];
    reply: Deferred<{ books: Book[] }>;
  }[] = [];
  readonly lists: {
    request: Required<Params> & { pageToken: string };
    reply: Deferred<BooksPage>;
  }[] = [];
  readonly searches: {
    request: Required<SearchParams> & { pageToken: string };
    reply: Deferred<SearchPage>;
  }[] = [];
  readonly mutations: { request: unknown; reply: Deferred<Book> }[] = [];
  readonly batchMutations: {
    request: unknown;
    reply: Deferred<{ books: Book[] }>;
  }[] = [];

  get(name: string): Promise<Book> {
    const reply = deferred<Book>();
    this.gets.push({ name, reply });
    return reply.promise;
  }

  batchGet(names: string[]): Promise<{ books: Book[] }> {
    const reply = deferred<{ books: Book[] }>();
    this.batchGets.push({ names, reply });
    return reply.promise;
  }

  list(request: Required<Params> & { pageToken: string }) {
    const reply = deferred<BooksPage>();
    this.lists.push({ request, reply });
    return reply.promise;
  }

  search(request: Required<SearchParams> & { pageToken: string }) {
    const reply = deferred<SearchPage>();
    this.searches.push({ request, reply });
    return reply.promise;
  }

  mutate(request: unknown): Promise<Book> {
    const reply = deferred<Book>();
    this.mutations.push({ request, reply });
    return reply.promise;
  }

  batchMutate(request: unknown): Promise<{ books: Book[] }> {
    const reply = deferred<{ books: Book[] }>();
    this.batchMutations.push({ request, reply });
    return reply.promise;
  }
}

export class BookCollection extends ResourceCollection<
  Book,
  Required<Params>,
  'books'
> {
  get books(): Observable<readonly Book[]> {
    return this.resources;
  }
}

export class BookSearch extends SnippetSearch<
  Book,
  Required<SearchParams>,
  'books'
> {}

interface CreateRequest {
  requestId?: string;
  book?: MessageInitShape<typeof BookSchema>;
}

interface UpdateRequest {
  book?: MessageInitShape<typeof BookSchema>;
  updateMask?: { paths: string[] };
}

export class BookStore extends ResourceStore<
  Book,
  Params,
  'books',
  BookCollection
> {
  constructor(private readonly gateway: FakeGateway) {
    super({
      schema: BookSchema,
      singular: 'Book',
      plural: 'Books',
      field: 'books',
      get: (name) => gateway.get(name),
      batchGet: (names) => gateway.batchGet(names),
      list: (request) => gateway.list(request),
      normalize: (params) => ({
        parent: params.parent,
        filter: params.filter ?? '',
        orderBy: params.orderBy ?? 'create_time asc',
        pageSize: params.pageSize ?? 100,
      }),
      // Stands in for a query-joined field.
      sameJoins: (a, b) => a.title === b.title,
      Collection: BookCollection,
    });
  }

  searchBooks(params: SearchParams): BookSearch {
    return new BookSearch(
      this.searchInit(
        (request) => this.gateway.search(request),
        {
          parent: params.parent,
          query: params.query,
          includeSnippets: params.includeSnippets ?? false,
        },
        undefined,
      ),
    );
  }

  createBook(request: CreateRequest): Promise<Book> {
    return this.createResource(request, () => this.gateway.mutate(request));
  }

  updateBook(request: UpdateRequest, options?: UpdateOptions): Promise<Book> {
    return this.updateResource(
      request.book,
      request.updateMask?.paths,
      options,
      () => this.gateway.mutate(request),
    );
  }

  deleteBook(
    request: { name: string },
    options?: DeleteOptions,
  ): Promise<Book> {
    return this.deleteResource(request.name, options, () =>
      this.gateway.mutate(request),
    );
  }

  purgeBook(request: { name: string }, options?: DeleteOptions): Promise<void> {
    return this.deleteByName(request.name, options, () =>
      this.gateway.mutate(request),
    );
  }

  purgeBooks(
    request: { names: string[] },
    options?: DeleteOptions,
  ): Promise<void> {
    return this.batchDeleteByNames(request.names, options, () =>
      this.gateway.batchMutate(request),
    );
  }

  syncBook(request: { name: string }): Promise<Book> {
    return this.commit(this.gateway.mutate(request));
  }

  syncBooks(request: { names: string[] }): Promise<readonly Book[]> {
    return this.commitMany(this.gateway.batchMutate(request));
  }
}

export const setup = () => {
  const gateway = new FakeGateway();
  return { gateway, store: new BookStore(gateway) };
};
