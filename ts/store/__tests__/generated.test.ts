import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { createRouterTransport } from '@connectrpc/connect';
import { setDefaultTransport } from '@malonaz/grpc/defaultTransport';
import { bookStore } from '@proto/malonaz/test/library/library_service/v1/library_service/book_store';
import { LibraryService } from '@proto/malonaz/test/library/library_service/v1/library_service_pb';

// What protoc-gen-core-ts's store plugin generates over the test library.
describe('a generated store', () => {
  it('calls its service through the default transport and caches the answer', async () => {
    const asked: string[] = [];
    setDefaultTransport(
      createRouterTransport(({ service }) =>
        service(LibraryService, {
          getBook: ({ name }) => {
            asked.push(name);
            return { name, title: 'Dune', etag: 'e1' };
          },
        }),
      ),
    );
    const name = 'organizations/o/shelves/s/books/b';
    const book = await bookStore.getBook(name);
    assert.equal(book.title, 'Dune');
    assert.equal(await bookStore.getBook(name), book);
    assert.deepEqual(asked, [name]);
  });
});
