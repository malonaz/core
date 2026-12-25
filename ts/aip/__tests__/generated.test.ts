import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { create } from '@bufbuild/protobuf';
import {
  LibraryAnnotations,
  LibraryLabels,
  LibraryLabelValues,
  OrganizationResourceName,
} from '@proto/malonaz/test/library/v1/author_aip';
import { AuthorProfileSchema } from '@proto/malonaz/test/library/v1/author_profile_pb';
import { BookResourceName } from '@proto/malonaz/test/library/v1/book_aip';
import {
  OrganizationsShelvesNoteResourceName,
  parseNoteMultiPatternResourceName,
} from '@proto/malonaz/test/library/v1/note_aip';

// What protoc-gen-core-ts's aip plugin generates over the test library.
describe('generated resource names', () => {
  const name = 'organizations/o/shelves/s/books/b';

  it('parses and prints a name', () => {
    const book = BookResourceName.parse(name);
    assert.deepEqual(
      [book.organization, book.shelf, book.book],
      ['o', 's', 'b'],
    );
    assert.equal(book.toString(), name);
    assert.equal(BookResourceName.matches('organizations/o/books/b'), false);
    assert.equal(
      BookResourceName.pattern(),
      'organizations/:organization/shelves/:shelf/books/:book',
    );
  });

  it('walks to ancestors and children', () => {
    const organization = new OrganizationResourceName({ organization: 'o' });
    assert.equal(
      organization.caseResourceName('c').toString(),
      'organizations/o/cases/c',
    );
    assert.equal(
      BookResourceName.parse(name).organizationResourceName().toString(),
      'organizations/o',
    );
  });

  it('parses a multi-pattern name by the pattern it follows', () => {
    assert.ok(
      parseNoteMultiPatternResourceName(
        'organizations/o/shelves/s/notes/n',
      ) instanceof OrganizationsShelvesNoteResourceName,
    );
    assert.throws(() => parseNoteMultiPatternResourceName('shelves/s'));
  });
});

describe('generated labels and annotations', () => {
  it('reads and filters a label narrowed to its values', () => {
    const shelf = {
      labels: LibraryLabels.MY_STATUS.with(
        LibraryLabelValues.MY_STATUS.APPROVED,
      ),
    };
    assert.equal(LibraryLabels.MY_STATUS.equals(shelf, 'approved'), true);
    assert.equal(
      LibraryLabels.MY_STATUS.filterEqual('approved'),
      'labels."library.com/my-status" = "approved"',
    );
  });

  it('round-trips a typed annotation', () => {
    const author: { annotations?: Record<string, string> } = {};
    const profile = create(AuthorProfileSchema, {
      name: 'organizations/o/authors/a/profile',
    });
    LibraryAnnotations.PROFILE_SNAPSHOT.set(author, profile);
    assert.equal(
      LibraryAnnotations.PROFILE_SNAPSHOT.get(author)?.name,
      profile.name,
    );
    LibraryAnnotations.EXTERNAL_ID.set(author, 'x');
    assert.equal(LibraryAnnotations.EXTERNAL_ID.get(author), 'x');
  });
});
