import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Code, ConnectError } from '@connectrpc/connect';
import { ViolationsSchema } from '@proto/buf/validate/validate_pb';
import { BookSchema } from '@proto/malonaz/test/library/v1/book_pb';
import { stateViolationBinding } from '../formViolations';

const binding = stateViolationBinding({
  schema: BookSchema,
  prefix: 'book',
  fields: ['title', 'author', 'isbn'] as const,
  messages: { isbn: 'Enter a valid ISBN' },
});

const refusal = (
  fieldNumber: number,
  fieldName: string,
  message: string,
  code = Code.InvalidArgument,
) =>
  new ConnectError('refused', code, undefined, [
    {
      desc: ViolationsSchema,
      value: {
        violations: [
          {
            field: {
              elements: [
                { fieldNumber: 1, fieldName: 'book' },
                { fieldNumber, fieldName },
              ],
            },
            message,
          },
        ],
      },
    },
  ]);

describe('stateViolationBinding', () => {
  it("words a field by its message, over the rule's", () => {
    assert.deepEqual(
      binding.fromError(
        refusal(6, 'isbn', 'value length must be at most 17 characters'),
      ),
      { isbn: 'Enter a valid ISBN' },
    );
  });

  it("keeps the rule's message for a field it doesn't word", () => {
    assert.deepEqual(
      binding.fromError(
        refusal(4, 'title', 'value length must be at least 1 characters'),
      ),
      { title: 'value length must be at least 1 characters' },
    );
  });

  it("keeps a service's refusal in its own words", () => {
    assert.deepEqual(
      binding.fromError(
        refusal(
          6,
          'isbn',
          'That ISBN already belongs to another book.',
          Code.FailedPrecondition,
        ),
      ),
      { isbn: 'That ISBN already belongs to another book.' },
    );
  });
});
