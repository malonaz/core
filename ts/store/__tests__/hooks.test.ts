import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { keyOfParams, type ParamsKey } from '../hooks';

// A collection with no parent, keyed as the generator keys roles: every field defaulted.
const keyOf: ParamsKey<{ filter?: string; pageSize?: number }> = (params) => [
  params?.filter ?? '',
  params?.pageSize ?? 100,
];

describe('keyOfParams', () => {
  it('keys a hook turned off apart from one on with default params', () => {
    // The role collection ({} once enabled) kept its first, disabled render's
    // undefined params, and never fetched.
    assert.equal(keyOfParams(undefined, keyOf), undefined);
    assert.deepEqual(keyOfParams({}, keyOf), ['', 100]);
  });
  it('keys params by their fields', () => {
    assert.deepEqual(keyOfParams({ filter: 'a', pageSize: 5 }, keyOf), [
      'a',
      5,
    ]);
  });
});
