import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { create } from '@bufbuild/protobuf';
import { MoneySchema } from '@proto/google/type/money_pb';
import Decimal from 'decimal.js';
import {
  centsToDecimal,
  decimalToCents,
  decimalToMoney,
  moneyToDecimal,
} from '../decimal';

describe('decimalToCents', () => {
  it('rounds half a cent away from zero', () => {
    assert.deepEqual(
      ['1500', '0.125', '-0.125', '1.005', '0.004', '-12.344'].map((value) =>
        decimalToCents(new Decimal(value)),
      ),
      [150_000, 13, -13, 101, 0, -1234],
    );
  });

  it('reads back what centsToDecimal wrote', () => {
    assert.deepEqual(
      [0, 1, -1, 199_999].map((cents) => decimalToCents(centsToDecimal(cents))),
      [0, 1, -1, 199_999],
    );
  });
});

describe('decimalToMoney', () => {
  it('carries the sign on units and nanos, to the nano', () => {
    assert.deepEqual(
      ['12.5', '-1.5', '-0.25', '0.9999999996', '-0.9999999996', '3'].map(
        (value) => {
          const { units, nanos } = decimalToMoney(new Decimal(value), 'USD');
          return [units, nanos];
        },
      ),
      [
        [12n, 500_000_000],
        [-1n, -500_000_000],
        [0n, -250_000_000],
        [1n, 0],
        [-1n, 0],
        [3n, 0],
      ],
    );
  });

  it('keeps the currency', () => {
    assert.deepEqual(decimalToMoney(new Decimal('7.01'), 'CAD'), {
      currencyCode: 'CAD',
      units: 7n,
      nanos: 10_000_000,
    });
  });
});

describe('moneyToDecimal', () => {
  it('reads back what decimalToMoney wrote, unset as zero', () => {
    assert.deepEqual(
      ['12.5', '-1.5', '-0.25', '0.123456789'].map((value) =>
        moneyToDecimal(
          create(MoneySchema, decimalToMoney(new Decimal(value), 'USD')),
        ).toString(),
      ),
      ['12.5', '-1.5', '-0.25', '0.123456789'],
    );
    assert.equal(moneyToDecimal(undefined).toString(), '0');
  });
});
