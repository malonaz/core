import type { MessageInitShape } from '@bufbuild/protobuf';
import type {
  DecimalSchema,
  Decimal as ProtoDecimal,
} from '@proto/google/type/decimal_pb';
import type { Money, MoneySchema } from '@proto/google/type/money_pb';
import Decimal from 'decimal.js';

// The wire boundary for google.type.Decimal. A wire decimal is converted the
// moment it is read and never inspected as a proto again: everything past this
// module works on Decimal, so comparisons and arithmetic are ordinary method
// calls rather than a parallel set of proto-shaped helpers.
//
// decimal.js defaults to ROUND_HALF_UP — ties away from zero — which is the
// server's rule, so rounding agrees on both sides without any global
// configuration.

// Reads a wire decimal. An absent message, an unset value, or digits that do
// not parse all read as zero, so rendering a malformed row never throws.
export const protoDecimalToDecimal = (protoDecimal?: ProtoDecimal): Decimal => {
  if (!protoDecimal?.value) return new Decimal(0);
  try {
    return new Decimal(protoDecimal.value);
  } catch {
    return new Decimal(0);
  }
};

// Reads an amount in integer cents (the card reader SDK's unit). This is where
// cents stop being cents — nothing downstream divides by 100.
export const centsToDecimal = (cents?: number): Decimal =>
  new Decimal(cents ?? 0).div(100);

// Writes an amount in integer cents for what speaks them (payout and card
// reader requests, analytics `*Cents` props), half a cent rounding away from
// zero as the server does.
export const decimalToCents = (value: Decimal): number =>
  value.times(100).toDecimalPlaces(0, Decimal.ROUND_HALF_UP).toNumber();

// Writes the value at its own precision — no rounding. Rounding to the cent is
// a display concern (formatMoney) and, for stored totals, the server's; doing
// it here would corrupt anything that is multiplied before it is charged. A
// unit price of 0.125 across 1000 units is 125, but rounded to 0.13 on the way
// out it becomes 130.
//
// Returns an init shape, not a Decimal message, so callers don't pull
// DecimalSchema in at runtime — pass it straight into create().
export const decimalToProtoDecimal = (
  value: Decimal,
): MessageInitShape<typeof DecimalSchema> => ({
  value: value.toString(),
});

// Reads a google.type.Money's amount (its currency is the caller's to keep):
// units and nanos both carry the sign, so -1.5 is -1 and -500,000,000.
export const moneyToDecimal = (money?: Money): Decimal =>
  new Decimal((money?.units ?? 0n).toString()).plus(
    new Decimal(money?.nanos ?? 0).div(1e9),
  );

// Writes an amount as google.type.Money, to the nano (half away from zero):
// units truncated toward zero, nanos the signed remainder, never a billion.
export const decimalToMoney = (
  value: Decimal,
  currencyCode: string,
): MessageInitShape<typeof MoneySchema> => {
  const amount = value.toDecimalPlaces(9);
  const units = amount.trunc();
  return {
    currencyCode,
    units: BigInt(units.toFixed(0)),
    nanos: amount.minus(units).times(1e9).toNumber(),
  };
};
