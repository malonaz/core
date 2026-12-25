import type { DescEnum } from '@bufbuild/protobuf';

// Enum display/serialization helpers built on protobuf-es enum descriptors.
// Always pass the generated `<Enum>Schema` — never hand-maintained string
// maps or prefix-stripping regexes — so labels can't drift from the proto.

// Full proto token, e.g. "CONTACT_CLASSIFICATION_SPAM". This is the wire
// name: use it in AIP-160 filter strings and anywhere the backend parses
// enum tokens. '' for unknown numbers.
export const enumName = (schema: DescEnum, value: number): string =>
  schema.value[value]?.name ?? '';

// Token with the shared enum-name prefix stripped, e.g. "SPAM". protobuf-es
// derives `localName` from the shared prefix of all values, so it stays
// correct if the enum is renamed. '' for unknown numbers.
export const enumLocalName = (schema: DescEnum, value: number): string =>
  schema.value[value]?.localName ?? '';

// "Pending approval" — sentence-case display default. UNSPECIFIED renders
// as '' because it means "no value" across our protos.
export const formatEnumSentence = (schema: DescEnum, value: number): string => {
  const local = enumLocalName(schema, value);
  if (!local || local === 'UNSPECIFIED') return '';
  const words = local.toLowerCase().replace(/_/g, ' ');
  return words.charAt(0).toUpperCase() + words.slice(1);
};

// "Pending Approval" — for title-styled UI (badges, headers).
export const formatEnumTitle = (schema: DescEnum, value: number): string =>
  formatEnumSentence(schema, value).replace(/\b\w/g, (c) => c.toUpperCase());
