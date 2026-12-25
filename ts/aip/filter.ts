// Escapes a string literal for embedding inside an AIP-160 filter
// expression — unescaped quotes/backslashes would terminate the literal
// early and corrupt the filter's structure.
export function escapeFilterValue(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/"/g, '\\"');
}
