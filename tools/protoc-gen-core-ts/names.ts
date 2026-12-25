// Case conversions shared by the generators, spelled as protobuf-es spells
// local names so generated identifiers line up with the stubs'.

export const snakeToCamel = (value: string): string =>
  value.replace(/_([a-z])/g, (_, letter: string) => letter.toUpperCase());

export const snakeToPascal = (value: string): string =>
  upperFirst(snakeToCamel(value));

// `ContactActivityEvent` → `contact_activity_event`, `AIService` → `ai_service`.
export const pascalToSnake = (value: string): string =>
  value
    .replace(/([A-Z]+)([A-Z][a-z])/g, '$1_$2')
    .replace(/([a-z\d])([A-Z])/g, '$1_$2')
    .toLowerCase();

export const upperFirst = (value: string): string =>
  value.charAt(0).toUpperCase() + value.slice(1);

export const lowerFirst = (value: string): string =>
  value.charAt(0).toLowerCase() + value.slice(1);

// A label or annotation key's name (after its prefix) as a constant:
// `contact-classification-pin` → `CONTACT_CLASSIFICATION_PIN`.
export const toUpperSnake = (value: string): string =>
  value
    .split(/[-.]/)
    .filter(Boolean)
    .map((part) => part.toUpperCase())
    .join('_');

// `CONTACT_CLASSIFICATION_PIN` → `ContactClassificationPin`.
export const upperSnakeToPascal = (value: string): string =>
  value
    .split('_')
    .filter(Boolean)
    .map((part) => part.charAt(0) + part.slice(1).toLowerCase())
    .join('');
