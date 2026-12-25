import { escapeFilterValue } from './filter';

export const LabelValueTrue = 'true';
export const LabelValueFalse = 'false';

export interface Labellable {
  labels?: Record<string, string>;
}

// Rich handle for a single label key, the counterpart of Go's generated
// `Labels` set. All label-string knowledge (quoting, escaping, AIP-160 filter
// clauses, field-mask paths) lives here; generated packages emit one instance
// per declared label. V narrows the allowed values for labels that declare a
// value set in their proto definition.
//
// Label writes are always surgical (one key per update): pair with(value)
// with updateMaskPath() in the update mask. Whole-map replacement is
// deliberately not expressible — it invites read-modify-write races between
// concurrent writers of different labels.
export class Label<V extends string = string> {
  constructor(readonly key: string) {}

  has(resource: Labellable | undefined): boolean {
    return resource?.labels != null && this.key in resource.labels;
  }

  get(resource: Labellable | undefined): string | undefined {
    return resource?.labels?.[this.key];
  }

  equals(resource: Labellable | undefined, value: V): boolean {
    return resource?.labels?.[this.key] === value;
  }

  isTrue(resource: Labellable | undefined): boolean {
    return resource?.labels?.[this.key] === LabelValueTrue;
  }

  // AIP-160 clause: labels."<key>" = "<value>". Defaults to 'true' since
  // boolean labels dominate filter usage.
  filterEqual(value: string = LabelValueTrue): string {
    return `labels."${this.key}" = "${escapeFilterValue(value)}"`;
  }

  // Negated counterpart. Note AIP-160 `!=` also matches resources that
  // don't carry the label at all — the usual "not archived" semantic.
  filterNotEqual(value: string = LabelValueTrue): string {
    return `labels."${this.key}" != "${escapeFilterValue(value)}"`;
  }

  // Single-entry labels record for a surgical update, paired with
  // updateMaskPath(). undefined yields {} — combined with updateMaskPath() the
  // server clears the key (AIP-134 map semantics: masked key absent from the
  // message = delete).
  with(value: V | undefined): Record<string, string> {
    return value === undefined ? {} : { [this.key]: value };
  }

  // Field-mask path targeting this single label: labels.`<key>`
  // (backtick-quoted — label keys contain '.' and '/', which would
  // otherwise split the path).
  updateMaskPath(): string {
    return `labels.\`${this.key}\``;
  }

  // Template-literal interpolation keeps working; plain-record indexing and
  // computed object keys need .key (TS requires a string there).
  toString(): string {
    return this.key;
  }
}
