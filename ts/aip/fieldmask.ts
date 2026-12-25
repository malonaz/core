import type { DescMessage, MessageShape } from '@bufbuild/protobuf';
import { clone } from '@bufbuild/protobuf';
import { type ReflectMessage, reflect } from '@bufbuild/protobuf/reflect';

/**
 * Applies a field mask update: copies fields from `src` into a clone of `dest`
 * according to `paths`, matching Go pbfieldmask.Update semantics exactly.
 *
 * - Wildcard "*" replaces dest entirely with src.
 * - Dot-separated paths address nested fields (snake_case proto names).
 * - Map keys are addressed as "map_field.key" or "map_field.`quoted key`".
 * - If a path's field is absent in src, it is cleared in dest.
 * - Repeated fields and maps at leaf paths are copied by reference.
 *
 * Returns a new message — dest is not mutated.
 */
export function applyFieldMask<Desc extends DescMessage>(
  schema: Desc,
  dest: MessageShape<Desc>,
  src: MessageShape<Desc>,
  paths: readonly string[],
): MessageShape<Desc> {
  if (paths.length === 1 && paths[0] === '*') {
    return clone(schema, src);
  }

  const result = clone(schema, dest);
  const destRef = reflect(schema, result);
  const srcRef = reflect(schema, src);

  for (const path of paths) {
    const segments = splitPathSegments(path);
    updateField(destRef, srcRef, segments);
  }

  return result;
}

/**
 * Splits a dot-separated field mask path into segments, respecting
 * backtick-quoted segments for map keys containing dots or spaces.
 */
export function splitPathSegments(path: string): string[] {
  const segments: string[] = [];
  let i = 0;
  while (i < path.length) {
    if (path[i] === '`') {
      const end = path.indexOf('`', i + 1);
      if (end === -1) {
        segments.push(path.slice(i + 1));
        break;
      }
      segments.push(path.slice(i + 1, end));
      i = end + 1;
      if (i < path.length && path[i] === '.') i++;
    } else {
      const dot = path.indexOf('.', i);
      if (dot === -1) {
        segments.push(path.slice(i));
        break;
      }
      const segment = path.slice(i, dot);
      i = dot + 1;
      if (segment === '') continue;
      segments.push(segment);
    }
  }
  return segments;
}

function updateField(
  dest: ReflectMessage,
  src: ReflectMessage,
  segments: string[],
): void {
  if (segments.length === 0) return;

  const fieldName = segments[0];
  const field = dest.desc.fields.find((f) => f.name === fieldName);
  if (field === undefined) return;

  if (segments.length === 1) {
    if (!src.isSet(field)) {
      dest.clear(field);
    } else {
      dest.set(field, src.get(field));
    }
    return;
  }

  // Map field with key-level access.
  if (field.fieldKind === 'map') {
    const mapKey = segments[1];
    const srcMap = src.get(field);
    const destMap = dest.get(field);

    if (segments.length === 2) {
      if (srcMap.has(mapKey)) {
        destMap.set(mapKey, srcMap.get(mapKey));
      } else {
        destMap.delete(mapKey);
      }
      return;
    }

    // Deeper traversal into message-valued map entries.
    if (field.mapKind !== 'message') return;

    // Ensure dest entry exists; create via reflect() on the value's schema.
    if (!destMap.has(mapKey)) {
      destMap.set(mapKey, reflect(field.message));
    }
    const destEntry = destMap.get(mapKey) as ReflectMessage;

    let srcEntry: ReflectMessage;
    if (srcMap.has(mapKey)) {
      srcEntry = srcMap.get(mapKey) as ReflectMessage;
    } else {
      srcEntry = reflect(field.message);
    }

    updateField(destEntry, srcEntry, segments.slice(2));
    return;
  }

  if (field.fieldKind === 'list') return;

  if (field.fieldKind === 'message') {
    // Reading an unset message produces a detached empty value. Attach a new
    // destination message before descending so nested updates materialize all
    // missing parents, matching protoreflect.Mutable/NewField semantics.
    let destMsg: ReflectMessage;
    if (dest.isSet(field)) {
      destMsg = dest.get(field) as ReflectMessage;
    } else {
      destMsg = reflect(field.message);
      dest.set(field, destMsg);
    }

    let srcMsg: ReflectMessage;
    if (src.isSet(field)) {
      srcMsg = src.get(field) as ReflectMessage;
    } else {
      srcMsg = reflect(field.message);
    }

    updateField(destMsg, srcMsg, segments.slice(1));
    return;
  }
}
