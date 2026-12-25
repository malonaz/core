import type { Schema } from '@bufbuild/protoplugin';
import { pascalToSnake } from '../names';
import { dirOf } from '../packages';
import { printHooks } from './printHooks';
import { printStore } from './printStore';
import { servedResourcesOf } from './resources';

// Beside each service's stubs, per resource it serves (it Gets or BatchGets
// it), `{service}/{resource}_store.ts` (a typed configuration of
// @malonaz/store's ResourceStore) and `{resource}_hooks.ts` (its React hooks):
// one module each, so a page loads the stores it reads and no others.
export const generateStores = (schema: Schema): void => {
  for (const file of schema.files) {
    for (const service of file.services) {
      const modules = new Map<string, string>();
      for (const r of servedResourcesOf(service)) {
        const module = pascalToSnake(r.message.name);
        const other = modules.get(module);
        if (other !== undefined) {
          throw new Error(
            `${service.typeName} serves both ${other} and ${r.message.typeName}: one ${module} module`,
          );
        }
        modules.set(module, r.message.typeName);
        const base = `${dirOf(file)}/${pascalToSnake(service.name)}/${module}`;
        const store = schema.generateFile(`${base}_store.ts`);
        store.preamble(file);
        printStore(store, r);
        const hooks = schema.generateFile(`${base}_hooks.ts`);
        hooks.preamble(file);
        printHooks(hooks, r, `./${base}_store.js`);
      }
    }
  }
};
