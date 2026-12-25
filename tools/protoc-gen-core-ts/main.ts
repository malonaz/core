import { createEcmaScriptPlugin, runNodeJs } from '@bufbuild/protoplugin';
import { generateAip } from './aip/aip';
import { generateStores } from './store/store';

// The TS twin of protoc-gen-core: each `plugin=` option runs one generator over
// the files to generate.
const generators = { aip: generateAip, store: generateStores };

type Plugin = keyof typeof generators;

const isPlugin = (value: string): value is Plugin =>
  Object.hasOwn(generators, value);

interface Options {
  plugins: Plugin[];
}

const parseOptions = (raw: { key: string; value: string }[]): Options => {
  const plugins = raw.map(({ key, value }) => {
    if (key !== 'plugin') throw new Error(`unknown option ${key}`);
    if (!isPlugin(value)) throw new Error(`unknown plugin ${value}`);
    return value;
  });
  if (plugins.length === 0) throw new Error('must specify plugin');
  return { plugins };
};

runNodeJs(
  createEcmaScriptPlugin<Options>({
    name: 'protoc-gen-core-ts',
    version: 'v1',
    parseOptions,
    generateTs: (schema) => {
      for (const plugin of schema.options.plugins) generators[plugin](schema);
    },
  }),
);
