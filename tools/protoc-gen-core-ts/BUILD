subinclude(
    "//build_defs:ts",
    "//tools/node:build_defs",
)

genrule(
    name = "node_modules",
    srcs = [
        "package.json",
        "pnpm-lock.yaml",
    ],
    outs = ["node_modules"],
    building_description = "installing node modules",
    cmd = [
        NODE_PATH,
        "cd $PKG_DIR && pnpm install --frozen-lockfile && mv node_modules $TMP_DIR",
    ],
    output_is_complete = True,
    tools = NODE_TOOLS,
)

# The options the plugin reads.
ts_proto(
    name = "proto",
    deps = [
        "//malonaz/codegen/aip/v1",
        "//malonaz/codegen/model/v1",
        "//third_party/proto:google__api__annotations",
    ],
)

filegroup(
    name = "srcs",
    srcs = glob([
        "*.ts",
        "aip/*.ts",
        "store/*.ts",
    ]) + ["tsconfig.json"],
)

# Bundled once, so protoc starts one module on the pinned node beside it.
genrule(
    name = "protoc-gen-core-ts",
    srcs = {
        "launcher": ["protoc-gen-core-ts.sh"],
        "srcs": [
            ":node_modules",
            ":proto",
            ":srcs",
        ],
    },
    outs = ["protoc-gen-core-ts"],
    building_description = "bundling protoc-gen-core-ts",
    cmd = [
        NODE_PATH,
        "mkdir protoc-gen-core-ts",
        "cp $SRCS_LAUNCHER protoc-gen-core-ts/protoc-gen-core-ts",
        "cp $TOOLS_NODE/bin/node protoc-gen-core-ts/node",
        "cd $PKG_DIR && node_modules/.bin/esbuild main.ts --bundle --platform=node --format=cjs --log-level=warning --outfile=$TMP_DIR/protoc-gen-core-ts/main.cjs",
    ],
    tools = NODE_TOOLS,
    visibility = ["PUBLIC"],
)

gentest(
    name = "typecheck",
    data = [
        ":node_modules",
        ":proto",
        ":srcs",
    ],
    labels = ["typecheck"],
    no_test_output = True,
    test_cmd = [
        NODE_PATH,
        "cd $PKG_DIR && node_modules/.bin/tsgo --noEmit",
    ],
    test_tools = NODE_TOOLS,
)
