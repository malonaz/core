subinclude(
    "//build_defs:ts",
    "//tools/node:build_defs",
)

# Core's TS as its consumers' sandboxed builds see it: under malonaz/, beside their sources, where
# their `@malonaz/*` alias points.
genrule(
    name = "ts",
    srcs = glob(
        [
            "*.ts",
            "aip/**/*.ts",
            "grpc/**/*.ts",
            "store/**/*.ts",
        ],
        exclude = ["**/__tests__/**"],
    ),
    cmd = "for f in $SRCS; do install -D \"$f\" \"_out/malonaz/${f#ts/}\"; done",
    output_dirs = ["_out"],
    visibility = ["PUBLIC"],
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

# The stubs core's TS and its tests import, with what protoc-gen-core-ts generates beside them for
# every library carrying a GENERATE_TS_* switch: checked against the runtime by :typecheck, the test
# library's run by :test.
ts_proto(
    name = "proto",
    test_only = True,
    deps = [
        "//malonaz/ai/agent/agent_service/v1",
        "//malonaz/ai/ai_service/v1",
        "//malonaz/ai/genui/v1",
        "//malonaz/aip/v1",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/test/library/library_service/v1",
        "//malonaz/tracker/tracker_service/v1",
        "//malonaz/workspace/v1",
        "//third_party/proto:google__longrunning__operations",
        "//third_party/proto:google__rpc__errdetails",
        "//third_party/proto:google__type__decimal",
        "//third_party/proto:google__type__money",
        "//third_party/proto:validate",
    ],
)

_CHECKED = glob([
    "*.ts",
    "__tests__/*.ts",
    "aip/**/*.ts",
    "grpc/**/*.ts",
    "store/**/*.ts",
]) + [
    "tsconfig.json",
    ":node_modules",
    ":proto",
]

# Every file, web and `.native` alike.
gentest(
    name = "typecheck",
    data = _CHECKED,
    labels = ["typecheck"],
    no_test_output = True,
    test_cmd = [
        NODE_PATH,
        "cd $PKG_DIR && node_modules/.bin/tsgo --noEmit",
    ],
    test_tools = NODE_TOOLS,
)

# node:test through tsx over every __tests__ directory.
gentest(
    name = "test",
    data = _CHECKED,
    no_test_output = True,
    test_cmd = [
        NODE_PATH,
        "cd $PKG_DIR && TZ=UTC node --import tsx --test $(find . -path ./node_modules -prune -o -path '*/__tests__/*.test.ts' -print)",
    ],
    test_tools = NODE_TOOLS,
)
