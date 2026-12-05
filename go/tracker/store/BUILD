subinclude("//build_defs/codegen/protoc_gen_core:build_defs")

go_protoc_gen_core(
    name = "codegen",
    srcs = ["//malonaz/tracker/v1:proto"],
    additional_context = {
        GO_PROTOC_GEN_CORE_GO_IMPORT_PATHS: {
            "model": "//gengo/tracker/model",
        },
    },
    labels = ["copy_generated_code:go:gengo"],
    plugin = "postgres",
    deps = ["//malonaz/tracker/v1"],
)

filegroup(
    name = "handwritten",
    srcs = ["issue_number.go"],
    labels = [
        "codegen",
        "copy_generated_code:go:gengo",
    ],
)

go_library(
    name = "store",
    srcs = [
        "issue_number.go",
        ":codegen",
    ],
    import_path = "github.com/malonaz/core/gengo/tracker/store",
    visibility = ["PUBLIC"],
    deps = [
        "//go/nats/outbox",
        "//go/postgres",
        "//go/tracker/model",
        "//third_party/go:github.com__jackc__pgx__v5",
    ],
)
