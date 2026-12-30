subinclude("//build_defs/codegen/protoc_gen_core:build_defs")

go_protoc_gen_core(
    name = "codegen",
    srcs = ["//malonaz/authentication/revocation/v1:proto"],
    additional_context = {
        GO_PROTOC_GEN_CORE_GO_IMPORT_PATHS: {
            "model": "//gengo/authentication/revocation/model",
        },
    },
    labels = ["copy_generated_code:go:gengo"],
    plugin = "postgres",
    deps = ["//malonaz/authentication/revocation/v1"],
)

filegroup(
    name = "handwritten",
    srcs = ["subject_count.go"],
    labels = [
        "codegen",
        "copy_generated_code:go:gengo",
    ],
)

go_library(
    name = "store",
    srcs = [
        "subject_count.go",
        ":codegen",
    ],
    import_path = "github.com/malonaz/core/gengo/authentication/revocation/store",
    visibility = ["PUBLIC"],
    deps = [
        "//go/authentication/revocation/model",
        "//go/postgres",
        "//third_party/go:github.com__jackc__pgx__v5",
    ],
)
