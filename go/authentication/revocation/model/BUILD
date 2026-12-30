subinclude("//build_defs/codegen/protoc_gen_core:build_defs")

go_protoc_gen_core(
    name = "codegen",
    srcs = ["//malonaz/authentication/revocation/v1:proto"],
    labels = ["copy_generated_code:go:gengo"],
    plugin = "model",
    deps = ["//malonaz/authentication/revocation/v1"],
)

go_library(
    name = "model",
    srcs = [":codegen"],
    import_path = "github.com/malonaz/core/gengo/authentication/revocation/model",
    visibility = ["PUBLIC"],
    deps = [
        "//go/pbutil",
        "//malonaz/authentication/revocation/v1",
        "//third_party/go:go.einride.tech__aip__resourcename",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
