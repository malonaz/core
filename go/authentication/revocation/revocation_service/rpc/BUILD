subinclude("//build_defs/codegen/protoc_gen_core:build_defs")

go_protoc_gen_core(
    name = "codegen",
    srcs = ["//malonaz/authentication/revocation/revocation_service/v1:proto"],
    additional_context = {
        GO_PROTOC_GEN_CORE_GO_IMPORT_PATHS: {
            "model": "//gengo/authentication/revocation/model",
        },
    },
    labels = ["copy_generated_code:go:gengo"],
    plugin = "rpc",
    deps = ["//malonaz/authentication/revocation/revocation_service/v1"],
)

go_library(
    name = "rpc",
    srcs = [":codegen"],
    import_path = "github.com/malonaz/core/gengo/authentication/revocation/revocation_service/rpc",
    visibility = ["//go/authentication/revocation/..."],
    deps = [
        "//go/aip",
        "//go/authentication/revocation/model",
        "//go/grpc/status",
        "//go/pbutil",
        "//go/uuid",
        "//malonaz/authentication/revocation/revocation_service/v1",
        "//malonaz/authentication/revocation/v1",
        "//third_party/go:go.einride.tech__aip__resourcename",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
