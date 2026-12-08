subinclude("//build_defs/codegen/protoc_gen_core:build_defs")

go_protoc_gen_core(
    name = "codegen",
    srcs = ["//malonaz/diff/diff_service/v1:proto"],
    additional_context = {
        GO_PROTOC_GEN_CORE_GO_IMPORT_PATHS: {
            "model": "//gengo/diff/model",
        },
    },
    labels = ["copy_generated_code:go:gengo"],
    plugin = "rpc",
    deps = ["//malonaz/diff/diff_service/v1"],
)

go_library(
    name = "rpc",
    srcs = [":codegen"],
    import_path = "github.com/malonaz/core/gengo/diff/diff_service/rpc",
    visibility = ["//go/diff/..."],
    deps = [
        "//go/aip",
        "//go/diff/model",
        "//go/grpc/status",
        "//go/scheduler/longrunning",
        "//go/uuid",
        "//malonaz/aip/v1",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/diff/v1",
        "//malonaz/scheduler/scheduler_service/v1",
        "//third_party/go:buf.build__go__protovalidate",
        "//third_party/go:go.einride.tech__aip__resourcename",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__emptypb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
        "//third_party/proto:google__longrunning__operations",
    ],
)
