subinclude("//build_defs/codegen/protoc_gen_core:build_defs")

go_protoc_gen_core(
    name = "codegen",
    srcs = ["//malonaz/workspace/workspace_service/v1:proto"],
    labels = ["copy_generated_code:go:gengo"],
    plugin = "rpc",
    deps = ["//malonaz/workspace/workspace_service/v1"],
)

go_library(
    name = "rpc",
    srcs = [":codegen"],
    import_path = "github.com/malonaz/core/gengo/workspace/workspace_service/rpc",
    visibility = ["PUBLIC"],
    deps = [
        "//go/grpc/status",
        "//go/scheduler/longrunning",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/go:buf.build__go__protovalidate",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/proto:google__longrunning__operations",
    ],
)
