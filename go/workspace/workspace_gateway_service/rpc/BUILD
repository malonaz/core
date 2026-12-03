subinclude("//build_defs/codegen/protoc_gen_core:build_defs")

go_protoc_gen_core(
    name = "codegen",
    srcs = ["//malonaz/workspace/workspace_gateway_service/v1:proto"],
    labels = ["copy_generated_code:go:gengo"],
    plugin = "rpc",
    deps = ["//malonaz/workspace/workspace_gateway_service/v1"],
)

go_library(
    name = "rpc",
    srcs = [":codegen"],
    import_path = "github.com/malonaz/core/gengo/workspace/workspace_gateway_service/rpc",
    visibility = ["PUBLIC"],
    deps = [
        "//go/scheduler/longrunning",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/workspace/workspace_gateway_service/v1",
        "//third_party/proto:google__longrunning__operations",
    ],
)
