filegroup(
    name = "proto",
    srcs = [
        "command_service.proto",
        "secret_service.proto",
        "workspace_service.proto",
    ],
    visibility = ["PUBLIC"],
)

grpc_library(
    name = "v1",
    srcs = [
        "command_service.proto",
        "secret_service.proto",
        "workspace_service.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/workspace/workspace_service/v1",
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/ai/v1",
        "//malonaz/codegen/scheduler/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:google__longrunning__operations",
        "//third_party/proto:validate",
    ],
)
