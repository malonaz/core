filegroup(
    name = "proto",
    srcs = [
        "browser.proto",
        "fetch.proto",
        "port.proto",
        "terminal.proto",
        "workspace_gateway_service.proto",
    ],
    visibility = ["PUBLIC"],
)

grpc_library(
    name = "v1",
    srcs = [
        "browser.proto",
        "fetch.proto",
        "port.proto",
        "terminal.proto",
        "workspace_gateway_service.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1",
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/ai/v1",
        "//malonaz/codegen/aip/v1",
        "//malonaz/codegen/scheduler/v1",
        "//malonaz/workspace/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:google__longrunning__operations",
        "//third_party/proto:validate",
    ],
)
