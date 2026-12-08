filegroup(
    name = "proto",
    srcs = [
        "check.proto",
        "diff.proto",
        "diff_service.proto",
        "revision.proto",
    ],
    visibility = ["PUBLIC"],
)

grpc_library(
    name = "v1",
    srcs = [
        "check.proto",
        "diff.proto",
        "diff_service.proto",
        "revision.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/diff/diff_service/v1",
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/aip/v1",
        "//malonaz/codegen/aip/v1",
        "//malonaz/codegen/nats/v1",
        "//malonaz/codegen/scheduler/v1",
        "//malonaz/diff/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:google__longrunning__operations",
        "//third_party/proto:validate",
    ],
)
