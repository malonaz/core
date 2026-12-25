filegroup(
    name = "proto",
    srcs = [
        "file.proto",
        "filesystem.proto",
        "labels.proto",
        "operation.proto",
        "port.proto",
        "snapshot.proto",
        "terminal.proto",
        "workspace.proto",
    ],
    visibility = ["PUBLIC"],
)

proto_library(
    name = "v1",
    srcs = [
        "file.proto",
        "filesystem.proto",
        "labels.proto",
        "operation.proto",
        "port.proto",
        "snapshot.proto",
        "terminal.proto",
        "workspace.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/workspace/v1",
        GENERATE_GO_AIP: True,
        GENERATE_TS_AIP: True,
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/ai/v1",
        "//malonaz/codegen/aip/v1",
        "//malonaz/codegen/model/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:google__rpc__status",
        "//third_party/proto:validate",
    ],
)
