filegroup(
    name = "proto",
    srcs = [
        "assignment.proto",
        "comment.proto",
        "issue.proto",
        "link.proto",
        "space.proto",
        "transition.proto",
    ],
    visibility = ["PUBLIC"],
)

proto_library(
    name = "v1",
    srcs = [
        "assignment.proto",
        "comment.proto",
        "issue.proto",
        "link.proto",
        "space.proto",
        "transition.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/tracker/v1",
        GENERATE_GO_AIP: True,
        GENERATE_TS_AIP: True,
        GENERATE_GO_NATS_EVENT: True,
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/codegen/aip/v1",
        "//malonaz/codegen/model/v1",
        "//malonaz/codegen/nats/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:validate",
    ],
)
