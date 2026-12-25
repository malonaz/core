filegroup(
    name = "proto",
    srcs = [
        "assignment.proto",
        "comment.proto",
        "issue.proto",
        "link.proto",
        "space.proto",
        "tracker_service.proto",
        "transition.proto",
    ],
    visibility = ["PUBLIC"],
)

grpc_library(
    name = "v1",
    srcs = [
        "assignment.proto",
        "comment.proto",
        "issue.proto",
        "link.proto",
        "space.proto",
        "tracker_service.proto",
        "transition.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/tracker/tracker_service/v1",
        GENERATE_TS_STORE: True,
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/aip/v1",
        "//malonaz/codegen/aip/v1",
        "//malonaz/codegen/nats/v1",
        "//malonaz/tracker/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:validate",
    ],
)
