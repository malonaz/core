filegroup(
    name = "proto",
    srcs = [
        "check.proto",
        "comment.proto",
        "diff.proto",
        "review.proto",
        "revision.proto",
    ],
    visibility = ["PUBLIC"],
)

proto_library(
    name = "v1",
    srcs = [
        "check.proto",
        "comment.proto",
        "diff.proto",
        "review.proto",
        "revision.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/diff/v1",
        GENERATE_GO_AIP: True,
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
