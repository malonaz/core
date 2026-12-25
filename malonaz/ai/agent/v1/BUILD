filegroup(
    name = "proto",
    srcs = [
        "agent.proto",
        "agent_limits.proto",
        "annotations.proto",
        "approval_policy.proto",
        "definition.proto",
        "labels.proto",
        "model_routing.proto",
        "spend_limit.proto",
        "tool.proto",
    ],
    visibility = ["PUBLIC"],
)

proto_library(
    name = "v1",
    srcs = [
        "agent.proto",
        "agent_limits.proto",
        "annotations.proto",
        "approval_policy.proto",
        "definition.proto",
        "labels.proto",
        "model_routing.proto",
        "spend_limit.proto",
        "tool.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/ai/agent/v1",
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
        "//third_party/proto:google__type__decimal",
        "//third_party/proto:validate",
    ],
)
