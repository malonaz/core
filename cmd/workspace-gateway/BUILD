subinclude(
    "//build_defs/codegen/onyx:build_defs",
    "//build_defs/proto:descriptor",
)

# Reflection serves this, not the Go registry, whose descriptors drop the comments agents read as tool descriptions.
proto_descriptor_set(
    name = "descriptor_set",
    srcs = ["//malonaz/workspace/workspace_gateway_service/v1"],
    # The agent service's tests read tool descriptions from it.
    visibility = ["//go/ai/agent_service/..."],
    deps = ["//malonaz/workspace/workspace_gateway_service/v1"],
)

onyx_manifest(
    name = "manifest",
    binary = "workspace-gateway",
    deps = [
        "//go/workspace/workspace_gateway_service:manifest",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/workspace/workspace_gateway_service/v1",
        "//malonaz/workspace/workspace_manager_service/v1",
    ],
)

go_binary(
    name = "workspace-gateway",
    srcs = [":workspace-gateway_main.go"],
    resources = [":descriptor_set"],
    visibility = ["PUBLIC"],
    deps = [
        "//go/certs",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/logging",
        "//go/pprof",
        "//go/prometheus",
        "//go/scheduler/longrunning",
        "//go/sentry",
        "//go/workspace/workspace_gateway_service",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/workspace/workspace_gateway_service/v1",
        "//malonaz/workspace/workspace_manager_service/v1",
        "//third_party/proto:google__longrunning__operations",
    ],
)
