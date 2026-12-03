subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "workspace-gateway",
    deps = [
        "//go/workspace/workspace_gateway:manifest",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/workspace/workspace_manager_service/v1",
        "//malonaz/workspace/workspace_service/v1",
    ],
)

go_binary(
    name = "workspace-gateway",
    srcs = [":workspace-gateway_main.go"],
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
        "//go/workspace/workspace_gateway",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/workspace/workspace_manager_service/v1",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/proto:google__longrunning__operations",
    ],
)
