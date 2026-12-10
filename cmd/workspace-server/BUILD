subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "workspace-server",
    deps = [
        "//go/workspace/workspace_service:manifest",
        "//malonaz/workspace/workspace_service/v1",
    ],
)

go_binary(
    name = "workspace-server",
    srcs = [":workspace-server_main.go"],
    visibility = ["PUBLIC"],
    deps = [
        "//go/certs",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/lifecycle",
        "//go/logging",
        "//go/pprof",
        "//go/prometheus",
        "//go/sentry",
        "//go/workspace/workspace_service",
        "//malonaz/workspace/workspace_service/v1",
    ],
)

# Serves a workspace's WorkspaceService locally, as a pod does: plaintext, no authentication, with reflection, and no
# health or metrics listeners to collide with other local servers.
sh_cmd(
    name = "local",
    srcs = [":workspace-server"],
    cmd = " ".join([
        "exec $(out_location :workspace-server)",
        "--logging.format=pretty",
        "--health.disable",
        "--prometheus.disable",
        "--workspace-service-grpc.disable-tls",
        "--workspace-service-grpc.enable-reflection",
        '"$@"',
    ]),
    expand_env_vars = False,
    visibility = ["PUBLIC"],
)
