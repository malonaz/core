subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "diff-service",
    test_only = True,
    deps = [
        "//go/diff/diff_service:manifest",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/scheduler/scheduler_service/v1",
    ],
)

go_binary(
    name = "diff-service",
    srcs = [":diff-service_main.go"],
    test_only = True,
    visibility = ["//go/test/diff/..."],
    deps = [
        "//go/certs",
        "//go/diff/diff_service",
        "//go/diff/store",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/logging",
        "//go/postgres",
        "//go/pprof",
        "//go/prometheus",
        "//go/scheduler/longrunning",
        "//go/sentry",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/scheduler/scheduler_service/v1",
        "//third_party/proto:google__longrunning__operations",
    ],
)
