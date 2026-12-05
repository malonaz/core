subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "tracker-service",
    test_only = True,
    deps = [
        "//go/tracker/tracker_service:manifest",
        "//malonaz/tracker/tracker_service/v1",
    ],
)

go_binary(
    name = "tracker-service",
    srcs = [":tracker-service_main.go"],
    test_only = True,
    visibility = ["//go/test/tracker/..."],
    deps = [
        "//go/certs",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/logging",
        "//go/nats",
        "//go/postgres",
        "//go/pprof",
        "//go/prometheus",
        "//go/sentry",
        "//go/tracker/store",
        "//go/tracker/tracker_service",
        "//malonaz/tracker/tracker_service/v1",
    ],
)
