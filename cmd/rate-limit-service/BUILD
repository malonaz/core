subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "rate-limit-service",
    test_only = True,
    deps = [
        "//go/ratelimit/ratelimit_service:manifest",
        "//malonaz/ratelimit/ratelimit_service/v1",
    ],
)

go_binary(
    name = "rate-limit-service",
    srcs = [":rate-limit-service_main.go"],
    test_only = True,
    visibility = ["//go/test/..."],
    deps = [
        "//go/certs",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/logging",
        "//go/postgres",
        "//go/pprof",
        "//go/prometheus",
        "//go/ratelimit/ratelimit_service",
        "//go/sentry",
        "//malonaz/ratelimit/ratelimit_service/v1",
    ],
)
