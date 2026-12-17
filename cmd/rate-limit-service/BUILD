subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "rate-limit-service",
    test_only = True,
    deps = [
        "//go/ratelimit/ratelimit_service:manifest",
        "//go/test/ratelimit/mock_service:manifest",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//malonaz/test/mock/v1",
    ],
)

go_binary(
    name = "rate-limit-service",
    srcs = [":rate-limit-service_main.go"],
    test_only = True,
    visibility = ["//go/test/..."],
    deps = [
        "//go/authentication/v2",
        "//go/certs",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/lifecycle",
        "//go/logging",
        "//go/postgres",
        "//go/pprof",
        "//go/prometheus",
        "//go/ratelimit",
        "//go/ratelimit/ratelimit_service",
        "//go/sentry",
        "//go/test/ratelimit/mock_service",
        "//malonaz/authentication/v2",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//malonaz/test/mock/v1",
        "//third_party/go:google.golang.org__grpc",
    ],
)
