subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "revocation-service",
    test_only = True,
    deps = [
        "//go/authentication/revocation/revocation_service:manifest",
        "//malonaz/authentication/revocation/revocation_service/v1",
    ],
)

go_binary(
    name = "revocation-service",
    srcs = [":revocation-service_main.go"],
    test_only = True,
    visibility = ["//go/test/authentication/..."],
    deps = [
        "//go/authentication/revocation/revocation_service",
        "//go/authentication/revocation/store",
        "//go/authentication/v2",
        "//go/certs",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/logging",
        "//go/postgres",
        "//go/pprof",
        "//go/prometheus",
        "//go/sentry",
        "//malonaz/authentication/revocation/revocation_service/v1",
        "//malonaz/authentication/v2",
        "//third_party/go:google.golang.org__grpc",
    ],
)
