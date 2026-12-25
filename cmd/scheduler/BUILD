subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "scheduler",
    deps = [
        "//go/scheduler/scheduler_dispatcher:manifest",
        "//go/scheduler/scheduler_service:manifest",
        "//malonaz/scheduler/scheduler_service/v1",
    ],
)

go_binary(
    name = "scheduler",
    srcs = [
        "init.go",
        ":scheduler_main.go",
    ],
    deps = [
        "//go/authentication/v2",
        "//go/binary",
        "//go/certs",
        "//go/flags",
        "//go/grpc",
        "//go/health",
        "//go/lifecycle",
        "//go/logging",
        "//go/postgres",
        "//go/pprof",
        "//go/prometheus",
        "//go/scheduler/scheduler_dispatcher",
        "//go/scheduler/scheduler_service",
        "//go/scheduler/store",
        "//go/sentry",
        "//malonaz/authentication/v2",
        "//malonaz/scheduler/scheduler_service/v1",
        "//third_party/go:google.golang.org__grpc",
    ],
)

go_test(
    name = "test",
    srcs = ["authentication_test.go"],
    data = ["authentication/authentication.jsonnet"],
    external = True,
    deps = [
        "//go/authentication/v2",
        "//go/grpc",
        "//malonaz/authentication/v2",
        "//malonaz/scheduler/scheduler_service/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__credentials",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__grpc__status",
    ],
)
