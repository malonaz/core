subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    binary = "tsunade",
    deps = [
        "//go/ai/agent_service:manifest",
        "//go/ai/ai_service:manifest",
        "//go/authentication/v2/token_service:manifest",
        "//malonaz/ai/agent/agent_service/v1",
        "//malonaz/ai/ai_service/v1",
        "//malonaz/authentication/v2",
    ],
)

go_binary(
    name = "tsunade",
    srcs = [
        "init.go",
        ":tsunade_main.go",
    ],
    deps = [
        "//go/ai/agent/store",
        "//go/ai/agent_service",
        "//go/ai/ai_service",
        "//go/ai/store",
        "//go/authentication/v2",
        "//go/authentication/v2/token_service",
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
        "//go/sentry",
        "//malonaz/ai/agent/agent_service/v1",
        "//malonaz/ai/ai_service/v1",
        "//malonaz/authentication/v2",
        "//malonaz/scheduler/scheduler_service/v1",
        "//third_party/go:google.golang.org__grpc",
    ],
)

sh_binary(
    name = "local",
    main = "local.sh",
)

go_test(
    name = "test",
    srcs = ["authentication_test.go"],
    data = ["authentication/authentication.jsonnet"],
    external = True,
    deps = [
        "//go/authentication/v2",
        "//go/grpc",
        "//malonaz/ai/agent/agent_service/v1",
        "//malonaz/ai/ai_service/v1",
        "//malonaz/authentication/v2",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__credentials",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__grpc__reflection__grpc_reflection_v1",
        "//third_party/go:google.golang.org__grpc__status",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__reflect__protoreflect",
        "//third_party/go:google.golang.org__protobuf__reflect__protoregistry",
    ],
)
