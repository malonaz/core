subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    visibility = ["PUBLIC"],
)

onyx_service_src(
    name = "service.tmpl.go",
    labels = ["copy_generated_code::"],
    manifest = ":manifest",
)

go_library(
    name = "ratelimit_service",
    srcs = [
        "leader.go",
        "memory.go",
        "permit.go",
        "runtime.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/grpc/status",
        "//go/postgres",
        "//go/routine",
        "//go/uuid",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//third_party/go:github.com__jackc__pgx__v5",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
        "//third_party/go:k8s.io__apimachinery__pkg__apis__meta__v1",
        "//third_party/go:k8s.io__apimachinery__pkg__types",
        "//third_party/go:k8s.io__client-go__kubernetes",
        "//third_party/go:k8s.io__client-go__rest",
        "//third_party/go:k8s.io__client-go__tools__leaderelection",
        "//third_party/go:k8s.io__client-go__tools__leaderelection__resourcelock",
    ],
)

go_test(
    name = "test",
    srcs = ["memory_test.go"],
    deps = [
        ":ratelimit_service",
        "//go/grpc/status",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//malonaz/ratelimit/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)
