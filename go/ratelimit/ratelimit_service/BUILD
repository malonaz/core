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
        "permit.go",
        "runtime.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/grpc/status",
        "//go/postgres",
        "//go/routine",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//third_party/go:github.com__jackc__pgx__v5",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)
