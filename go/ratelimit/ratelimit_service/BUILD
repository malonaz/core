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
        "memory.go",
        "permit.go",
        "runtime.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/routine",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)

go_test(
    name = "test",
    srcs = ["memory_test.go"],
    deps = [
        ":ratelimit_service",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//malonaz/ratelimit/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)
