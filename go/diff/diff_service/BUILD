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
    name = "diff_service",
    srcs = [
        "check.go",
        "comment.go",
        "diff.go",
        "git_cache.go",
        "patch.go",
        "review.go",
        "revision.go",
        "runtime.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/diff/diff_service/rpc",
        "//go/diff/model",
        "//go/diff/store",
        "//go/grpc/status",
        "//go/uuid",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/diff/v1",
        "//third_party/go:buf.build__go__protovalidate",
        "//third_party/go:go.einride.tech__aip__resourcename",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)

go_test(
    name = "patch_test",
    srcs = [
        "git_cache_test.go",
        "patch_test.go",
    ],
    deps = [
        ":diff_service",
        "//malonaz/diff/v1",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)

go_test(
    name = "service_test",
    srcs = ["service_test.go"],
    data = {
        "data": ["//go/diff/migrations"],
        "postgres": ["//third_party/misc/postgres"],
    },
    deps = [
        ":diff_service",
        "//go/diff/model",
        "//go/diff/store",
        "//go/grpc/status",
        "//go/postgres",
        "//go/postgres/test_server",
        "//go/uuid",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/diff/v1",
        "//third_party/go:buf.build__go__protovalidate",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
