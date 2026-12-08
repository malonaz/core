subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    visibility = ["PUBLIC"],
    deps = ["//malonaz/scheduler/scheduler_service/v1"],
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
        "diff.go",
        "git_cache.go",
        "git_land.go",
        "github_tester.go",
        "land.go",
        "patch.go",
        "post_merge.go",
        "revision.go",
        "runtime.go",
        "tester.go",
        ":service.tmpl.go",
    ],
    visibility = ["//..."],
    deps = [
        "//go/diff/diff_service/rpc",
        "//go/diff/model",
        "//go/diff/store",
        "//go/grpc/status",
        "//go/scheduler",
        "//go/scheduler/longrunning",
        "//go/uuid",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/diff/v1",
        "//malonaz/scheduler/scheduler_service/v1",
        "//third_party/go:buf.build__go__protovalidate",
        "//third_party/go:go.einride.tech__aip__resourcename",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
        "//third_party/proto:google__longrunning__operations",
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
    name = "land_test",
    srcs = ["land_test.go"],
    deps = [
        ":diff_service",
        "//go/diff/diff_service/rpc",
        "//go/diff/model",
        "//go/diff/store",
        "//go/grpc/status",
        "//go/scheduler",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/diff/v1",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/scheduler/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
