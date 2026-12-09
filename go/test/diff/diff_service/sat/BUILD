go_test(
    name = "sat",
    srcs = [
        "check_test.go",
        "diff_test.go",
        "git_test.go",
        "revision_test.go",
        "sat_test.go",
    ],
    data = {
        "migrator": ["//cmd/postgres-migrator"],
        "postgres": ["//third_party/misc/postgres"],
        "sut": [
            "//cmd/diff-service",
            "//go/diff/migrations",
        ],
    },
    test_outputs = ["sat.log"],
    deps = [
        "//go/grpc/require",
        "//go/sat",
        "//go/uuid",
        "//malonaz/diff/diff_service/v1",
        "//malonaz/diff/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
