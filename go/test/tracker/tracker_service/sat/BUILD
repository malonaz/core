go_test(
    name = "sat",
    srcs = [
        "comment_test.go",
        "issue_test.go",
        "project_test.go",
        "reference_test.go",
        "sat_test.go",
        "transition_test.go",
    ],
    data = {
        "app": [
            "//cmd/postgres-migrator",
            "//cmd/tracker-service",
            "//go/tracker/migrations",
        ],
        "postgres": ["//third_party/misc/postgres"],
    },
    test_outputs = ["sat.log"],
    deps = [
        "//go/aip",
        "//go/grpc",
        "//go/grpc/require",
        "//go/prometheus",
        "//go/sat",
        "//go/uuid",
        "//malonaz/tracker/tracker_service/v1",
        "//malonaz/tracker/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
    ],
)
