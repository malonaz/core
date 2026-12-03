go_test(
    name = "sat",
    srcs = [
        "permit_test.go",
        "sat_test.go",
    ],
    data = [
        "//cmd/postgres-migrator",
        "//cmd/rate-limit-service",
        "//go/ratelimit/migrations",
    ],
    test_outputs = ["sat.log"],
    deps = [
        "//go/grpc",
        "//go/grpc/require",
        "//go/prometheus",
        "//go/sat",
        "//go/uuid",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)
