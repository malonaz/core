go_test(
    name = "sat",
    srcs = [
        "interceptor_test.go",
        "permit_test.go",
        "sat_test.go",
    ],
    data = {
        "sut": [
            "authentication.jsonnet",
            "ratelimit.jsonnet",
            "//cmd/rate-limit-service",
        ],
    },
    labels = ["sat"],
    test_outputs = ["sat.log"],
    deps = [
        "//go/grpc/require",
        "//go/grpc/status",
        "//go/ratelimit",
        "//go/sat",
        "//go/uuid",
        "//malonaz/ratelimit/ratelimit_service/v1",
        "//malonaz/ratelimit/v1",
        "//malonaz/test/mock/v1",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__genproto__googleapis__rpc__errdetails",
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)
