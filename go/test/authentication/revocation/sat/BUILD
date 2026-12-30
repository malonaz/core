go_test(
    name = "sat",
    srcs = [
        "revocation_test.go",
        "sat_test.go",
    ],
    data = {
        "migrator": ["//cmd/postgres-migrator"],
        "postgres": ["//third_party/misc/postgres"],
        "sut": [
            "authentication.jsonnet",
            "//cmd/revocation-service",
            "//go/authentication/revocation/migrations",
        ],
    },
    labels = ["sat"],
    test_outputs = ["sat.log"],
    deps = [
        "//go/grpc/require",
        "//go/grpc/status",
        "//go/sat",
        "//go/uuid",
        "//malonaz/ai/agent/v1",
        "//malonaz/authentication/revocation/revocation_service/v1",
        "//malonaz/authentication/revocation/v1",
        "//third_party/go:github.com__lestrrat-go__jwx__v2__jwa",
        "//third_party/go:github.com__lestrrat-go__jwx__v2__jwt",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
        "//third_party/proto:google__type__interval",
    ],
)
