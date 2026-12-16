go_library(
    name = "sat",
    srcs = [
        "environment.go",
        "log_filter.go",
        "log_writer.go",
        "main.go",
        "sat.go",
    ],
    test_only = True,
    visibility = ["PUBLIC"],
    deps = [
        "//go/binary",
        "//go/grpc",
        "//go/grpc/mock_server",
        "//go/logging",
        "//go/nats",
        "//go/nats/test_store",
        "//go/postgres",
        "//go/postgres/test_server",
        "//go/prometheus",
        "//third_party/go:github.com__nats-io__nats-server__v2__server",
        "//third_party/go:github.com__nats-io__nats-server__v2__test",
        "//third_party/go:google.golang.org__grpc",
    ],
)

go_test(
    name = "test",
    srcs = ["sat_test.go"],
    deps = [
        ":sat",
        "//go/grpc/mock_server",
        "//go/http/mock_server",
        "//go/nats",
        "//go/postgres",
        "//malonaz/nats/v1",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
