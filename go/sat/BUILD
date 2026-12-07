go_library(
    name = "sat",
    srcs = [
        "environment.go",
        "files.go",
        "sat.go",
    ],
    test_only = True,
    visibility = ["PUBLIC"],
    deps = [
        "//go/binary",
        "//go/logging",
        "//go/nats",
        "//go/nats/test_store",
        "//go/postgres",
        "//go/postgres/test_server",
        "//third_party/go:github.com__nats-io__nats-server__v2__server",
        "//third_party/go:github.com__nats-io__nats-server__v2__test",
    ],
)

go_test(
    name = "test",
    srcs = ["sat_test.go"],
    deps = [
        ":sat",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
