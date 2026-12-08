go_library(
    name = "prometheus",
    srcs = ["opts.go"],
    visibility = ["PUBLIC"],
    deps = [
        "//go/certs",
        "//third_party/go:github.com__prometheus__client_golang__prometheus__promhttp",
    ],
)

go_test(
    name = "test",
    srcs = ["opts_test.go"],
    deps = [
        ":prometheus",
        "//go/certs",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
