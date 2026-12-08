go_library(
    name = "certs",
    srcs = ["certs.go"],
    visibility = ["PUBLIC"],
    deps = [
        "//third_party/go:github.com__prometheus__client_golang__prometheus",
        "//third_party/go:github.com__prometheus__client_golang__prometheus__promauto",
    ],
)

go_test(
    name = "test",
    srcs = ["certs_test.go"],
    deps = [
        ":certs",
        "//third_party/go:github.com__prometheus__client_golang__prometheus",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
