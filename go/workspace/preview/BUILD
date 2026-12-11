go_library(
    name = "preview",
    srcs = ["preview.go"],
    visibility = ["PUBLIC"],
    deps = ["//malonaz/workspace/v1"],
)

go_test(
    name = "test",
    srcs = ["preview_test.go"],
    deps = [
        ":preview",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
