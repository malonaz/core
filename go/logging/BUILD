go_library(
    name = "logging",
    srcs = [
        "context_handler.go",
        "logging.go",
        "raw_handler.go",
        "redact.go",
    ],
    visibility = ["PUBLIC"],
    deps = ["//go/logging/pretty"],
)

go_test(
    name = "test",
    srcs = ["redact_test.go"],
    deps = [
        ":logging",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
