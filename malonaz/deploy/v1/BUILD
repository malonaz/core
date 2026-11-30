proto_library(
    name = "v1",
    srcs = ["config.proto"],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/deploy/v1",
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//third_party/proto:validate",
    ],
)
