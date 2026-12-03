grpc_library(
    name = "v1",
    srcs = ["ratelimit_service.proto"],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1",
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/ratelimit/v1",
        "//third_party/proto:validate",
    ],
)
