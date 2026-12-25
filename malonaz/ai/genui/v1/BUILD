proto_library(
    name = "v1",
    srcs = [
        "annotations.proto",
        "component.proto",
        "content.proto",
        "input.proto",
        "options.proto",
        "resource.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/ai/genui/v1",
        GENERATE_GO_AIP: True,
        GENERATE_TS_AIP: True,
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/codegen/aip/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:validate",
    ],
)
