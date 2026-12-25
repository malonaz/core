filegroup(
    name = "proto",
    srcs = [
        "job.proto",
        "queue.proto",
        "schedule.proto",
        "scheduler_service.proto",
    ],
    visibility = ["PUBLIC"],
)

grpc_library(
    name = "v1",
    srcs = [
        "job.proto",
        "queue.proto",
        "schedule.proto",
        "scheduler_service.proto",
    ],
    additional_context = {
        GO_IMPORT_PATH: "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1",
        GENERATE_TS_STORE: True,
    },
    labels = ["copy_generated_code:malonaz:genproto"],
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/codegen/aip/v1",
        "//malonaz/scheduler/v1",
        "//third_party/proto:google__api__annotations",
        "//third_party/proto:google__type__interval",
        "//third_party/proto:validate",
    ],
)
