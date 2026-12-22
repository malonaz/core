subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    visibility = ["PUBLIC"],
)

onyx_service_src(
    name = "service.tmpl.go",
    labels = ["copy_generated_code::"],
    manifest = ":manifest",
)

go_library(
    name = "scheduler_service",
    srcs = [
        "job.go",
        "maintenance.go",
        "metrics.go",
        "queue.go",
        "runtime.go",
        "schedule.go",
        "stats.go",
        "tick.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/aip",
        "//go/grpc/status",
        "//go/pbutil/pbfieldmask",
        "//go/routine",
        "//go/scheduler",
        "//go/scheduler/cron",
        "//go/scheduler/histogram",
        "//go/scheduler/model",
        "//go/scheduler/scheduler_service/rpc",
        "//go/scheduler/store",
        "//go/scheduler/transition",
        "//go/uuid",
        "//malonaz/scheduler/policy/v1",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/scheduler/v1",
        "//third_party/go:buf.build__go__protovalidate",
        "//third_party/go:github.com__jackc__pgx__v5__pgconn",
        "//third_party/go:github.com__prometheus__client_golang__prometheus",
        "//third_party/go:github.com__prometheus__client_golang__prometheus__promauto",
        "//third_party/go:go.einride.tech__aip__resourcename",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
        "//third_party/go:google.golang.org__protobuf__types__known__emptypb",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
        "//third_party/proto:google__rpc__status",
        "//third_party/proto:google__type__interval",
    ],
)

go_test(
    name = "scheduler_service_test",
    srcs = [
        "metrics_test.go",
        "stats_test.go",
    ],
    deps = [
        ":scheduler_service",
        "//go/scheduler/histogram",
        "//go/scheduler/store",
        "//third_party/go:github.com__prometheus__client_golang__prometheus",
        "//third_party/go:github.com__stretchr__testify__require",
    ],
)
