subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    test_only = True,
    visibility = ["//cmd/..."],
    deps = ["//malonaz/scheduler/scheduler_service/v1"],
)

onyx_service_src(
    name = "service.tmpl.go",
    manifest = ":manifest",
    test_only = True,
)

go_library(
    name = "library_service",
    srcs = [
        "export.go",
        "import_books.go",
        "runtime.go",
        ":service.tmpl.go",
    ],
    test_only = True,
    visibility = ["PUBLIC"],
    deps = [
        "//go/aip",
        "//go/grpc/middleware",
        "//go/grpc/status",
        "//go/nats",
        "//go/test/library/library_service/rpc",
        "//go/test/library/store",
        "//go/uuid",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/test/library/library_service/v1",
        "//malonaz/test/library/v1",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)

go_test(
    name = "test",
    srcs = ["event_errors_test.go"],
    deps = [
        ":library_service",
        "//go/nats",
        "//go/nats/outbox",
        "//go/test/library/library_service/rpc",
        "//go/test/library/model",
        "//go/test/library/store",
        "//malonaz/test/library/library_service/v1",
        "//malonaz/test/library/v1",
        "//third_party/go:github.com__jackc__pgerrcode",
        "//third_party/go:github.com__jackc__pgx__v5__pgconn",
        "//third_party/go:github.com__nats-io__nats.go__jetstream",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__status",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
