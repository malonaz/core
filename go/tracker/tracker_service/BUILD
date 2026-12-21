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
    name = "tracker_service",
    srcs = [
        "history.go",
        "issue.go",
        "references.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/aip",
        "//go/grpc/status",
        "//go/nats",
        "//go/tracker/model",
        "//go/tracker/store",
        "//go/tracker/tracker_service/rpc",
        "//go/uuid",
        "//malonaz/tracker/tracker_service/v1",
        "//malonaz/tracker/v1",
        "//third_party/go:go.einride.tech__aip__resourcename",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__emptypb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)

go_test(
    name = "test",
    srcs = ["history_test.go"],
    deps = [
        ":tracker_service",
        "//go/grpc/status",
        "//go/nats/outbox",
        "//go/tracker/model",
        "//malonaz/tracker/v1",
        "//third_party/go:github.com__jackc__pgerrcode",
        "//third_party/go:github.com__jackc__pgx__v5__pgconn",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
