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
        "issue.go",
        "references.go",
        "transition.go",
        ":service.tmpl.go",
    ],
    visibility = ["//..."],
    deps = [
        "//go/aip",
        "//go/grpc/status",
        "//go/nats",
        "//go/nats/outbox",
        "//go/tracker/model",
        "//go/tracker/store",
        "//go/tracker/tracker_service/rpc",
        "//malonaz/tracker/tracker_service/v1",
        "//malonaz/tracker/v1",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
