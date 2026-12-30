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
    name = "revocation_service",
    srcs = [
        "revocation.go",
        "runtime.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/authentication/revocation/revocation_service/rpc",
        "//go/authentication/revocation/store",
        "//go/authentication/v2",
        "//go/grpc/status",
        "//malonaz/authentication/revocation/revocation_service/v1",
        "//malonaz/authentication/revocation/v1",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)
