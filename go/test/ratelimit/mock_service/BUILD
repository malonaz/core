subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    test_only = True,
    visibility = ["PUBLIC"],
)

onyx_service_src(
    name = "service.tmpl.go",
    labels = ["copy_generated_code::"],
    manifest = ":manifest",
    test_only = True,
)

go_library(
    name = "mock_service",
    srcs = [
        "mock_service.go",
        ":service.tmpl.go",
    ],
    test_only = True,
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/test/mock/v1",
        "//third_party/go:google.golang.org__grpc",
    ],
)
