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
    name = "token_service",
    srcs = [
        "service.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/authentication/v2",
        "//go/grpc/status",
        "//third_party/go:google.golang.org__grpc__codes",
    ],
)

go_test(
    name = "test",
    srcs = ["service_test.go"],
    external = True,
    deps = [
        ":token_service",
        "//go/authentication/v2",
        "//go/authentication/v2/authenticationtest",
        "//go/grpc/status",
        "//go/pbutil",
        "//malonaz/authentication/v2",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
    ],
)
